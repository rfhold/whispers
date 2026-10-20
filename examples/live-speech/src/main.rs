mod audio;
mod speech;

use anyhow::{Context, Result, bail, ensure};
use audio::{Capture, FRAME_SAMPLES, MAX_SAMPLES, Playback};
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::{
    Frame,
    layout::{Constraint, Layout},
    style::{Color, Style},
    widgets::{Block, Gauge, Paragraph, Wrap},
};
use speech::Transcript;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tonic::transport::Channel;

struct Options {
    endpoint: String,
    check: bool,
}

fn options() -> Result<Option<Options>> {
    let mut result = Options {
        endpoint: speech::DEFAULT_ENDPOINT.into(),
        check: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--endpoint" => result.endpoint = args.next().context("--endpoint requires a URL")?,
            "--check-connection" => result.check = true,
            "--help" | "-h" => {
                println!(
                    "whispers-live-speech [--endpoint URL] [--check-connection]\nDefault: {}\nSpace record/stop; Enter synthesize; R replay; N new take; Q finish and quit.\n--check-connection checks router gRPC health without audio hardware.",
                    speech::DEFAULT_ENDPOINT
                );
                return Ok(None);
            }
            _ => bail!("unknown argument {arg}; use --help"),
        }
    }
    ensure!(
        result.endpoint.starts_with("https://") || result.endpoint.starts_with("http://"),
        "endpoint must be an http:// or https:// URL"
    );
    Ok(Some(result))
}

#[tokio::main]
async fn main() -> Result<()> {
    let Some(options) = options()? else {
        return Ok(());
    };
    let channel = speech::connect(&options.endpoint).await?;
    if options.check {
        speech::check_connection(channel).await?;
        println!("Router gRPC health: SERVING ({})", options.endpoint);
        return Ok(());
    }
    let _restore = RestoreTerminal;
    let mut terminal = ratatui::try_init()?;
    let mut app = App::new(channel);
    let mut ticker = tokio::time::interval(Duration::from_millis(20));
    loop {
        tokio::select! {
            _ = ticker.tick() => {},
            result = tokio::signal::ctrl_c() => { result?; app.quit(); }
        }
        if let Err(error) = app.pump() {
            app.fail(error);
        }
        app.finish_task().await;
        if app.quitting && app.task.is_none() {
            break;
        }
        while event::poll(Duration::ZERO)? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
                    app.quit();
                } else if let Err(error) = app.key(key.code) {
                    app.status = error.to_string();
                }
            }
        }
        terminal.draw(|frame| app.draw(frame, &options.endpoint))?;
    }
    Ok(())
}

struct RestoreTerminal;
impl Drop for RestoreTerminal {
    fn drop(&mut self) {
        ratatui::restore();
    }
}

#[derive(Clone, Copy)]
enum Job {
    Stt,
    Tts,
    Replay,
}

struct App {
    channel: Channel,
    capture: Option<Capture>,
    output: Option<cpal::Stream>,
    input: Option<mpsc::Sender<Vec<u8>>>,
    updates: watch::Receiver<Transcript>,
    task: Option<JoinHandle<Result<()>>>,
    job: Job,
    recording: Vec<u8>,
    sent: usize,
    valid: bool,
    started: Option<Instant>,
    status: String,
    quitting: bool,
}

impl App {
    fn new(channel: Channel) -> Self {
        let (_, updates) = watch::channel(Transcript::default());
        Self {
            channel,
            capture: None,
            output: None,
            input: None,
            updates,
            task: None,
            job: Job::Stt,
            recording: Vec::new(),
            sent: 0,
            valid: true,
            started: None,
            status: "Ready. Space starts a take (audio goes to endpoint).".into(),
            quitting: false,
        }
    }

    fn start(&mut self) -> Result<()> {
        ensure!(self.recording.is_empty(), "Press N for a fresh take first");
        let capture = Capture::open()?;
        let (input, receiver) = mpsc::channel(speech::QUEUE);
        let (updates, receiver_updates) = watch::channel(Transcript::default());
        self.updates = receiver_updates;
        self.input = Some(input);
        self.capture = Some(capture);
        self.task = Some(tokio::spawn(speech::recognize(
            self.channel.clone(),
            receiver,
            updates,
        )));
        self.job = Job::Stt;
        self.started = Some(Instant::now());
        self.valid = true;
        self.status = "Recording (60-second cap). Space stops and drains final STT.".into();
        Ok(())
    }

    fn pump(&mut self) -> Result<()> {
        if self.capture.is_none() {
            return Ok(());
        }
        let stop = self.capture.as_ref().is_some_and(Capture::capped)
            || self
                .started
                .is_some_and(|time| time.elapsed() >= Duration::from_secs(60));
        self.collect(stop)?;
        if stop {
            self.capture.take();
            self.input.take();
            self.status = "Capture limit reached; draining final STT…".into();
        }
        Ok(())
    }

    fn collect(&mut self, finish: bool) -> Result<()> {
        if let Some(capture) = &mut self.capture {
            let pcm = capture.drain(finish)?;
            ensure!(
                self.recording.len() + pcm.len() <= MAX_SAMPLES * 2,
                "capture exceeds 60-second limit"
            );
            self.recording.extend_from_slice(&pcm);
        }
        if let Some(input) = &self.input {
            while self.sent < self.recording.len() {
                let remaining = self.recording.len() - self.sent;
                if remaining < FRAME_SAMPLES * 2 && !finish {
                    break;
                }
                let length = remaining.min(FRAME_SAMPLES * 2);
                input.try_send(self.recording[self.sent..self.sent + length].to_vec())
                    .map_err(|_| anyhow::anyhow!("STT send queue full or disconnected; incomplete take, press N after drain"))?;
                self.sent += length;
            }
        }
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        let result = self.collect(true);
        self.capture.take();
        self.input.take();
        self.status = "Microphone stopped; draining final STT…".into();
        result
    }

    fn fail(&mut self, error: anyhow::Error) {
        self.valid = false;
        self.capture.take();
        self.input.take();
        self.status = error.to_string();
    }

    fn quit(&mut self) {
        self.quitting = true;
        if self.capture.is_some()
            && let Err(error) = self.stop()
        {
            self.fail(error);
        }
        self.status =
            "Finishing active stream and playback before quitting (up to 300 seconds)…".into();
    }

    fn key(&mut self, key: KeyCode) -> Result<()> {
        if matches!(key, KeyCode::Char('q' | 'Q')) {
            self.quit();
            return Ok(());
        }
        if self.quitting {
            return Ok(());
        }
        if key == KeyCode::Char(' ') && self.capture.is_some() {
            if let Err(error) = self.stop() {
                self.fail(error);
            }
            return Ok(());
        }
        ensure!(
            self.task.is_none(),
            "Busy: finish capture, STT drain, or playback first"
        );
        match key {
            KeyCode::Char(' ') => self.start()?,
            KeyCode::Char('n' | 'N') => {
                self.recording.clear();
                self.sent = 0;
                self.valid = true;
                self.started = None;
                let (_, receiver) = watch::channel(Transcript::default());
                self.updates = receiver;
                self.status = "Fresh take. Space starts recording.".into();
            }
            KeyCode::Enter => {
                let transcript = self.updates.borrow().clone();
                ensure!(
                    self.valid && transcript.is_final,
                    "Wait for a successful final transcript first"
                );
                speech::tts_requests(&transcript.text)?;
                let Playback { stream, sink } = Playback::open()?;
                self.output = Some(stream);
                self.task = Some(tokio::spawn(speech::synthesize(
                    self.channel.clone(),
                    transcript.text,
                    sink,
                )));
                self.job = Job::Tts;
                self.status = "Streaming TTS to speakers. Q waits for clean completion.".into();
            }
            KeyCode::Char('r' | 'R') => {
                ensure!(
                    !self.recording.is_empty(),
                    "No microphone recording to replay"
                );
                let Playback { stream, mut sink } = Playback::open()?;
                let recording = self.recording.clone();
                self.output = Some(stream);
                self.task = Some(tokio::spawn(async move {
                    tokio::time::timeout(speech::DEADLINE, async {
                        for chunk in recording.chunks(FRAME_SAMPLES * 2) {
                            sink.write(chunk, false).await?;
                        }
                        sink.write(&[], true).await?;
                        sink.drain().await
                    })
                    .await
                    .context("local replay deadline exceeded")?
                }));
                self.job = Job::Replay;
                self.status = "Replaying original microphone recording locally.".into();
            }
            _ => {}
        }
        Ok(())
    }

    async fn finish_task(&mut self) {
        if !self.task.as_ref().is_some_and(|task| task.is_finished()) {
            return;
        }
        let result = self.task.take().expect("finished task").await;
        self.output.take();
        match result {
            Ok(Ok(())) => {
                if self.capture.is_some() {
                    self.fail(anyhow::anyhow!(
                        "STT ended before microphone half-close; incomplete take"
                    ));
                } else if self.valid {
                    self.status = match self.job {
                        Job::Stt if self.updates.borrow().is_final => {
                            "Final transcript ready. Enter synthesizes; R replays; N starts over."
                        }
                        Job::Stt => "No final transcript received. R replays; N starts over.",
                        Job::Tts | Job::Replay => {
                            "Playback complete. Enter synthesizes; R replays; N starts over."
                        }
                    }
                    .into();
                }
            }
            Ok(Err(error)) => self.fail(error),
            Err(_) => self.fail(anyhow::anyhow!("speech task failed")),
        }
    }

    fn draw(&self, frame: &mut Frame, endpoint: &str) {
        let areas = Layout::vertical([
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Min(3),
            Constraint::Length(4),
            Constraint::Length(3),
        ])
        .split(frame.area());
        frame.render_widget(
            Paragraph::new(endpoint).block(Block::bordered().title("Whispers · live speech")),
            areas[0],
        );
        let level = self
            .capture
            .as_ref()
            .map_or(0.0, Capture::level)
            .clamp(0.0, 1.0);
        let elapsed = self.recording.len() as f64 / (audio::RATE * 2) as f64;
        frame.render_widget(
            Gauge::default()
                .block(Block::bordered().title(format!("Mic · {elapsed:.1} / 60 s")))
                .ratio(level as f64)
                .gauge_style(Style::default().fg(Color::Cyan)),
            areas[1],
        );
        let transcript = self.updates.borrow();
        frame.render_widget(
            Paragraph::new(transcript.text.as_str())
                .wrap(Wrap { trim: false })
                .block(Block::bordered().title(if transcript.is_final {
                    "Transcript · final"
                } else {
                    "Transcript · interim (replaced live)"
                })),
            areas[2],
        );
        frame.render_widget(
            Paragraph::new(self.status.as_str())
                .wrap(Wrap { trim: true })
                .block(Block::bordered().title("Status / error")),
            areas[3],
        );
        frame.render_widget(
            Paragraph::new("Space record/stop · Enter TTS · R original · N fresh · Q finish/quit")
                .wrap(Wrap { trim: true })
                .block(Block::bordered().title("Keys")),
            areas[4],
        );
    }
}

impl Drop for App {
    fn drop(&mut self) {
        self.capture.take();
        self.input.take();
        self.output.take();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
