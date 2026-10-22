mod audio;
mod speech;
mod storage;

use anyhow::{Context, Result, bail, ensure};
use audio::{Capture, FRAME_SAMPLES, Playback};
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::{
    Frame,
    layout::{Constraint, Layout},
    style::{Color, Style},
    widgets::{Block, Gauge, Paragraph, Wrap},
};
use speech::Transcript;
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tonic::transport::Channel;

struct Options {
    endpoint: String,
    check: bool,
    diarization: bool,
    duration: u64,
    scratch: Option<PathBuf>,
}

fn options() -> Result<Option<Options>> {
    parse_options(std::env::args().skip(1))
}

fn parse_options(args: impl IntoIterator<Item = String>) -> Result<Option<Options>> {
    let mut result = Options {
        endpoint: speech::DEFAULT_ENDPOINT.into(),
        check: false,
        diarization: false,
        duration: 0,
        scratch: None,
    };
    let mut args = args.into_iter();
    let mut duration = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--endpoint" => result.endpoint = args.next().context("--endpoint requires a URL")?,
            "--check-connection" => result.check = true,
            "--diarization" => result.diarization = true,
            "--duration" => {
                duration = Some(
                    args.next()
                        .context("--duration requires integer seconds")?
                        .parse::<u64>()?,
                )
            }
            "--scratch-dir" => {
                result.scratch = Some(
                    args.next()
                        .context("--scratch-dir requires a disk directory")?
                        .into(),
                )
            }
            "--help" | "-h" => {
                println!(
                    "whispers-live-speech [--endpoint URL] [--check-connection] [--diarization --scratch-dir DIR] [--duration SECONDS]\nDefault: {}\nDuration: plain 60 (max 60), diarized 14400 (max 14400).\nSpace record/stop; Enter single-voice TTS; R replay; N cancel/new take; Q cancel and quit.\n--check-connection checks router gRPC health without audio hardware.",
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
    result.duration = duration.unwrap_or(if result.diarization { 14_400 } else { 60 });
    storage::byte_limit(result.duration, audio::RATE)?;
    ensure!(
        result.diarization || result.duration <= 60,
        "plain mode duration must not exceed 60 seconds"
    );
    ensure!(
        !result.diarization || result.scratch.is_some(),
        "--diarization requires --scratch-dir on persistent disk"
    );
    ensure!(
        result.diarization || result.scratch.is_none(),
        "--scratch-dir requires --diarization"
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
    let mut app = App::new(channel, &options);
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
            if let Some(error) = app.exit_error.take() {
                bail!("{error}");
            }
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
    disk: Option<Arc<storage::Recording>>,
    diarization: bool,
    duration: u64,
    scratch: Option<PathBuf>,
    valid: bool,
    started: Option<Instant>,
    status: String,
    quitting: bool,
    scroll: u16,
    exit_error: Option<String>,
}

impl App {
    fn new(channel: Channel, options: &Options) -> Self {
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
            disk: None,
            diarization: options.diarization,
            duration: options.duration,
            scratch: options.scratch.clone(),
            valid: true,
            started: None,
            status: "Ready. Space starts a take (audio goes to endpoint).".into(),
            quitting: false,
            scroll: 0,
            exit_error: None,
        }
    }

    fn start(&mut self) -> Result<()> {
        ensure!(self.sent == 0, "Press N for a fresh take first");
        let disk = if self.diarization {
            Some(storage::Recording::create(
                self.scratch.as_ref().context("missing scratch directory")?,
                self.duration,
            )?)
        } else {
            None
        };
        let capture = Capture::open(self.duration)?;
        let (input, receiver) = mpsc::channel(speech::QUEUE);
        let (updates, receiver_updates) = watch::channel(Transcript::default());
        self.updates = receiver_updates;
        self.input = Some(input);
        self.capture = Some(capture);
        let channel = self.channel.clone();
        let diarization = self.diarization;
        if let Some((recording, file)) = disk {
            let recording = Arc::new(recording);
            self.disk = Some(recording.clone());
            self.task = Some(tokio::spawn(async move {
                let (upload, rx) = mpsc::channel(speech::QUEUE);
                tokio::try_join!(
                    storage::persist_upload(file, recording.limit, receiver, upload),
                    speech::recognize(channel, rx, updates, diarization),
                )?;
                Ok(())
            }));
        } else {
            self.task = Some(tokio::spawn(speech::recognize(
                channel, receiver, updates, false,
            )));
        }
        self.job = Job::Stt;
        self.started = Some(Instant::now());
        self.valid = true;
        self.status = format!(
            "Recording ({}-second cap). Space stops; finalization then remains pending.",
            self.duration
        );
        Ok(())
    }

    fn pump(&mut self) -> Result<()> {
        if self.capture.is_none() {
            return Ok(());
        }
        let stop = self.capture.as_ref().is_some_and(Capture::capped)
            || self
                .started
                .is_some_and(|time| time.elapsed() >= Duration::from_secs(self.duration));
        self.collect(stop)?;
        if stop {
            self.capture.take();
            self.input.take();
            self.status = "Capture limit reached; finalization pending…".into();
        }
        Ok(())
    }

    fn collect(&mut self, finish: bool) -> Result<()> {
        if let Some(capture) = &mut self.capture {
            let pcm = capture.drain(finish)?;
            let total = self
                .sent
                .checked_add(pcm.len())
                .context("capture byte counter overflow")?;
            ensure!(
                total <= storage::byte_limit(self.duration, audio::RATE)?,
                "capture exceeds selected duration limit"
            );
            if !self.diarization {
                self.recording.extend_from_slice(&pcm);
            }
            if let Some(input) = &self.input {
                for chunk in pcm.chunks(FRAME_SAMPLES * 2) {
                    input
                        .try_send(chunk.to_vec())
                        .context("capture upload queue full or disconnected; incomplete take")?;
                }
            }
            self.sent = total;
        }
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        let result = self.collect(true);
        self.capture.take();
        self.input.take();
        self.status = if self.diarization {
            "Microphone stopped; finalization pending (up to four hours)…"
        } else {
            "Microphone stopped; final STT pending…"
        }
        .into();
        result
    }

    fn cancel(&mut self) -> Result<()> {
        self.capture.take();
        self.input.take();
        self.output.take();
        if let Some(task) = self.task.take() {
            task.abort();
        }
        let cleanup = self.disk.take().map_or(Ok(()), |disk| disk.discard());
        self.recording = Vec::new();
        self.sent = 0;
        self.scroll = 0;
        let (_, receiver) = watch::channel(Transcript::default());
        self.updates = receiver;
        cleanup
    }

    fn fail(&mut self, error: anyhow::Error) {
        let cleanup = self.cancel();
        self.valid = false;
        self.status = match cleanup {
            Ok(()) => error.to_string(),
            Err(cleanup) => format!("{error}; {cleanup}"),
        };
    }

    fn quit(&mut self) {
        if let Err(error) = self.cancel() {
            self.exit_error = Some(error.to_string());
        }
        self.quitting = true;
        self.status = "Cancelled; local recording deleted.".into();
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
        match key {
            KeyCode::Up => {
                self.scroll = self.scroll.saturating_sub(1);
                return Ok(());
            }
            KeyCode::Down => {
                self.scroll = self.scroll.saturating_add(1);
                return Ok(());
            }
            KeyCode::PageUp => {
                self.scroll = self.scroll.saturating_sub(20);
                return Ok(());
            }
            KeyCode::PageDown => {
                self.scroll = self.scroll.saturating_add(20);
                return Ok(());
            }
            KeyCode::Home => {
                self.scroll = 0;
                return Ok(());
            }
            _ => {}
        }
        if matches!(key, KeyCode::Char('n' | 'N')) {
            self.cancel()?;
            self.valid = true;
            self.started = None;
            self.status = "Fresh take. Previous work cancelled and audio deleted.".into();
            return Ok(());
        }
        ensure!(
            self.task.is_none(),
            "Busy: finish capture, STT drain, or playback first"
        );
        match key {
            KeyCode::Char(' ') => self.start()?,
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
                self.status =
                    "Streaming single-voice TTS to speakers. Q cancels immediately.".into();
            }
            KeyCode::Char('r' | 'R') => {
                ensure!(self.sent > 0, "No microphone recording to replay");
                let Playback { stream, mut sink } = Playback::open()?;
                let disk = self.disk.clone();
                // Only short plain takes live in memory.
                let recording = if disk.is_none() {
                    self.recording.clone()
                } else {
                    Vec::new()
                };
                let replay_deadline = if self.diarization {
                    Duration::from_secs(self.duration + 300)
                } else {
                    speech::DEADLINE
                };
                self.output = Some(stream);
                self.task = Some(tokio::spawn(async move {
                    tokio::time::timeout(replay_deadline, async {
                        if let Some(disk) = disk {
                            let mut reader = disk.reader().await?;
                            let mut buffer = [0; storage::CHUNK_BYTES];
                            let mut pending = Vec::with_capacity(storage::CHUNK_BYTES + 1);
                            loop {
                                let n = storage::read_chunk(&mut reader, &mut buffer).await?;
                                if n == 0 {
                                    break;
                                }
                                pending.extend_from_slice(&buffer[..n]);
                                let even = pending.len() / 2 * 2;
                                sink.write(&pending[..even], false).await?;
                                pending.drain(..even);
                            }
                            ensure!(pending.is_empty(), "odd-length recording file");
                        } else {
                            for chunk in recording.chunks(FRAME_SAMPLES * 2) {
                                sink.write(chunk, false).await?;
                            }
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
        let elapsed = self.sent as f64 / (audio::RATE * 2) as f64;
        frame.render_widget(
            Gauge::default()
                .block(Block::bordered().title(format!("Mic · {elapsed:.1} / {} s", self.duration)))
                .ratio(level as f64)
                .gauge_style(Style::default().fg(Color::Cyan)),
            areas[1],
        );
        let transcript = self.updates.borrow();
        frame.render_widget(
            Paragraph::new(if transcript.is_final && self.diarization {
                transcript.turns.as_str()
            } else {
                transcript.text.as_str()
            })
            .wrap(Wrap { trim: false })
            .scroll((self.scroll, 0))
            .block(Block::bordered().title(
                if transcript.is_final && self.diarization {
                    "Transcript · final (recording-local speaker labels)"
                } else if transcript.is_final {
                    "Transcript · final"
                } else {
                    "Transcript · interim (replaced live)"
                },
            )),
            areas[2],
        );
        frame.render_widget(
            Paragraph::new(self.status.as_str())
                .wrap(Wrap { trim: true })
                .block(Block::bordered().title("Status / error")),
            areas[3],
        );
        frame.render_widget(
            Paragraph::new(
                "Space record/stop · Enter TTS · R original · N cancel/fresh · Q cancel/quit",
            )
            .wrap(Wrap { trim: true })
            .block(Block::bordered().title("Keys")),
            areas[4],
        );
    }
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = self.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn parse(args: &[&str]) -> Result<Option<Options>> {
        parse_options(args.iter().map(|s| s.to_string()))
    }
    #[tokio::test]
    async fn fresh_take_and_quit_abort_jobs_and_discard_late_transcripts() {
        struct Dropped(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }
        let options = parse(&[]).unwrap().unwrap();
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let mut app = App::new(channel, &options);
        for quit in [false, true] {
            let (updates, receiver) = watch::channel(Transcript::default());
            app.updates = receiver;
            let (dropped, done) = tokio::sync::oneshot::channel();
            let (ready, started) = tokio::sync::oneshot::channel();
            app.task = Some(tokio::spawn(async move {
                let _guard = Dropped(Some(dropped));
                let _ = ready.send(());
                std::future::pending::<()>().await;
                updates.send_replace(Transcript {
                    text: "late result".into(),
                    is_final: true,
                    turns: String::new(),
                });
                Ok(())
            }));
            started.await.unwrap();
            app.recording = vec![0; 100];
            app.sent = 100;
            if quit {
                app.quit();
            } else {
                app.key(KeyCode::Char('n')).unwrap();
            }
            tokio::time::timeout(Duration::from_secs(1), done)
                .await
                .unwrap()
                .unwrap();
            assert!(app.task.is_none());
            assert!(app.recording.is_empty());
            assert!(app.updates.borrow().text.is_empty());
        }
        assert!(app.quitting);
    }

    #[test]
    fn opt_in_duration_and_scratch_are_explicit() {
        assert_eq!(parse(&[]).unwrap().unwrap().duration, 60);
        let long = parse(&["--diarization", "--scratch-dir", "/disk/audio"])
            .unwrap()
            .unwrap();
        assert_eq!(long.duration, 14_400);
        assert!(parse(&["--diarization"]).is_err());
        assert!(parse(&["--duration", "14400"]).is_err());
        assert!(parse(&["--duration", "0"]).is_err());
        assert!(
            parse(&[
                "--diarization",
                "--scratch-dir",
                "/disk",
                "--duration",
                "14401"
            ])
            .is_err()
        );
    }
}
