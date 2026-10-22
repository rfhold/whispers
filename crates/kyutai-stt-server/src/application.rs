use std::{pin::Pin, sync::Arc, time::Duration};

use crate::ports::Error as Status;
use futures_util::{Stream, StreamExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    config::Config,
    ports::{DRAIN_FRAMES, FRAME_BYTES, FRAME_SAMPLES, Inference},
};

pub struct Diarized {
    pub text: String,
    pub is_final: bool,
    pub words: Vec<(String, String)>,
}

impl Diarized {
    pub fn response(&self) -> whispers_proto::stt::StreamingRecognizeResponse {
        use whispers_proto::stt;
        stt::StreamingRecognizeResponse {
            results: vec![stt::StreamingRecognitionResult {
                alternatives: vec![stt::SpeechRecognitionAlternative {
                    transcript: self.text.clone(),
                    words: self
                        .words
                        .iter()
                        .cloned()
                        .map(|(word, speaker_label)| stt::WordInfo {
                            word,
                            speaker_label,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }],
                is_final: self.is_final,
                ..Default::default()
            }],
            ..Default::default()
        }
    }
}

pub type Audio = Pin<Box<dyn Stream<Item = Result<Vec<u8>, Status>> + Send>>;

#[derive(Clone)]
pub struct Application {
    pub config: Config,
    engine: Arc<dyn Inference>,
    admission: Arc<Semaphore>,
    pub shutdown: CancellationToken,
    pub tasks: TaskTracker,
}

impl Application {
    pub fn new(config: Config, engine: Arc<dyn Inference>) -> Self {
        Self {
            config,
            engine,
            admission: Arc::new(Semaphore::new(1)),
            shutdown: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }
    }

    pub fn admit(&self) -> Result<Arc<OwnedSemaphorePermit>, Status> {
        if self.shutdown.is_cancelled() {
            return Err(Status::unavailable("server shutting down"));
        }
        self.admission
            .clone()
            .try_acquire_owned()
            .map(Arc::new)
            .map_err(|_| Status::resource_exhausted("single CPU inference session is busy"))
    }

    pub fn start(
        &self,
        input: Audio,
        timeout: Duration,
        interim: bool,
        permit: Arc<OwnedSemaphorePermit>,
    ) -> mpsc::Receiver<Result<(String, bool), Status>> {
        let (tx, rx) = mpsc::channel(8);
        let app = self.clone();
        self.tasks.spawn(async move {
            let result = tokio::select! {
                biased;
                result = tokio::time::timeout(timeout, app.recognize(input, interim, &tx)) => result.unwrap_or_else(|_| Err(Status::deadline_exceeded("recognition deadline exceeded"))),
                _ = tx.closed() => Err(Status::cancelled("recognition cancelled")),
                _ = app.shutdown.cancelled() => Err(Status::unavailable("server shutting down")),
            };
            // Never release admission while a cancelled CPU worker can still be running.
            let cancel = result.is_err();
            if let Err(status) = result {
                let _ = tx.try_send(Err(status));
            }
            app.engine.release(cancel).await;
            drop(permit);
        });
        rx
    }

    pub fn start_diarization(
        &self,
        input: Audio,
        timeout: Duration,
        interim: bool,
        permit: Arc<OwnedSemaphorePermit>,
    ) -> mpsc::Receiver<Result<Diarized, Status>> {
        let (tx, rx) = mpsc::channel(8);
        let app = self.clone();
        let end = tokio::time::Instant::now() + timeout;
        self.tasks.spawn(async move {
            let mut session = None;
            let mut result = tokio::select! {
                biased;
                result = tokio::time::timeout_at(end, app.diarize(input, interim, &tx, &mut session)) => result.unwrap_or_else(|_| Err(Status::deadline_exceeded("recognition deadline exceeded"))),
                _ = tx.closed() => Err(Status::cancelled("recognition cancelled")),
                _ = app.shutdown.cancelled() => Err(Status::unavailable("server shutting down")),
            };
            if let Some(session) = session.as_mut()
                && let Err(error) = session.cleanup().await {
                // Failed cleanup must not admit another recording over retained resources.
                app.shutdown.cancel();
                result = Err(error);
            }
            app.engine.release(result.is_err()).await;
            let result = match result {
                Ok((response, finalization_end)) => {
                    let delivery_end = end.min(finalization_end);
                    tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(delivery_end) => Err(Status::deadline_exceeded("final response deadline exceeded")),
                        _ = tx.closed() => Err(Status::cancelled("response closed")),
                        _ = app.shutdown.cancelled() => Err(Status::unavailable("server shutting down")),
                        result = tx.send(Ok(response)) => result.map_err(|_| Status::cancelled("response closed")),
                    }
                }
                Err(status) => Err(status),
            };
            // Interim responses leave this terminal-error slot free until cleanup succeeds.
            if let Err(status) = result { let _ = tx.try_send(Err(status)); }
            drop(permit);
        });
        rx
    }

    async fn diarize(
        &self,
        mut input: Audio,
        interim: bool,
        output: &mpsc::Sender<Result<Diarized, Status>>,
        session: &mut Option<crate::diarization::Session>,
    ) -> Result<(Diarized, tokio::time::Instant), Status> {
        use crate::diarization::{MAX_EVENTS, MAX_TRANSCRIPT};
        let config = self
            .config
            .diarization
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("diarization disabled"))?;
        *session = Some(crate::diarization::Session::new(config)?);
        let recording = session.as_mut().unwrap();
        self.engine.begin().await?;
        let mut budget = crate::diarization::AudioBudget::new(config);
        let mut framer = Framer::default();
        let mut text = String::new();
        let mut events = vec![];
        let mut event_bytes = 0usize;
        while let Some(chunk) = input.next().await {
            let chunk = chunk?;
            budget.push(chunk.len())?;
            recording.write(&chunk).await?;
            for frame in framer.push(&chunk) {
                self.diarization_step(frame, &mut events, &mut text, &mut event_bytes)
                    .await?;
            }
            if interim {
                let mut slots = output
                    .reserve_many(2)
                    .await
                    .map_err(|_| Status::cancelled("response closed"))?;
                slots.next().unwrap().send(Ok(Diarized {
                    text: text.clone(),
                    is_final: false,
                    words: vec![],
                }));
            }
        }
        if budget.bytes() == 0 {
            return Err(Status::invalid_argument("audio must not be empty"));
        }
        let finalization_end =
            tokio::time::Instant::now() + Duration::from_secs(config.finalization_timeout_seconds);
        tokio::time::timeout_at(finalization_end, async {
            if let Some(frame) = framer.finish()? {
                self.diarization_step(frame, &mut events, &mut text, &mut event_bytes)
                    .await?;
            }
            for _ in 0..DRAIN_FRAMES {
                self.diarization_step(
                    vec![0.; FRAME_SAMPLES],
                    &mut events,
                    &mut text,
                    &mut event_bytes,
                )
                .await?;
            }
            debug_assert!(events.len() <= MAX_EVENTS && text.len() <= MAX_TRANSCRIPT);
            let duration = budget.bytes() as f64 / 48_000.0;
            let segments = recording.run(config, duration).await?;
            tokio::task::yield_now().await;
            let words = crate::diarization::words(&events, &segments, duration).await?;
            tokio::task::yield_now().await;
            let result = Diarized {
                text,
                is_final: true,
                words,
            };
            // Validate the complete cumulative wire response, including protobuf overhead.
            use prost::Message;
            if result.response().encoded_len() > crate::diarization::MAX_RESPONSE {
                return Err(Status::resource_exhausted(
                    "final response size limit exceeded",
                ));
            }
            Ok((result, finalization_end))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("diarization finalization deadline exceeded"))?
    }

    async fn diarization_step(
        &self,
        pcm: Vec<f32>,
        events: &mut Vec<crate::ports::Event>,
        text: &mut String,
        event_bytes: &mut usize,
    ) -> Result<(), Status> {
        let next = self.engine.events(pcm).await?;
        for event in &next {
            let size = match event {
                crate::ports::Event::Word { text, tokens, .. } => text
                    .len()
                    .saturating_add(tokens.len().saturating_mul(4))
                    .saturating_add(64),
                crate::ports::Event::EndWord { .. } => 16,
            };
            *event_bytes = event_bytes.saturating_add(size);
            if *event_bytes > 16_777_216 {
                return Err(Status::resource_exhausted(
                    "recognition event storage limit exceeded",
                ));
            }
        }
        if events.len().saturating_add(next.len()) > crate::diarization::MAX_EVENTS {
            return Err(Status::resource_exhausted(
                "recognition event limit exceeded",
            ));
        }
        for event in &next {
            if let crate::ports::Event::Word { text: word, .. } = event {
                if !text.is_empty() && !word.is_empty() {
                    text.push(' ');
                }
                text.push_str(word);
                if text.len() > crate::diarization::MAX_TRANSCRIPT {
                    return Err(Status::resource_exhausted("transcript size limit exceeded"));
                }
            }
        }
        events.extend(next);
        Ok(())
    }

    async fn recognize(
        &self,
        mut input: Audio,
        interim: bool,
        output: &mpsc::Sender<Result<(String, bool), Status>>,
    ) -> Result<(), Status> {
        self.engine.begin().await?;
        let mut framer = Framer::default();
        let mut bytes = 0usize;
        let mut text = String::new();
        while let Some(chunk) = input.next().await {
            let chunk = chunk?;
            bytes = bytes
                .checked_add(chunk.len())
                .ok_or_else(|| Status::resource_exhausted("audio limit exceeded"))?;
            if bytes > self.config.max_audio_bytes() {
                return Err(Status::resource_exhausted("audio duration limit exceeded"));
            }
            for frame in framer.push(&chunk) {
                self.step(frame, interim, &mut text, output).await?;
            }
        }
        if bytes == 0 {
            return Err(Status::invalid_argument("audio must not be empty"));
        }
        if let Some(frame) = framer.finish()? {
            self.step(frame, interim, &mut text, output).await?;
        }
        // Upstream delay is 32 frames; two 33-frame horizons drain delayed final words.
        for _ in 0..DRAIN_FRAMES {
            self.step(vec![0.; FRAME_SAMPLES], interim, &mut text, output)
                .await?;
        }
        output
            .send(Ok((text, true)))
            .await
            .map_err(|_| Status::cancelled("response closed"))?;
        Ok(())
    }

    async fn step(
        &self,
        pcm: Vec<f32>,
        interim: bool,
        text: &mut String,
        output: &mpsc::Sender<Result<(String, bool), Status>>,
    ) -> Result<(), Status> {
        let words = self.engine.frame(pcm).await?;
        if words.is_empty() {
            return Ok(());
        }
        for word in words {
            if !text.is_empty() && !word.is_empty() {
                text.push(' ');
            }
            text.push_str(&word);
            if text.len() > 65_536 {
                return Err(Status::resource_exhausted("transcript size limit exceeded"));
            }
        }
        if interim {
            // Reserve one spare slot so a deadline error survives response backpressure.
            let mut permits = output
                .reserve_many(2)
                .await
                .map_err(|_| Status::cancelled("response closed"))?;
            permits
                .next()
                .expect("two reserved response slots")
                .send(Ok((text.clone(), false)));
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct Framer {
    pending: Vec<u8>,
}

impl Framer {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Vec<f32>> {
        self.pending.extend_from_slice(bytes);
        let count = self.pending.len() / FRAME_BYTES;
        let frames = self.pending[..count * FRAME_BYTES]
            .chunks_exact(FRAME_BYTES)
            .map(decode)
            .collect();
        self.pending.drain(..count * FRAME_BYTES);
        frames
    }

    pub fn finish(mut self) -> Result<Option<Vec<f32>>, Status> {
        if !self.pending.len().is_multiple_of(2) {
            return Err(Status::invalid_argument("incomplete final LINEAR16 sample"));
        }
        if self.pending.is_empty() {
            return Ok(None);
        }
        self.pending.resize(FRAME_BYTES, 0);
        Ok(Some(decode(&self.pending)))
    }
}

fn decode(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(2)
        .map(|pair| i16::from_le_bytes([pair[0], pair[1]]) as f32 / 32768.)
        .collect()
}
