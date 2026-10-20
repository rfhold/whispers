use std::{pin::Pin, sync::Arc, time::Duration};

use crate::ports::Error as Status;
use futures_util::{Stream, StreamExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    config::Config,
    ports::{DRAIN_FRAMES, FRAME_BYTES, FRAME_SAMPLES, Inference},
};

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
