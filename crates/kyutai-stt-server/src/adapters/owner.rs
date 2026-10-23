use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{
    config::Device,
    ports::{Error, Event, Inference},
};

const COMPLETION_BOUND: Duration = Duration::from_secs(5);

pub(super) trait Backend {
    fn step(&mut self, pcm: Vec<f32>) -> anyhow::Result<Vec<Event>>;
    fn reset(&mut self) -> anyhow::Result<()>;
}

enum Operation {
    Begin,
    Frame(Vec<f32>),
    Release,
}
struct Command {
    generation: u64,
    operation: Operation,
    reply: oneshot::Sender<Result<Vec<Event>, Error>>,
}

struct Fence {
    failed: AtomicBool,
    shutdown: CancellationToken,
}
impl Fence {
    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.shutdown.cancel();
    }
}

pub struct NativeInference {
    commands: mpsc::Sender<Command>,
    generation: AtomicU64,
    fence: Arc<Fence>,
}

impl NativeInference {
    pub async fn load(
        dir: &Path,
        device: Device,
        timeout: Duration,
        shutdown: CancellationToken,
    ) -> anyhow::Result<Self> {
        device.validate()?;
        let dir = dir.to_owned();
        Self::start(move || super::native::load(&dir, device), timeout, shutdown).await
    }

    async fn start<F>(
        factory: F,
        timeout: Duration,
        shutdown: CancellationToken,
    ) -> anyhow::Result<Self>
    where
        F: FnOnce() -> anyhow::Result<Box<dyn Backend>> + Send + 'static,
    {
        let (commands, mut input) = mpsc::channel::<Command>(1);
        let (ready, started) = oneshot::channel();
        let fence = Arc::new(Fence {
            failed: AtomicBool::new(false),
            shutdown,
        });
        let owner_fence = fence.clone();
        std::thread::Builder::new()
            .name("stt-native".into())
            .spawn(move || {
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || -> anyhow::Result<()> {
                        let mut backend = factory()?;
                        if ready.send(()).is_err() {
                            return Ok(());
                        }
                        let mut active = None;
                        while let Some(command) = input.blocking_recv() {
                            if owner_fence.failed.load(Ordering::Acquire) {
                                break;
                            }
                            // A dropped queued reply is cancellation, not permission to execute.
                            if command.reply.is_closed()
                                && !matches!(command.operation, Operation::Release)
                            {
                                continue;
                            }
                            let releasing = matches!(command.operation, Operation::Release);
                            let result = match command.operation {
                                Operation::Begin if active.is_none() => {
                                    active = Some(command.generation);
                                    Ok(vec![])
                                }
                                Operation::Frame(pcm) if active == Some(command.generation) => {
                                    backend.step(pcm)
                                }
                                Operation::Release if active == Some(command.generation) => {
                                    backend.reset()?;
                                    active = None;
                                    Ok(vec![])
                                }
                                Operation::Release if active.is_none() => Ok(vec![]),
                                _ => {
                                    let _ = command
                                        .reply
                                        .send(Err(Error::cancelled("stale native session")));
                                    continue;
                                }
                            };
                            match result {
                                Ok(events) => {
                                    if command.reply.send(Ok(events)).is_err() && releasing {
                                        owner_fence.fail();
                                        anyhow::bail!("native cleanup acknowledgement lost");
                                    }
                                }
                                Err(_) => {
                                    owner_fence.fail();
                                    let _ = command
                                        .reply
                                        .send(Err(Error::internal("native inference failed")));
                                    anyhow::bail!("native inference failed");
                                }
                            }
                        }
                        Ok(())
                    },
                ));
                // Channel loss, panic and native errors all permanently close admission.
                let _ = outcome;
                owner_fence.fail();
            })?;
        let loaded = tokio::select! {
            result = tokio::time::timeout(timeout, started) => matches!(result, Ok(Ok(()))),
            _ = fence.shutdown.cancelled() => false,
        };
        if !loaded {
            fence.fail();
            anyhow::bail!("native model initialization failed or timed out");
        }
        Ok(Self {
            commands,
            generation: AtomicU64::new(0),
            fence,
        })
    }

    async fn exchange(&self, operation: Operation) -> Result<Vec<Event>, Error> {
        if self.fence.failed.load(Ordering::Acquire) {
            return Err(Error::unavailable("native engine failed; restart service"));
        }
        let (reply, response) = oneshot::channel();
        let bounded = matches!(operation, Operation::Release);
        let command = Command {
            generation: self.generation.load(Ordering::Acquire),
            operation,
            reply,
        };
        // Only the application lease holder can enqueue: one command or cleanup waiter.
        let exchange = async {
            self.commands.send(command).await.map_err(|_| ())?;
            response.await.map_err(|_| ())
        };
        let response = async {
            if bounded {
                tokio::time::timeout(COMPLETION_BOUND, exchange)
                    .await
                    .map_err(|_| ())?
            } else {
                exchange.await
            }
        };
        match response.await {
            Ok(result) => result,
            _ => {
                self.fence.fail();
                Err(Error::unavailable(
                    "native completion failed; restart service",
                ))
            }
        }
    }
}

#[async_trait::async_trait]
impl Inference for NativeInference {
    fn http_capacity(&self) -> usize {
        2
    }
    fn available(&self) -> bool {
        !self.fence.failed.load(Ordering::Acquire)
    }
    async fn begin(&self) -> Result<(), Error> {
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.exchange(Operation::Begin).await.map(|_| ())
    }
    async fn frame(&self, pcm: Vec<f32>) -> Result<Vec<String>, Error> {
        Ok(self
            .events(pcm)
            .await?
            .into_iter()
            .filter_map(|event| match event {
                Event::Word { text, .. } => Some(text),
                _ => None,
            })
            .collect())
    }
    async fn events(&self, pcm: Vec<f32>) -> Result<Vec<Event>, Error> {
        self.exchange(Operation::Frame(pcm)).await
    }
    async fn release(&self, _: bool) -> Result<(), Error> {
        self.exchange(Operation::Release).await.map(|_| ())
    }
}

#[cfg(test)]
#[path = "owner_tests.rs"]
mod tests;
