use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{FutureExt, Stream, StreamExt};
use serde_json::json;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{config::Config, inference::Worker, validation};

pub type Audio = Result<Vec<u8>, Status>;
pub type AudioStream = Pin<Box<dyn Stream<Item = Audio> + Send>>;

pub struct Admission {
    pub end: tokio::time::Instant,
    pub cancel: CancellationToken,
    _permit: OwnedSemaphorePermit,
}

pub struct Application {
    pub config: Config,
    pub worker: Mutex<Worker>,
    pub ready: AtomicBool,
    pub shutdown: CancellationToken,
    pub health: tonic_health::server::HealthReporter,
    admission: Arc<Semaphore>,
}

pub struct WorkerMonitor {
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl WorkerMonitor {
    pub async fn stop(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for WorkerMonitor {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Application {
    pub async fn mark_not_ready(&self) {
        self.ready.store(false, Ordering::Release);
        let health = self.health.clone();
        health
            .set_service_status("", tonic_health::ServingStatus::NotServing)
            .await;
        health
            .set_service_status(
                "google.cloud.texttospeech.v1.TextToSpeech",
                tonic_health::ServingStatus::NotServing,
            )
            .await;
    }

    pub fn monitor(self: &Arc<Self>) -> WorkerMonitor {
        let weak = Arc::downgrade(self);
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let shutdown = self.shutdown.clone();
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = shutdown.cancelled() => break,
                    _ = interval.tick() => {},
                }
                let Some(app) = weak.upgrade() else { break };
                if let Ok(mut worker) = app.worker.try_lock() {
                    match worker.is_exited() {
                        Ok(false) => {}
                        _ => {
                            app.mark_not_ready().await;
                            worker.stop().await;
                            break;
                        }
                    }
                }
            }
        });
        WorkerMonitor {
            cancel,
            task: Some(task),
        }
    }

    pub fn new(
        config: Config,
        worker: Worker,
        health: tonic_health::server::HealthReporter,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            worker: Mutex::new(worker),
            ready: AtomicBool::new(true),
            shutdown: CancellationToken::new(),
            health,
            admission: Arc::new(Semaphore::new(1)),
        })
    }

    pub fn admit(&self, duration: Duration) -> Result<Arc<Admission>, Status> {
        if !self.ready.load(Ordering::Acquire) || self.shutdown.is_cancelled() {
            return Err(Status::unavailable("inference worker not ready"));
        }
        let permit =
            self.admission.clone().try_acquire_owned().map_err(|_| {
                Status::resource_exhausted("one synthesis session is already active")
            })?;
        Ok(Arc::new(Admission {
            end: tokio::time::Instant::now() + duration,
            cancel: CancellationToken::new(),
            _permit: permit,
        }))
    }

    pub fn launch<S>(self: &Arc<Self>, input: S, admission: Arc<Admission>) -> AudioStream
    where
        S: Stream<Item = Result<String, Status>> + Send + Unpin + 'static,
    {
        self.launch_observed(input, admission, None)
    }

    pub(crate) fn launch_observed<S>(
        self: &Arc<Self>,
        input: S,
        admission: Arc<Admission>,
        rpc: Option<Arc<crate::telemetry::Rpc>>,
    ) -> AudioStream
    where
        S: Stream<Item = Result<String, Status>> + Send + Unpin + 'static,
    {
        let (tx, rx) = mpsc::channel(2);
        let (complete, completion) = oneshot::channel();
        let app = self.clone();
        tokio::spawn(async move {
            let _admission = admission.clone();
            let mut worker = app.worker.lock().await;
            let mut session = rpc.as_ref().map(|rpc| {
                rpc.event("dispatch");
                rpc.child(false, "")
            });
            let result = tokio::select! {
                result = tokio::time::timeout_at(admission.end, app.run(&mut worker, input, tx.clone(), rpc.as_ref())) => {
                    result.unwrap_or_else(|_| Err(Status::deadline_exceeded("synthesis deadline exceeded")))
                }
                _ = tx.closed() => Err(Status::cancelled("synthesis cancelled")),
                _ = admission.cancel.cancelled() => Err(Status::cancelled("transport cancelled")),
                _ = app.shutdown.cancelled() => {
                    if let Some(rpc) = &rpc { rpc.interrupted("failure", "shutdown"); }
                    Err(Status::unavailable("service shutting down"))
                },
            };
            if let Some(session) = &mut session {
                session.finish(
                    result
                        .as_ref()
                        .err()
                        .map(Status::code)
                        .unwrap_or(tonic::Code::Ok),
                );
            }
            drop(session);
            if let Err(status) = &result {
                if let Some(rpc) = &rpc {
                    if app.shutdown.is_cancelled() {
                        rpc.interrupted("failure", "shutdown");
                    } else {
                        rpc.failed(status);
                    }
                }
                // A cancelled exchange may leave partial frames or streaming model state.
                let mut cleanup = rpc.as_ref().map(|rpc| rpc.child(true, "stop_and_reap"));
                app.mark_not_ready().await;
                worker.stop().await;
                if let Some(cleanup) = &mut cleanup {
                    let reaped = worker.is_exited().unwrap_or(false);
                    cleanup.span.set_attribute("worker.reaped", reaped);
                    cleanup.finish(if reaped {
                        tonic::Code::Ok
                    } else {
                        tonic::Code::Unavailable
                    });
                    if !reaped && let Some(rpc) = &rpc {
                        rpc.stage("cleanup");
                    }
                }
            } else {
                let mut cleanup = rpc.as_ref().map(|rpc| rpc.child(true, "reuse_noop"));
                if let Some(cleanup) = &mut cleanup {
                    cleanup.finish(tonic::Code::Ok);
                }
            }
            if let Some(rpc) = &rpc {
                rpc.session_finished();
            }
            let _ = complete.send(result);
        });
        let tail = futures_util::stream::once(async move {
            match completion.await {
                Ok(Ok(())) => None,
                Ok(Err(status)) => Some(Err(status)),
                Err(_) => Some(Err(Status::unavailable("session driver failed"))),
            }
        })
        .filter_map(futures_util::future::ready);
        Box::pin(ReceiverStream::new(rx).chain(tail))
    }

    async fn run<S>(
        &self,
        worker: &mut Worker,
        mut input: S,
        tx: mpsc::Sender<Audio>,
        rpc: Option<&Arc<crate::telemetry::Rpc>>,
    ) -> Result<(), Status>
    where
        S: Stream<Item = Result<String, Status>> + Unpin,
    {
        if let Some(rpc) = rpc {
            rpc.stage("inference");
        }
        let exchange = rpc.map(|rpc| rpc.exchange());
        let start = worker.exchange(json!({"op":"start"})).await;
        drop(exchange);
        if start?.status != "waiting" {
            return Err(Status::unavailable("invalid worker session"));
        }
        let mut waiting = true;
        let mut ended = false;
        let mut bytes = 0usize;
        let mut audio_bytes = 0usize;
        let mut calls = 0usize;
        loop {
            if !ended && let Some(rpc) = rpc {
                rpc.stage("input");
            }
            let next = if ended {
                None
            } else if waiting {
                Some(input.next().await)
            } else {
                input.next().now_or_never()
            };
            let mut text = String::new();
            let mut end = false;
            if let Some(next) = next {
                match next {
                    Some(value) => {
                        if let Some(rpc) = rpc {
                            rpc.stage("input");
                        }
                        text = value?;
                        validation::text(&text)?;
                        if let Some(rpc) = rpc {
                            rpc.input(text.len());
                        }
                        bytes += text.len();
                        if bytes > self.config.max_text_bytes {
                            return Err(Status::resource_exhausted("text byte limit exceeded"));
                        }
                    }
                    None => {
                        ended = true;
                        end = true;
                        if let Some(rpc) = rpc {
                            rpc.eof();
                        }
                    }
                }
            }
            calls += 1;
            if calls > self.config.max_steps + self.config.max_text_bytes + 1 {
                return Err(Status::resource_exhausted("session frame limit exceeded"));
            }
            if let Some(rpc) = rpc {
                rpc.stage("inference");
            }
            let exchange = rpc.map(|rpc| rpc.exchange());
            let reply = worker
                .exchange(
                    json!({"op":"step", "text":text, "end":end, "max_steps":self.config.max_steps}),
                )
                .await;
            drop(exchange);
            let reply = reply?;
            let pcm = STANDARD
                .decode(&reply.audio)
                .map_err(|_| Status::unavailable("invalid worker audio"))?;
            audio_bytes += pcm.len();
            if pcm.len() % 2 != 0 || audio_bytes > self.config.max_audio_seconds * 48000 {
                return Err(Status::resource_exhausted("audio byte limit exceeded"));
            }
            if !pcm.is_empty() {
                if let Some(rpc) = rpc {
                    rpc.output(pcm.len());
                    rpc.stage("downstream");
                }
                tx.send(Ok(pcm))
                    .await
                    .map_err(|_| Status::cancelled("response closed"))?;
            }
            match reply.status.as_str() {
                "done" if ended => return Ok(()),
                "waiting" if !ended => waiting = true,
                "audio" => waiting = false,
                _ => return Err(Status::unavailable("invalid worker state")),
            }
        }
    }
}
