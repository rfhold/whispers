use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use crate::ports::Error as Status;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout},
    sync::Mutex,
};

use crate::{
    adapters::native::{Command, Reply},
    config::Device,
    ports::Inference,
};

struct Worker {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Worker {
    async fn read(&mut self) -> anyhow::Result<Reply> {
        let mut line = Vec::new();
        let count = (&mut self.output)
            .take(131_073)
            .read_until(b'\n', &mut line)
            .await?;
        anyhow::ensure!(
            count > 0 && count <= 131_072 && line.last() == Some(&b'\n'),
            "invalid inference worker response"
        );
        Ok(serde_json::from_slice(&line)?)
    }

    async fn command(&mut self, command: Command) -> anyhow::Result<Vec<crate::ports::Event>> {
        let mut data = serde_json::to_vec(&command)?;
        data.push(b'\n');
        self.input.write_all(&data).await?;
        self.input.flush().await?;
        match self.read().await? {
            Reply::Words(words) => Ok(words),
            Reply::Ready => anyhow::bail!("unexpected worker readiness message"),
        }
    }

    async fn stop(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

pub struct ProcessInference {
    worker: Mutex<Option<Worker>>,
    health: tonic_health::server::HealthReporter,
    dir: PathBuf,
    device: Device,
    timeout: Duration,
    shutdown: tokio_util::sync::CancellationToken,
}

impl ProcessInference {
    pub async fn monitor(&self) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => break,
                _ = interval.tick() => {
                    if let Ok(mut worker) = self.worker.try_lock() {
                        let alive = worker.as_mut().is_some_and(|w| matches!(w.child.try_wait(), Ok(None)));
                        if !alive {
                            self.health.clone().set_service_status("google.cloud.speech.v2.Speech", tonic_health::ServingStatus::NotServing).await;
                            self.health.clone().set_service_status("", tonic_health::ServingStatus::NotServing).await;
                        }
                    }
                }
            }
        }
    }

    pub async fn load(
        dir: &Path,
        device: Device,
        timeout: Duration,
        health: tonic_health::server::HealthReporter,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<Self> {
        device.validate()?;
        let worker = Self::spawn(dir, device, timeout, &shutdown).await?;
        Ok(Self {
            worker: Mutex::new(Some(worker)),
            health,
            dir: dir.into(),
            device,
            timeout,
            shutdown,
        })
    }

    async fn spawn(
        dir: &Path,
        device: Device,
        timeout: Duration,
        shutdown: &tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<Worker> {
        let mut child = Self::worker_command(dir, device)?
            .env("MIMI_VERBOSE", "0")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()?;
        let input = child.stdin.take().expect("piped worker stdin");
        let output = BufReader::new(child.stdout.take().expect("piped worker stdout"));
        let mut worker = Worker {
            child,
            input,
            output,
        };
        let result = tokio::select! {
            result = tokio::time::timeout(timeout, worker.read()) => result,
            _ = shutdown.cancelled() => {
                worker.stop().await;
                anyhow::bail!("model startup cancelled")
            }
        };
        match result {
            Ok(Ok(Reply::Ready)) => Ok(worker),
            _ => {
                worker.stop().await;
                anyhow::bail!(
                    "model initialization failed or timed out; inspect worker startup error"
                )
            }
        }
    }

    fn worker_command(dir: &Path, device: Device) -> anyhow::Result<tokio::process::Command> {
        let mut command = tokio::process::Command::new(std::env::current_exe()?);
        command
            .arg("worker")
            .arg("--model-dir")
            .arg(dir)
            .arg("--device")
            .arg(device.to_string());
        Ok(command)
    }

    async fn command(&self, command: Command) -> Result<(), Status> {
        let mut worker = self.worker.lock().await;
        worker
            .as_mut()
            .ok_or_else(|| Status::unavailable("inference worker stopped; restart service"))?
            .command(command)
            .await
            .map(|_| ())
            .map_err(|_| Status::internal("inference worker failed"))
    }
}

#[async_trait::async_trait]
impl Inference for ProcessInference {
    async fn begin(&self) -> Result<(), Status> {
        self.command(Command::Begin).await
    }

    async fn frame(&self, pcm: Vec<f32>) -> Result<Vec<String>, Status> {
        Ok(self
            .events(pcm)
            .await?
            .into_iter()
            .filter_map(|event| match event {
                crate::ports::Event::Word { text, .. } => Some(text),
                _ => None,
            })
            .collect())
    }

    async fn events(&self, pcm: Vec<f32>) -> Result<Vec<crate::ports::Event>, Status> {
        let mut worker = self.worker.lock().await;
        worker
            .as_mut()
            .ok_or_else(|| Status::unavailable("inference worker stopped; restart service"))?
            .command(Command::Frame(pcm))
            .await
            .map_err(|_| Status::internal("inference worker failed"))
    }

    async fn release(&self, cancel: bool) {
        if cancel {
            self.health
                .clone()
                .set_service_status(
                    "google.cloud.speech.v2.Speech",
                    tonic_health::ServingStatus::NotServing,
                )
                .await;
            self.health
                .clone()
                .set_service_status("", tonic_health::ServingStatus::NotServing)
                .await;
            if let Some(mut worker) = self.worker.lock().await.take() {
                worker.stop().await;
            }
            if !self.shutdown.is_cancelled() {
                match Self::spawn(&self.dir, self.device, self.timeout, &self.shutdown).await {
                    Ok(worker) => {
                        *self.worker.lock().await = Some(worker);
                        self.health
                            .clone()
                            .set_service_status(
                                "google.cloud.speech.v2.Speech",
                                tonic_health::ServingStatus::Serving,
                            )
                            .await;
                        self.health
                            .clone()
                            .set_service_status("", tonic_health::ServingStatus::Serving)
                            .await;
                    }
                    Err(_) => {
                        tracing::error!("worker recovery failed; service restart required")
                    }
                }
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn worker_command_preserves_device_and_model_path() {
        for device in [Device::Cpu, Device::Cuda(0), Device::Cuda(3)] {
            let command = ProcessInference::worker_command(Path::new("/models"), device).unwrap();
            let args: Vec<_> = command.as_std().get_args().collect();
            assert_eq!(
                args,
                [
                    "worker",
                    "--model-dir",
                    "/models",
                    "--device",
                    &device.to_string()
                ]
            );
        }
    }

    #[tokio::test]
    async fn actual_process_stops_and_is_reaped() {
        let mut child = tokio::process::Command::new("/bin/sh")
            .arg("-c")
            .arg("exec sleep 30")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut worker = Worker {
            child,
            input,
            output,
        };
        worker.stop().await;
        assert!(worker.child.try_wait().unwrap().is_some());
    }
}
