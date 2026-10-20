use std::process::Stdio;

use serde::Deserialize;
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStdin, ChildStdout, Command},
};
use tonic::Status;

use crate::config::Config;

pub const MAX_FRAME: usize = 65536;
pub const CUDA_UNAVAILABLE: &str =
    "requested CUDA device unavailable or incompatible; no CPU fallback";

#[derive(Deserialize)]
pub struct Reply {
    pub status: String,
    #[serde(default)]
    pub audio: String,
}

pub struct Worker {
    child: Child,
    stdin: ChildStdin,
    stdout: ChildStdout,
}

fn failed() -> Status {
    Status::unavailable("inference worker unavailable; restart service")
}

impl Worker {
    pub async fn spawn(config: &Config) -> Result<Self, Status> {
        std::fs::canonicalize(&config.worker).map_err(|_| failed())?;
        let mut child = Command::new(&config.python)
            .args([
                &config.worker,
                "--model-dir",
                &config.model_dir,
                "--threads",
                &config.threads.to_string(),
                "--device",
                &config.device,
            ])
            .env("HF_HUB_OFFLINE", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| failed())?;
        let stdin = child.stdin.take().ok_or_else(failed)?;
        let stdout = child.stdout.take().ok_or_else(failed)?;
        let mut worker = Self {
            child,
            stdin,
            stdout,
        };
        let ready = tokio::time::timeout(
            std::time::Duration::from_secs(config.load_timeout_seconds),
            worker.read(),
        )
        .await;
        if matches!(&ready, Ok(Ok(Reply { status, .. })) if status == "cuda_unavailable") {
            worker.stop().await;
            return Err(Status::unavailable(CUDA_UNAVAILABLE));
        }
        if !matches!(ready, Ok(Ok(Reply { status, .. })) if status == "ready") {
            worker.stop().await;
            return Err(failed());
        }
        Ok(worker)
    }

    async fn read(&mut self) -> Result<Reply, Status> {
        let length = self.stdout.read_u32().await.map_err(|_| failed())? as usize;
        if length == 0 || length > MAX_FRAME {
            return Err(failed());
        }
        let mut data = vec![0; length];
        self.stdout
            .read_exact(&mut data)
            .await
            .map_err(|_| failed())?;
        serde_json::from_slice(&data).map_err(|_| failed())
    }

    pub async fn exchange(&mut self, request: Value) -> Result<Reply, Status> {
        let data = serde_json::to_vec(&request).map_err(|_| failed())?;
        if data.len() > MAX_FRAME {
            return Err(Status::resource_exhausted("worker frame limit"));
        }
        self.stdin
            .write_u32(data.len() as u32)
            .await
            .map_err(|_| failed())?;
        self.stdin.write_all(&data).await.map_err(|_| failed())?;
        self.stdin.flush().await.map_err(|_| failed())?;
        self.read().await
    }

    pub async fn stop(&mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }

    pub fn is_exited(&mut self) -> Result<bool, Status> {
        self.child
            .try_wait()
            .map(|status| status.is_some())
            .map_err(|_| failed())
    }
}
