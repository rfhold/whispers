use kyutai_stt_server::config::{Device, DiarizationConfig};
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);

pub struct Storage(pub PathBuf);
impl Storage {
    pub fn new(script: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "whispers-diarization-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        std::fs::create_dir(path.join("recordings")).unwrap();
        std::fs::write(path.join("worker.sh"), script).unwrap();
        Self(path)
    }
    pub fn config(&self) -> DiarizationConfig {
        DiarizationConfig {
            python: "/bin/sh".into(),
            worker_path: self.0.join("worker.sh"),
            model_dir: self.0.clone(),
            scratch_dir: self.0.join("recordings"),
            device: Device::Cpu,
            max_audio_seconds: 14_400,
            finalization_timeout_seconds: 1,
        }
    }
    pub fn empty(&self) -> bool {
        std::fs::read_dir(self.0.join("recordings"))
            .unwrap()
            .next()
            .is_none()
    }
    pub async fn started(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !self.0.join("pid").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    pub fn reaped(&self) -> bool {
        let pid = std::fs::read_to_string(self.0.join("pid")).unwrap();
        !std::process::Command::new("/bin/kill")
            .arg("-0")
            .arg(pid.trim())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    }
}
impl Drop for Storage {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
