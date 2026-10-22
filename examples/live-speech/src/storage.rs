use anyhow::{Context, Result, ensure};
use std::{
    fs::{DirBuilder, OpenOptions},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const MAX_SECONDS: u64 = 14_400;
pub const CHUNK_BYTES: usize = crate::audio::FRAME_SAMPLES * 2;

pub fn byte_limit(seconds: u64, rate: usize) -> Result<usize> {
    ensure!(
        (1..=MAX_SECONDS).contains(&seconds),
        "duration must be 1–14400 seconds"
    );
    usize::try_from(seconds)?
        .checked_mul(rate)
        .and_then(|n| n.checked_mul(2))
        .context("audio byte limit overflow")
}

#[derive(Debug)]
pub struct Recording {
    directory: PathBuf,
    path: PathBuf,
    pub limit: usize,
}

impl Recording {
    pub fn create(scratch: &Path, seconds: u64) -> Result<(Self, tokio::fs::File)> {
        let scratch = scratch
            .canonicalize()
            .context("scratch directory must already exist")?;
        ensure!(scratch.is_dir(), "scratch path is not a directory");
        let source_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .context("source repository root")?;
        let repository = source_root
            .canonicalize()
            .unwrap_or_else(|_| source_root.to_owned());
        ensure!(
            !scratch.starts_with(repository),
            "scratch directory must be outside the source repository"
        );
        #[cfg(target_os = "linux")]
        {
            let filesystem = rustix::fs::statfs(&scratch).context("inspect scratch filesystem")?;
            ensure!(
                ![0x0102_1994, 0x8584_58f6].contains(&(filesystem.f_type as u64)),
                "scratch filesystem must not be tmpfs or ramfs"
            );
        }
        for volatile in [
            "/tmp",
            "/private/tmp",
            "/dev/shm",
            "/run",
            "/var/run",
            "/private/var/run",
        ] {
            ensure!(
                !scratch.starts_with(volatile),
                "scratch must be an explicit persistent disk directory, not {volatile}"
            );
        }
        Self::create_in(&scratch, seconds)
    }

    fn create_in(scratch: &Path, seconds: u64) -> Result<(Self, tokio::fs::File)> {
        let limit = byte_limit(seconds, crate::audio::RATE)?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let directory = scratch.join(format!(
            "whispers-{}-{stamp}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .context("create private recording directory")?;
        let recording = Self {
            path: directory.join("audio.pcm"),
            directory,
            limit,
        };
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&recording.path)
            .context("create private recording file")?;
        Ok((recording, tokio::fs::File::from_std(file)))
    }

    pub async fn reader(&self) -> Result<tokio::fs::File> {
        tokio::fs::File::open(&self.path)
            .await
            .context("open recording for incremental replay")
    }

    pub fn discard(&self) -> Result<()> {
        for result in [
            std::fs::remove_file(&self.path),
            std::fs::remove_dir(&self.directory),
        ] {
            if let Err(error) = result
                && error.kind() != std::io::ErrorKind::NotFound
            {
                return Err(error).context("private recording cleanup failed");
            }
        }
        Ok(())
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        let _ = self.discard();
    }
}

pub async fn persist_upload(
    mut file: tokio::fs::File,
    limit: usize,
    mut input: tokio::sync::mpsc::Receiver<Vec<u8>>,
    upload: tokio::sync::mpsc::Sender<Vec<u8>>,
) -> Result<()> {
    let mut total = 0usize;
    while let Some(chunk) = input.recv().await {
        ensure!(
            chunk.len() <= CHUNK_BYTES,
            "capture chunk exceeds upload bound"
        );
        total = total
            .checked_add(chunk.len())
            .context("recording byte counter overflow")?;
        ensure!(total <= limit, "recording disk quota exceeded");
        file.write_all(&chunk)
            .await
            .context("recording disk write failed; take stopped")?;
        upload
            .try_send(chunk)
            .context("STT upload queue full or disconnected; take stopped")?;
    }
    file.flush().await.context("recording disk flush failed")?;
    Ok(())
}

pub async fn read_chunk(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    buffer: &mut [u8; CHUNK_BYTES],
) -> Result<usize> {
    reader
        .read(buffer)
        .await
        .context("recording replay read failed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn four_hour_counters_and_duration_validation() {
        assert_eq!(byte_limit(14_400, 24_000).unwrap(), 691_200_000);
        assert_eq!(byte_limit(14_400, 192_000).unwrap(), 5_529_600_000);
        assert!(byte_limit(0, 24_000).is_err());
        assert!(byte_limit(14_401, 24_000).is_err());
        assert!(byte_limit(14_400, usize::MAX).is_err());
    }

    #[tokio::test]
    async fn disk_write_failure_and_oversized_chunks_fail_explicitly() {
        let (recording, file) = Recording::create_in(&std::env::temp_dir(), 1).unwrap();
        drop(file);
        let readonly = tokio::fs::File::open(&recording.path).await.unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let (upload, _uploaded) = tokio::sync::mpsc::channel(1);
        tx.send(vec![0; 2]).await.unwrap();
        drop(tx);
        let error = persist_upload(readonly, recording.limit, rx, upload)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("recording disk"));

        let (recording, file) = Recording::create_in(&std::env::temp_dir(), 1).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let (upload, _uploaded) = tokio::sync::mpsc::channel(1);
        tx.send(vec![0; CHUNK_BYTES + 2]).await.unwrap();
        drop(tx);
        assert!(
            persist_upload(file, recording.limit, rx, upload)
                .await
                .unwrap_err()
                .to_string()
                .contains("chunk exceeds")
        );
    }

    #[tokio::test]
    async fn four_hour_sparse_recording_replay_reads_only_bounded_chunks() {
        use tokio::io::AsyncSeekExt;
        let (recording, file) = Recording::create_in(&std::env::temp_dir(), MAX_SECONDS).unwrap();
        file.set_len(recording.limit as u64).await.unwrap();
        drop(file);
        let mut reader = recording.reader().await.unwrap();
        let mut buffer = [0; CHUNK_BYTES];
        assert_eq!(
            read_chunk(&mut reader, &mut buffer).await.unwrap(),
            CHUNK_BYTES
        );
        reader
            .seek(std::io::SeekFrom::End(-(CHUNK_BYTES as i64)))
            .await
            .unwrap();
        assert_eq!(
            read_chunk(&mut reader, &mut buffer).await.unwrap(),
            CHUNK_BYTES
        );
        assert_eq!(read_chunk(&mut reader, &mut buffer).await.unwrap(), 0);
        assert_eq!(
            std::fs::metadata(&recording.path).unwrap().len(),
            691_200_000
        );
    }

    #[tokio::test]
    async fn cancellation_unlinks_even_with_active_writer_and_full_upload_fails() {
        let (recording, file) = Recording::create_in(&std::env::temp_dir(), 1).unwrap();
        let path = recording.path.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let (upload, _uploaded) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(persist_upload(file, recording.limit, rx, upload));
        recording.discard().unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(tx);
        assert!(!path.exists());

        let (recording, file) = Recording::create_in(&std::env::temp_dir(), 1).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let (upload, _uploaded) = tokio::sync::mpsc::channel(1);
        tx.send(vec![0; CHUNK_BYTES]).await.unwrap();
        tx.send(vec![0; CHUNK_BYTES]).await.unwrap();
        drop(tx);
        assert!(
            persist_upload(file, recording.limit, rx, upload)
                .await
                .unwrap_err()
                .to_string()
                .contains("queue full")
        );
        assert!(Recording::create(Path::new(env!("CARGO_MANIFEST_DIR")), 1).is_err());
        assert!(Recording::create(Path::new("/tmp"), 1).is_err());
    }

    #[tokio::test]
    async fn private_owned_storage_quota_streaming_and_cancel_cleanup() {
        let base = std::env::temp_dir();
        let (recording, file) = Recording::create_in(&base, 1).unwrap();
        let path = recording.path.clone();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&recording.directory)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let (upload, mut uploaded) = tokio::sync::mpsc::channel(2);
        tx.send(vec![7; CHUNK_BYTES]).await.unwrap();
        drop(tx);
        persist_upload(file, recording.limit, rx, upload)
            .await
            .unwrap();
        assert_eq!(uploaded.recv().await.unwrap().len(), CHUNK_BYTES);
        let mut reader = recording.reader().await.unwrap();
        let mut chunk = [0; CHUNK_BYTES];
        assert_eq!(
            read_chunk(&mut reader, &mut chunk).await.unwrap(),
            CHUNK_BYTES
        );
        assert_eq!(read_chunk(&mut reader, &mut chunk).await.unwrap(), 0);
        drop(recording);
        assert!(!path.exists());

        let (recording, file) = Recording::create_in(&base, 1).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let (upload, _uploaded) = tokio::sync::mpsc::channel(1);
        tx.send(vec![0; 2]).await.unwrap();
        drop(tx);
        assert!(persist_upload(file, 1, rx, upload).await.is_err());
        recording.discard().unwrap();
        assert!(!recording.path.exists());
    }
}
