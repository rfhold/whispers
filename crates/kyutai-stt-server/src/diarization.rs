use crate::{
    config::DiarizationConfig,
    ports::{Error, Event},
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

pub const MAX_EVENTS: usize = 200_000;
pub const MAX_TRANSCRIPT: usize = 1_048_576;
pub const MAX_RESPONSE: usize = 4_194_304;
const MAX_OUTPUT: u64 = 16_777_216;
static NEXT: AtomicU64 = AtomicU64::new(0);

pub struct AudioBudget {
    bytes: usize,
    limit: usize,
}

impl AudioBudget {
    pub fn new(config: &DiarizationConfig) -> Self {
        Self {
            bytes: 0,
            limit: config.max_audio_bytes().min(691_200_000),
        }
    }
    pub fn push(&mut self, count: usize) -> Result<(), Error> {
        self.bytes = self
            .bytes
            .checked_add(count)
            .filter(|n| *n <= self.limit)
            .ok_or_else(|| Error::resource_exhausted("audio duration limit exceeded"))?;
        Ok(())
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

pub struct Session {
    dir: PathBuf,
    audio: PathBuf,
    output: PathBuf,
    file: Option<tokio::fs::File>,
    child: Option<tokio::process::Child>,
}

impl Session {
    pub fn new(config: &DiarizationConfig) -> Result<Self, Error> {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        let mut builder = std::fs::DirBuilder::new();
        builder.mode(0o700);
        let dir = loop {
            let stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let dir = config.scratch_dir.join(format!(
                "whispers-{}-{stamp}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match builder.create(&dir) {
                Ok(()) => break dir,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => return Err(Error::resource_exhausted("recording storage unavailable")),
            }
        };
        let mut session = Self {
            audio: dir.join("audio.pcm"),
            output: dir.join("segments.ndjson"),
            dir,
            file: None,
            child: None,
        };
        let file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&session.audio)
            .map_err(|_| Error::resource_exhausted("recording storage unavailable"))?;
        session.file = Some(tokio::fs::File::from_std(file));
        Ok(session)
    }

    pub async fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.file
            .as_mut()
            .expect("recording open")
            .write_all(bytes)
            .await
            .map_err(|_| Error::resource_exhausted("recording storage exhausted"))
    }

    pub async fn run(
        &mut self,
        config: &DiarizationConfig,
        duration: f64,
    ) -> Result<Vec<Segment>, Error> {
        if let Some(mut file) = self.file.take() {
            file.flush()
                .await
                .map_err(|_| Error::resource_exhausted("recording storage exhausted"))?;
        }
        self.child = Some(
            tokio::process::Command::new(&config.python)
                .arg(&config.worker_path)
                .arg("--audio")
                .arg(&self.audio)
                .arg("--model-dir")
                .arg(&config.model_dir)
                .arg("--output")
                .arg(&self.output)
                .arg("--device")
                .arg(config.device.to_string())
                .env("TMPDIR", &self.dir)
                .env("TMP", &self.dir)
                .env("TEMP", &self.dir)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .map_err(|_| Error::internal("diarization worker could not start"))?,
        );
        let status = self
            .child
            .as_mut()
            .unwrap()
            .wait()
            .await
            .map_err(|_| Error::internal("diarization worker failed"))?;
        if !status.success() {
            return Err(Error::internal("diarization worker failed"));
        }
        let metadata = tokio::fs::symlink_metadata(&self.output)
            .await
            .map_err(|_| invalid())?;
        if !metadata.is_file() || metadata.len() > MAX_OUTPUT {
            return Err(invalid());
        }
        let file = tokio::fs::File::open(&self.output)
            .await
            .map_err(|_| invalid())?;
        let mut reader = BufReader::new(file).take(MAX_OUTPUT + 1);
        let mut total = 0;
        let mut segments: Vec<Segment> = vec![];
        loop {
            let mut line = vec![];
            let n = (&mut reader)
                .take(4097)
                .read_until(b'\n', &mut line)
                .await
                .map_err(|_| invalid())?;
            if n == 0 {
                break;
            }
            total += n;
            if n > 4096 || total > MAX_OUTPUT as usize || segments.len() >= MAX_EVENTS {
                return Err(invalid());
            }
            let segment: Segment = serde_json::from_slice(&line).map_err(|_| invalid())?;
            if !segment.start.is_finite()
                || !segment.end.is_finite()
                || segment.start < 0.0
                || segment.end <= segment.start
                || segment.end > duration
                || segments.last().is_some_and(|last| last.end > segment.start)
                || segment.speaker.is_empty()
                || segment.speaker.len() > 128
                || !segment
                    .speaker
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
            {
                return Err(invalid());
            }
            segments.push(segment);
        }
        Ok(segments)
    }

    pub async fn cleanup(&mut self) -> Result<(), Error> {
        let mut reaped = Ok(());
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            reaped = child
                .wait()
                .await
                .map(|_| ())
                .map_err(|_| Error::internal("diarization worker cleanup failed"));
        }
        self.file.take();
        let removed = self.remove_files();
        reaped.and(removed)
    }

    fn remove_files(&self) -> Result<(), Error> {
        // Only this exclusively-created private request directory is owned. This also
        // removes native-library TMPDIR children; remove_dir_all does not follow links.
        match std::fs::remove_dir_all(&self.dir) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(Error::internal("recording cleanup failed")),
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // Normal cancellation is handled by the owning tracked task, which reaps first.
        if let Some(child) = &mut self.child {
            let _ = child.start_kill();
        }
        let _ = self.remove_files();
    }
}

fn invalid() -> Error {
    Error::internal("invalid diarization worker output")
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Segment {
    pub start: f64,
    pub end: f64,
    pub speaker: String,
}

pub async fn words(
    events: &[Event],
    segments: &[Segment],
    duration: f64,
) -> Result<Vec<(String, String)>, Error> {
    let mut windows: Vec<(&str, f64, Option<f64>)> = vec![];
    for event in events {
        match event {
            Event::Word {
                text, start_time, ..
            } => {
                if !start_time.is_finite() || *start_time < 0.0 {
                    return Err(invalid());
                }
                windows.push((text, *start_time, None));
            }
            Event::EndWord { stop_time } => {
                if !stop_time.is_finite() || *stop_time < 0.0 {
                    return Err(invalid());
                }
                if let Some(last) = windows.last_mut()
                    && last.2.is_none()
                    && *stop_time > last.1
                {
                    last.2 = Some(*stop_time);
                }
            }
        }
    }
    let mut words = vec![];
    for (i, (text, start, stop)) in windows.iter().enumerate() {
        if i.is_multiple_of(256) {
            tokio::task::yield_now().await;
        }
        let end = stop
            .unwrap_or_else(|| {
                windows
                    .get(i + 1)
                    .map_or(duration, |w| w.1)
                    .min(duration)
                    .min(start + 1.0)
            })
            .min(duration)
            .max(*start);
        let mut overlap: BTreeMap<&str, f64> = BTreeMap::new();
        let mut nearest: Option<(f64, &str)> = None;
        let first = segments
            .partition_point(|s| s.end < *start)
            .saturating_sub(1);
        let last = (segments.partition_point(|s| s.start <= end) + 1).min(segments.len());
        for segment in &segments[first..last] {
            let amount = (end.min(segment.end) - start.max(segment.start)).max(0.0);
            if amount > 0.0 {
                *overlap.entry(&segment.speaker).or_default() += amount;
            }
            let distance = (segment.start - end).max(start - segment.end).max(0.0);
            let candidate = (distance, segment.speaker.as_str());
            if nearest.is_none_or(|old| candidate < old) {
                nearest = Some(candidate);
            }
        }
        let mut best = ("", 0.0);
        for (label, amount) in overlap {
            if amount > best.1 {
                best = (label, amount);
            }
        }
        let label = if best.1 > 0.0 {
            best.0
        } else {
            nearest.filter(|n| n.0 <= 0.5).map_or("", |n| n.1)
        };
        for word in text.split_whitespace() {
            if words.len() >= MAX_EVENTS {
                return Err(Error::resource_exhausted("word count limit exceeded"));
            }
            words.push((word.to_owned(), label.to_owned()));
        }
    }
    Ok(words)
}
