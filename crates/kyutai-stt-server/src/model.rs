use std::{io::Read, path::Path};

use anyhow::{Context, Result};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

#[derive(serde::Deserialize)]
pub struct Manifest {
    pub repository: String,
    pub revision: String,
    pub files: Vec<Artifact>,
}

#[derive(serde::Deserialize)]
pub struct Artifact {
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
}

pub fn manifest() -> Manifest {
    serde_json::from_str(include_str!(
        "../../../services/kyutai-stt/model/manifest.json"
    ))
    .expect("embedded manifest")
}

pub fn verify_file(dir: &Path, artifact: &Artifact) -> Result<()> {
    let path = dir.join(&artifact.name);
    let mut file = std::fs::File::open(&path).with_context(|| {
        format!(
            "missing model artifact {}; run prepare-model explicitly",
            artifact.name
        )
    })?;
    anyhow::ensure!(
        file.metadata()?.len() == artifact.bytes,
        "model artifact size mismatch: {}",
        artifact.name
    );
    let mut hash = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    anyhow::ensure!(
        format!("{:x}", hash.finalize()) == artifact.sha256,
        "model artifact checksum mismatch: {}",
        artifact.name
    );
    Ok(())
}

pub fn verify(dir: &Path) -> Result<()> {
    for artifact in manifest().files {
        verify_file(dir, &artifact)?;
    }
    Ok(())
}

pub async fn prepare(dir: &Path) -> Result<()> {
    tokio::fs::create_dir_all(dir).await?;
    let manifest = manifest();
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(7200))
        .build()?;
    for artifact in manifest.files {
        if dir.join(&artifact.name).exists() {
            verify_file(dir, &artifact)?;
            continue;
        }
        tracing::info!(
            artifact = artifact.name,
            bytes = artifact.bytes,
            "preparing pinned model artifact"
        );
        let url = format!(
            "https://huggingface.co/{}/resolve/{}/{}",
            manifest.repository, manifest.revision, artifact.name
        );
        let mut response = client
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .bytes_stream();
        let part = dir.join(format!("{}.part", artifact.name));
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&part)
            .await?;
        let mut hash = Sha256::new();
        let mut bytes = 0u64;
        while let Some(chunk) = response.next().await {
            let chunk = chunk?;
            bytes += chunk.len() as u64;
            anyhow::ensure!(
                bytes <= artifact.bytes,
                "model download exceeds pinned size"
            );
            hash.update(&chunk);
            file.write_all(&chunk).await?;
        }
        file.sync_all().await?;
        anyhow::ensure!(
            bytes == artifact.bytes && format!("{:x}", hash.finalize()) == artifact.sha256,
            "model download failed integrity check"
        );
        tokio::fs::rename(part, dir.join(&artifact.name)).await?;
    }
    Ok(())
}
