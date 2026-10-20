use std::{path::PathBuf, time::Duration};

use kyutai_stt_server::{config::Config, model};

#[test]
fn native_config_matches_verified_upstream_shape() {
    let config: moshi::lm::Config =
        toml::from_str(include_str!("../../../services/kyutai-stt/model/lm.toml")).unwrap();
    assert_eq!(config.audio_codebooks, 32);
    assert_eq!(config.transformer.d_model, 2048);
    assert_eq!(config.transformer.context, 375);
}

#[test]
fn immutable_manifest_rejects_missing_model_without_network() {
    assert!(model::verify(&PathBuf::from("/nonexistent-kyutai-stt-models")).is_err());
    let config = Config::read(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/kyutai-stt-cpu.toml"),
    )
    .unwrap();
    assert_eq!(config.model_id, "kyutai-stt-2.6b-en");
}

#[test]
fn artifact_integrity_rejects_corruption() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!(
            "integrity-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("test.bin");
    std::fs::write(&path, b"fabricated").unwrap();
    let mut artifact = model::Artifact {
        name: "test.bin".into(),
        bytes: 10,
        sha256: "00".repeat(32),
    };
    assert!(
        model::verify_file(&root, &artifact)
            .unwrap_err()
            .to_string()
            .contains("checksum mismatch")
    );
    artifact.bytes = 11;
    assert!(
        model::verify_file(&root, &artifact)
            .unwrap_err()
            .to_string()
            .contains("size mismatch")
    );
    std::fs::remove_file(path).unwrap();
    std::fs::remove_dir(root).unwrap();
}

#[tokio::test]
async fn native_worker_fails_closed_before_ready_on_missing_models() {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_kyutai-stt-server"));
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        command
            .arg("worker")
            .arg("--model-dir")
            .arg("/nonexistent-kyutai-stt-models")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains("missing model artifact"));
}

#[cfg(not(feature = "cuda"))]
#[tokio::test]
async fn cpu_binary_rejects_cuda_in_service_and_worker_before_model_load() {
    let config =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/kyutai-stt-cuda.toml");
    for args in [
        vec!["--config", config.to_str().unwrap()],
        vec![
            "worker",
            "--model-dir",
            "/nonexistent-kyutai-stt-models",
            "--device",
            "cuda:3",
        ],
    ] {
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::process::Command::new(env!("CARGO_BIN_EXE_kyutai-stt-server"))
                .args(args)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains("without the cuda feature"), "{error}");
        assert!(!error.contains("missing model artifact"));
    }
}

#[tokio::test]
async fn health_cli_requires_serving_status() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (reporter, service) = tonic_health::server::health_reporter();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let stop = shutdown.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.cancelled_owned(),
            )
            .await
            .unwrap();
    });
    for (status, expected) in [
        (tonic_health::ServingStatus::NotServing, false),
        (tonic_health::ServingStatus::Serving, true),
    ] {
        reporter
            .set_service_status("google.cloud.speech.v2.Speech", status)
            .await;
        let result = tokio::process::Command::new(env!("CARGO_BIN_EXE_kyutai-stt-server"))
            .arg("health")
            .arg("--endpoint")
            .arg(&endpoint)
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert_eq!(result.status.success(), expected);
    }
    shutdown.cancel();
    server.await.unwrap();
}
