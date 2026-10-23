use super::*;
use std::os::unix::fs::PermissionsExt;

struct RestorePermissions(std::path::PathBuf);
impl Drop for RestorePermissions {
    fn drop(&mut self) {
        for entry in std::fs::read_dir(&self.0).unwrap().flatten() {
            let _ = std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o700));
        }
    }
}

pub(super) async fn cleanup_failure_graph(exporter: &InMemorySpanExporter) {
    let storage = support::Storage::new(
        "printf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"PRIVATE_SPEAKER_SENTINEL\"}' > \"$6\"\nchmod 500 \"$TMPDIR\"\n",
    );
    let scratch = storage.config().scratch_dir;
    let _restore = RestorePermissions(scratch.clone());
    let probe = scratch.join("permission-probe");
    std::fs::create_dir(&probe).unwrap();
    let file = probe.join("file");
    std::fs::write(&file, []).unwrap();
    std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o500)).unwrap();
    let denied = std::fs::remove_file(&file).is_err();
    std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_dir_all(&probe).unwrap();
    if !denied {
        return;
    }

    exporter.reset();
    let h = Harness::with_diarization(Arc::new(Fake::default()), Some(storage.config())).await;
    let mut output = h.app.start_diarization(
        Box::pin(tokio_stream::iter(vec![Ok(vec![0; 3840])])),
        Duration::from_secs(3),
        false,
        h.app.admit().unwrap(),
    );
    assert_eq!(
        output
            .recv()
            .await
            .unwrap()
            .err()
            .expect("cleanup error")
            .kind,
        kyutai_stt_server::ports::ErrorKind::Internal
    );
    assert!(h.app.shutdown.is_cancelled());
    h.close().await;
    settle().await;
    let data = spans(exporter);
    graph(&data, false, "failure");
    let session = data.iter().find(|s| s.name == "inference.session").unwrap();
    let cleanup = data.iter().find(|s| s.name == "inference.cleanup").unwrap();
    let rpc = data.iter().find(|s| s.name == "stt.rpc").unwrap();
    assert_eq!(attr(session, "outcome").as_str(), "success");
    assert_eq!(attr(cleanup, "outcome").as_str(), "failure");
    assert_eq!(attr(rpc, "failure_stage").as_str(), "cleanup");
    assert!(
        rpc.attributes
            .iter()
            .all(|a| a.key.as_str() != "grpc_status")
    );
    assert!(!format!("{data:?}").contains("PRIVATE_"));
}

pub(super) async fn final_delivery_graphs(exporter: &InMemorySpanExporter) {
    for mode in ["deadline", "cancelled", "shutdown"] {
        exporter.reset();
        let storage = support::Storage::new(
            "printf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"PRIVATE_SPEAKER_SENTINEL\"}' > \"$6\"\n",
        );
        let h = Harness::with_diarization(
            Arc::new(Fake {
                block_release: true,
                ..Default::default()
            }),
            Some(storage.config()),
        )
        .await;
        let timeout = if mode == "deadline" {
            Duration::from_millis(300)
        } else {
            Duration::from_secs(3)
        };
        let output = h.app.start_diarization(
            Box::pin(tokio_stream::iter(vec![Ok(vec![0; 3840])])),
            timeout,
            false,
            h.app.admit().unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(2), h.engine.cancel_started.notified())
            .await
            .unwrap();
        settle().await;
        let data = spans(exporter);
        let session = data.iter().find(|s| s.name == "inference.session").unwrap();
        assert_eq!(attr(session, "outcome").as_str(), "success");
        assert!(
            data.iter()
                .all(|s| s.name != "stt.rpc" && s.name != "inference.cleanup")
        );
        let mut output = if mode == "cancelled" {
            drop(output);
            None
        } else {
            Some(output)
        };
        if mode == "deadline" {
            tokio::time::sleep(Duration::from_millis(350)).await;
        }
        if mode == "shutdown" {
            h.app.shutdown.cancel();
        }
        h.engine.finish_cancel.notify_one();
        if let Some(output) = output.as_mut() {
            let kind = output
                .recv()
                .await
                .unwrap()
                .err()
                .expect("final delivery failure")
                .kind;
            assert_eq!(
                kind,
                if mode == "deadline" {
                    kyutai_stt_server::ports::ErrorKind::DeadlineExceeded
                } else {
                    kyutai_stt_server::ports::ErrorKind::Unavailable
                }
            );
        }
        h.close().await;
        settle().await;
        let data = spans(exporter);
        graph(
            &data,
            false,
            if mode == "shutdown" { "failure" } else { mode },
        );
        let cleanup = data.iter().find(|s| s.name == "inference.cleanup").unwrap();
        let rpc = data.iter().find(|s| s.name == "stt.rpc").unwrap();
        assert_eq!(attr(cleanup, "outcome").as_str(), "success");
        assert_eq!(
            attr(rpc, "failure_stage").as_str(),
            if mode == "shutdown" {
                "shutdown"
            } else {
                "downstream"
            }
        );
        assert!(
            rpc.attributes
                .iter()
                .all(|a| a.key.as_str() != "grpc_status")
        );
    }
}
