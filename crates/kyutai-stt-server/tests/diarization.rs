mod support;
use kyutai_stt_server::{
    application::Application,
    config::Config,
    diarization::{self, Segment},
    ports::{Error, ErrorKind, Event, Inference},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::Storage;
use tokio::sync::Notify;

#[derive(Default)]
struct Fake {
    frames: AtomicUsize,
    release_started: Notify,
    release_continue: Notify,
    block_release: bool,
}
#[async_trait::async_trait]
impl Inference for Fake {
    async fn begin(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn frame(&self, _: Vec<f32>) -> Result<Vec<String>, Error> {
        Ok(vec![])
    }
    async fn events(&self, _: Vec<f32>) -> Result<Vec<Event>, Error> {
        Ok(if self.frames.fetch_add(1, Ordering::SeqCst) == 0 {
            vec![
                Event::Word {
                    text: "first actual words".into(),
                    tokens: vec![12, 3],
                    start_time: 0.0,
                },
                Event::EndWord { stop_time: 0.08 },
            ]
        } else {
            vec![]
        })
    }
    async fn release(&self, _: bool) -> Result<(), Error> {
        self.release_started.notify_one();
        if self.block_release {
            self.release_continue.notified().await;
        }
        Ok(())
    }
}
struct Excess {
    kind: &'static str,
    steps: AtomicUsize,
}
#[async_trait::async_trait]
impl Inference for Excess {
    async fn begin(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn frame(&self, _: Vec<f32>) -> Result<Vec<String>, Error> {
        Ok(vec![])
    }
    async fn events(&self, _: Vec<f32>) -> Result<Vec<Event>, Error> {
        if self.steps.fetch_add(1, Ordering::SeqCst) != 0 {
            return Ok(vec![]);
        }
        Ok(match self.kind {
            "transcript" => vec![word(&"a".repeat(1_048_577), 0.0)],
            "event count" => vec![Event::EndWord { stop_time: 0.0 }; 200_001],
            "tokens" => vec![Event::Word {
                text: "test".into(),
                tokens: vec![0; 4_194_305],
                start_time: 0.0,
            }],
            "words" => vec![word(&"a ".repeat(200_001), 0.0)],
            "wire" => vec![word(&"a ".repeat(100_000), 0.0)],
            _ => unreachable!(),
        })
    }
    async fn release(&self, _: bool) -> Result<(), Error> {
        Ok(())
    }
}

fn app(storage: &Storage, fake: Arc<dyn Inference>) -> Application {
    let config: Config =
        toml::from_str(include_str!("../../../config/kyutai-stt-cpu.toml")).unwrap();
    Application::new(
        Config {
            diarization: Some(storage.config()),
            ..config
        },
        fake,
    )
}
fn audio() -> kyutai_stt_server::application::Audio {
    Box::pin(futures_util::stream::once(async { Ok(vec![0; 3840]) }))
}
fn word(text: &str, time: f64) -> Event {
    Event::Word {
        text: text.into(),
        tokens: vec![],
        start_time: time,
    }
}
fn segment(start: f64, end: f64, speaker: &str) -> Segment {
    Segment {
        start,
        end,
        speaker: speaker.into(),
    }
}

#[test]
fn opt_in_config_variants_and_validation_caps() {
    let cpu = include_str!("../../../config/kyutai-stt-diarization-cpu.toml");
    let cuda = include_str!("../../../config/kyutai-stt-diarization-cuda.toml");
    for value in [cpu, cuda] {
        let config: Config = toml::from_str(value).unwrap();
        assert_eq!(config.max_audio_seconds, 60);
        assert_eq!(config.request_timeout_seconds, 28_800);
        let config = config.diarization.unwrap();
        assert_eq!(config.max_audio_bytes(), 691_200_000);
        assert_eq!(
            config.python.to_str().unwrap(),
            "/opt/diarization/.venv/bin/python"
        );
        assert_eq!(
            config.worker_path.to_str().unwrap(),
            "/opt/diarization/worker.py"
        );
        assert_eq!(config.scratch_dir.to_str().unwrap(), "/recordings");
    }
    let storage = Storage::new("exit 0");
    let path = storage.0.join("config.toml");
    std::fs::write(&path, cpu).unwrap();
    assert!(Config::read(&path).is_ok());
    for (from, to) in [
        ("max_audio_seconds = 14400", "max_audio_seconds = 14401"),
        (
            "finalization_timeout_seconds = 14400",
            "finalization_timeout_seconds = 14401",
        ),
        (
            "request_timeout_seconds = 28800",
            "request_timeout_seconds = 28801",
        ),
        (
            "scratch_dir = \"/recordings\"",
            "scratch_dir = \"relative\"",
        ),
    ] {
        std::fs::write(&path, cpu.replace(from, to)).unwrap();
        assert!(Config::read(&path).is_err(), "{to}");
    }
}

#[test]
fn four_hour_counter_and_overflow_are_bounded_without_audio_allocation() {
    let storage = Storage::new("exit 0");
    let config = storage.config();
    let mut budget = diarization::AudioBudget::new(&config);
    for _ in 0..180_000 {
        budget.push(3840).unwrap();
    }
    assert_eq!(budget.bytes(), 691_200_000);
    assert_eq!(
        budget.push(2).unwrap_err().code(),
        ErrorKind::ResourceExhausted
    );
    let mut budget = diarization::AudioBudget::new(&config);
    assert_eq!(
        budget.push(usize::MAX).unwrap_err().code(),
        ErrorKind::ResourceExhausted
    );
}

#[tokio::test]
async fn attribution_windows_ties_nearest_unknown_and_unpaired_end() {
    let segments = vec![
        segment(0.0, 0.5, "B"),
        segment(0.5, 1.0, "A"),
        segment(2.0, 2.1, "C"),
    ];
    let events = vec![
        Event::EndWord { stop_time: 0.0 },
        word("two words", 0.0),
        Event::EndWord { stop_time: 1.0 },
        word("near", 1.25),
        word("unknown", 4.0),
    ];
    let labels = diarization::words(&events, &segments, 5.0).await.unwrap();
    assert_eq!(
        labels,
        [
            ("two".into(), "A".into()),
            ("words".into(), "A".into()),
            ("near".into(), "C".into()),
            ("unknown".into(), "".into())
        ]
    );
    assert_eq!(
        diarization::words(
            &[word("fallback", 0.0), word("next", 0.25)],
            &[segment(0.0, 0.25, "A"), segment(0.25, 1.0, "B")],
            1.0
        )
        .await
        .unwrap()[0]
            .1,
        "A"
    );
    assert_eq!(
        diarization::words(&[word("cap", 0.0)], &[segment(1.6, 3.0, "A")], 3.0)
            .await
            .unwrap()[0]
            .1,
        ""
    );
    assert_eq!(
        diarization::words(&[word("near", 0.0)], &[segment(1.5, 2.0, "A")], 2.0)
            .await
            .unwrap()[0]
            .1,
        "A"
    );
    assert!(
        diarization::words(&[word("bad", f64::NAN)], &[], 1.0)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn success_final_is_cumulative_private_and_has_no_public_offsets() {
    use std::os::unix::fs::PermissionsExt;
    let storage = Storage::new(
        "test \"$TMPDIR/audio.pcm\" = \"$2\" || exit 91\ntest \"$TMP\" = \"$TMPDIR\" || exit 92\ntest \"$TEMP\" = \"$TMPDIR\" || exit 93\nmkdir \"$TMPDIR/native-cache\"\necho temp > \"$TMPDIR/native-cache/file\"\nprintf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"S1\"}' > \"$6\"\nchmod 600 \"$6\"\n",
    );
    let config = storage.config();
    assert_eq!(config.max_audio_bytes(), 691_200_000);
    let mut session = diarization::Session::new(&config).unwrap();
    let dir = std::fs::read_dir(&config.scratch_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(
        std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(dir.join("audio.pcm"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    session.write(&[0; 2]).await.unwrap();
    session.cleanup().await.unwrap();
    assert!(storage.empty());
    let app = app(&storage, Arc::new(Fake::default()));
    let mut rx = app.start_diarization(audio(), Duration::from_secs(3), true, app.admit().unwrap());
    let mut finals = 0;
    while let Some(message) = rx.recv().await {
        let message = message.unwrap();
        let response = message.response();
        let alt = &response.results[0].alternatives[0];
        if message.is_final {
            finals += 1;
            assert_eq!(alt.transcript, "first actual words");
            assert_eq!(alt.words.len(), 3);
            for word in &alt.words {
                assert_eq!(word.speaker_label, "S1");
                assert!(word.start_offset.is_none());
                assert!(word.end_offset.is_none());
            }
        } else {
            assert!(alt.words.is_empty());
        }
    }
    app.tasks.close();
    app.tasks.wait().await;
    assert_eq!(finals, 1);
    assert!(storage.empty());
}

#[tokio::test]
async fn malformed_missing_oversized_worker_failure_never_publish_final() {
    for script in [
        "exit 1",
        "exit 0",
        "echo 'invalid' > \"$6\"",
        "printf '%s\\n' '{\"start\":0.05,\"end\":0.04,\"speaker\":\"A\"}' > \"$6\"",
        "printf '%s\\n' '{\"start\":0,\"end\":2,\"speaker\":\"A\"}' > \"$6\"",
        "printf '%s\\n' '{\"start\":0,\"end\":0.06,\"speaker\":\"A\"}' '{\"start\":0.05,\"end\":0.08,\"speaker\":\"A\"}' > \"$6\"",
        "printf '%s\\n' '{\"start\":0,\"end\":0.01,\"speaker\":\"bad label\"}' > \"$6\"",
        "printf '%s\\n' '{\"start\":0,\"end\":0.01,\"speaker\":\"A\",\"text\":\"forbidden\"}' > \"$6\"",
        "printf '%s\\n' '{\"start\":0,\"end\":NaN,\"speaker\":\"A\"}' > \"$6\"",
        "awk 'BEGIN { for (i=0;i<200001;i++) printf \"{\\\"start\\\":%.8f,\\\"end\\\":%.8f,\\\"speaker\\\":\\\"A\\\"}\\n\", i/10000000, (i+1)/10000000 }' > \"$6\"",
        "dd if=/dev/zero of=\"$6\" bs=4097 count=1 2>/dev/null",
        "dd if=/dev/zero of=\"$6\" bs=1048576 count=17 2>/dev/null",
    ] {
        let storage = Storage::new(script);
        let mut app = app(&storage, Arc::new(Fake::default()));
        app.config
            .diarization
            .as_mut()
            .unwrap()
            .finalization_timeout_seconds = 5;
        let mut rx =
            app.start_diarization(audio(), Duration::from_secs(5), false, app.admit().unwrap());
        assert_eq!(
            rx.recv().await.unwrap().err().unwrap().code(),
            ErrorKind::Internal,
            "{script}"
        );
        app.tasks.close();
        app.tasks.wait().await;
        assert!(storage.empty(), "{script}");
    }
}

#[tokio::test]
async fn bounded_event_transcript_word_and_wire_caps_fail_explicitly() {
    let label = "S".repeat(128);
    let script =
        format!("printf '%s\\n' '{{\"start\":0,\"end\":0.08,\"speaker\":\"{label}\"}}' > \"$6\"\n");
    for kind in ["transcript", "event count", "tokens", "words", "wire"] {
        let storage = Storage::new(&script);
        let mut app = app(
            &storage,
            Arc::new(Excess {
                kind,
                steps: AtomicUsize::new(0),
            }),
        );
        app.config
            .diarization
            .as_mut()
            .unwrap()
            .finalization_timeout_seconds = 5;
        let mut rx =
            app.start_diarization(audio(), Duration::from_secs(5), false, app.admit().unwrap());
        assert_eq!(
            rx.recv().await.unwrap().err().unwrap().code(),
            ErrorKind::ResourceExhausted,
            "{kind}"
        );
        app.tasks.close();
        app.tasks.wait().await;
        assert!(storage.empty());
    }
}

#[tokio::test]
async fn cleanup_failure_with_seven_interims_never_publishes_final_success() {
    use std::os::unix::fs::PermissionsExt;
    struct RestorePermissions(std::path::PathBuf);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            for entry in std::fs::read_dir(&self.0).unwrap().flatten() {
                let _ =
                    std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o700));
            }
        }
    }
    let storage = Storage::new(
        "printf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"S1\"}' > \"$6\"\nchmod 500 \"$TMPDIR\"\n",
    );
    let scratch = storage.config().scratch_dir;
    let _restore = RestorePermissions(scratch.clone());
    // Privileged test environments bypass directory permissions. Probe the exact
    // failure first, then restore it before any request or assertion can fail.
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

    let app = app(&storage, Arc::new(Fake::default()));
    let input = Box::pin(tokio_stream::iter((0..7).map(|_| Ok(vec![0; 3840]))));
    let mut rx = app.start_diarization(input, Duration::from_secs(3), true, app.admit().unwrap());
    app.tasks.close();
    tokio::time::timeout(Duration::from_secs(3), app.tasks.wait())
        .await
        .unwrap();
    assert_eq!(rx.len(), 8);
    for _ in 0..7 {
        assert!(!rx.recv().await.unwrap().unwrap().is_final);
    }
    let error = rx
        .recv()
        .await
        .unwrap()
        .err()
        .expect("cleanup failure must remain visible");
    assert_eq!(error.code(), ErrorKind::Internal);
    assert_eq!(error.message, "recording cleanup failed");
    assert!(rx.recv().await.is_none());
    assert!(app.shutdown.is_cancelled());
    assert_eq!(app.admit().err().unwrap().code(), ErrorKind::Unavailable);
}

#[tokio::test]
async fn final_delivery_after_release_obeys_both_deadlines_cancel_and_shutdown() {
    for mode in ["overall", "finalization", "cancel", "shutdown"] {
        let storage = Storage::new(
            "printf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"S1\"}' > \"$6\"\n",
        );
        let engine = Arc::new(Fake {
            block_release: true,
            ..Default::default()
        });
        let mut app = app(&storage, engine.clone());
        app.config
            .diarization
            .as_mut()
            .unwrap()
            .finalization_timeout_seconds = if mode == "finalization" { 1 } else { 5 };
        let timeout = if mode == "overall" {
            Duration::from_millis(200)
        } else {
            Duration::from_secs(5)
        };
        let input = Box::pin(tokio_stream::iter((0..7).map(|_| Ok(vec![0; 3840]))));
        let mut rx = Some(app.start_diarization(input, timeout, true, app.admit().unwrap()));
        tokio::time::timeout(Duration::from_secs(3), engine.release_started.notified())
            .await
            .unwrap();
        assert!(storage.empty());
        assert_eq!(rx.as_ref().unwrap().len(), 7, "no final before release");
        assert!(app.admit().is_err());
        match mode {
            "overall" => tokio::time::sleep(Duration::from_millis(220)).await,
            "finalization" => tokio::time::sleep(Duration::from_millis(1100)).await,
            "cancel" => {
                rx.take();
            }
            "shutdown" => app.shutdown.cancel(),
            _ => unreachable!(),
        }
        engine.release_continue.notify_one();
        app.tasks.close();
        tokio::time::timeout(Duration::from_secs(3), app.tasks.wait())
            .await
            .unwrap();
        if let Some(mut rx) = rx {
            for _ in 0..7 {
                assert!(!rx.recv().await.unwrap().unwrap().is_final);
            }
            let error = rx
                .recv()
                .await
                .unwrap()
                .err()
                .expect("expired or stopped call must not publish a final");
            assert_eq!(
                error.code(),
                if mode == "shutdown" {
                    ErrorKind::Unavailable
                } else {
                    ErrorKind::DeadlineExceeded
                }
            );
            assert!(rx.recv().await.is_none());
        }
    }
}

#[tokio::test]
async fn upload_validation_and_cancellation_remove_owned_recordings() {
    for (bytes, expected) in [
        (vec![], ErrorKind::InvalidArgument),
        (vec![0], ErrorKind::InvalidArgument),
        (vec![0; 48_002], ErrorKind::ResourceExhausted),
    ] {
        let storage = Storage::new("exit 99");
        let mut app = app(&storage, Arc::new(Fake::default()));
        app.config.diarization.as_mut().unwrap().max_audio_seconds = 1;
        let input = Box::pin(futures_util::stream::once(async { Ok(bytes) }));
        let mut rx =
            app.start_diarization(input, Duration::from_secs(3), false, app.admit().unwrap());
        assert_eq!(rx.recv().await.unwrap().err().unwrap().code(), expected);
        app.tasks.close();
        app.tasks.wait().await;
        assert!(storage.empty());
    }
    let storage = Storage::new("exit 99");
    let engine = Arc::new(Fake {
        block_release: true,
        ..Default::default()
    });
    let app = app(&storage, engine.clone());
    let (tx, input) = tokio::sync::mpsc::channel(1);
    let rx = app.start_diarization(
        Box::pin(tokio_stream::wrappers::ReceiverStream::new(input)),
        Duration::from_secs(3),
        false,
        app.admit().unwrap(),
    );
    tx.send(Ok(vec![0; 3840])).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while engine.frames.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!storage.empty());
    drop(rx);
    tokio::time::timeout(Duration::from_secs(3), engine.release_started.notified())
        .await
        .unwrap();
    assert!(storage.empty());
    assert!(app.admit().is_err());
    engine.release_continue.notify_one();
    app.tasks.close();
    app.tasks.wait().await;
    assert!(app.admit().is_ok());
}

#[tokio::test]
async fn empty_valid_worker_output_leaves_labels_unassigned() {
    let storage = Storage::new("touch \"$6\"");
    let app = app(&storage, Arc::new(Fake::default()));
    let mut rx =
        app.start_diarization(audio(), Duration::from_secs(3), false, app.admit().unwrap());
    let result = rx.recv().await.unwrap().unwrap();
    assert!(result.is_final);
    assert_eq!(result.words.len(), 3);
    assert!(result.words.iter().all(|word| word.1.is_empty()));
    app.tasks.close();
    app.tasks.wait().await;
    assert!(storage.empty());
}

#[tokio::test]
async fn deadline_cancel_shutdown_reap_and_clean_before_readmission() {
    for mode in ["deadline", "cancel", "shutdown", "finalization"] {
        let storage = Storage::new(
            "test \"$TMPDIR/audio.pcm\" = \"$2\" || exit 91\ntest \"$TMP\" = \"$TMPDIR\" || exit 92\ntest \"$TEMP\" = \"$TMPDIR\" || exit 93\nmkdir \"$TMPDIR/native-cache\"\necho temp > \"$TMPDIR/native-cache/file\"\necho $$ > \"$4/pid\"\necho partial > \"$6.random-staging\"\nexec sleep 30\n",
        );
        let engine = Arc::new(Fake {
            block_release: true,
            ..Default::default()
        });
        let app = app(&storage, engine.clone());
        let timeout = if mode == "deadline" {
            Duration::from_millis(200)
        } else {
            Duration::from_secs(5)
        };
        let mut rx = Some(app.start_diarization(audio(), timeout, false, app.admit().unwrap()));
        storage.started().await;
        assert!(!storage.empty());
        match mode {
            "cancel" => {
                rx.take();
            }
            "shutdown" => app.shutdown.cancel(),
            _ => {}
        }
        tokio::time::timeout(Duration::from_secs(3), engine.release_started.notified())
            .await
            .unwrap();
        assert!(storage.reaped(), "{mode}");
        assert!(storage.empty(), "{mode}");
        assert!(
            app.admit().is_err(),
            "admission must be retained through native cleanup"
        );
        engine.release_continue.notify_one();
        app.tasks.close();
        app.tasks.wait().await;
        if let Some(rx) = rx.as_mut() {
            let error = rx.recv().await.unwrap().err().unwrap();
            assert_eq!(
                error.code(),
                if mode == "shutdown" {
                    ErrorKind::Unavailable
                } else {
                    ErrorKind::DeadlineExceeded
                }
            );
        }
        if mode != "shutdown" {
            assert!(app.admit().is_ok());
        }
    }
}
