use super::*;
use std::sync::{Mutex, atomic::AtomicUsize};
use tokio::sync::Notify;

#[derive(Default)]
struct Probe {
    loads: AtomicUsize,
    warmups: AtomicUsize,
    frames: AtomicUsize,
    resets: AtomicUsize,
    entered: Notify,
    reset_entered: Notify,
    frame_gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    reset_gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    failure: u8,
}
struct Fake(Arc<Probe>);
impl Backend for Fake {
    fn step(&mut self, _: Vec<f32>) -> anyhow::Result<Vec<Event>> {
        self.0.frames.fetch_add(1, Ordering::SeqCst);
        self.0.entered.notify_one();
        if let Some(gate) = self.0.frame_gate.lock().unwrap().take() {
            gate.recv().unwrap();
        }
        match self.0.failure {
            1 => anyhow::bail!("frame failure"),
            2 => panic!("frame panic"),
            _ => {}
        }
        Ok(vec![Event::Word {
            text: "isolated".into(),
            tokens: vec![1],
            start_time: 0.0,
        }])
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.0.resets.fetch_add(1, Ordering::SeqCst);
        self.0.reset_entered.notify_one();
        if let Some(gate) = self.0.reset_gate.lock().unwrap().take() {
            gate.recv().unwrap();
        }
        match self.0.failure {
            3 => anyhow::bail!("reset/sync failure"),
            4 => panic!("reset panic"),
            _ => {}
        }
        Ok(())
    }
}
async fn engine(probe: Arc<Probe>) -> Arc<NativeInference> {
    Arc::new(
        NativeInference::start(
            move || {
                probe.loads.fetch_add(1, Ordering::SeqCst);
                probe.warmups.fetch_add(1, Ordering::SeqCst);
                Ok(Box::new(Fake(probe)))
            },
            Duration::from_secs(1),
            CancellationToken::new(),
        )
        .await
        .unwrap(),
    )
}
fn gate(target: &Mutex<Option<std::sync::mpsc::Receiver<()>>>) -> std::sync::mpsc::Sender<()> {
    let (tx, rx) = std::sync::mpsc::channel();
    *target.lock().unwrap() = Some(rx);
    tx
}
async fn wait(notify: &Notify) {
    tokio::time::timeout(Duration::from_secs(1), notify.notified())
        .await
        .unwrap();
}

#[tokio::test]
async fn cancellation_finishes_synchronous_frame_and_reset_before_next_session() {
    let probe = Arc::new(Probe::default());
    let frame_gate = gate(&probe.frame_gate);
    let reset_gate = gate(&probe.reset_gate);
    let engine = engine(probe.clone()).await;
    engine.begin().await.unwrap();
    let task = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.frame(vec![]).await })
    };
    wait(&probe.entered).await;
    task.abort();
    let _ = task.await;
    let release = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.release(true).await })
    };
    tokio::task::yield_now().await;
    assert_eq!(probe.resets.load(Ordering::SeqCst), 0);
    frame_gate.send(()).unwrap();
    wait(&probe.reset_entered).await;
    assert!(!release.is_finished());
    reset_gate.send(()).unwrap();
    release.await.unwrap().unwrap();
    engine.begin().await.unwrap();
    assert_eq!(engine.frame(vec![]).await.unwrap(), ["isolated"]);
    engine.release(false).await.unwrap();
    assert_eq!(probe.loads.load(Ordering::SeqCst), 1);
    assert_eq!(probe.warmups.load(Ordering::SeqCst), 1);
    assert_eq!(probe.frames.load(Ordering::SeqCst), 2);
    assert_eq!(probe.resets.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn dropped_queued_reply_and_stale_generation_cannot_mutate_model() {
    let probe = Arc::new(Probe::default());
    let unblock = gate(&probe.frame_gate);
    let engine = engine(probe.clone()).await;
    engine.begin().await.unwrap();
    let task = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.frame(vec![]).await })
    };
    wait(&probe.entered).await;
    let (reply, response) = oneshot::channel();
    engine
        .commands
        .try_send(Command {
            generation: 1,
            operation: Operation::Frame(vec![]),
            reply,
        })
        .unwrap_or_else(|_| panic!("queue full"));
    drop(response);
    unblock.send(()).unwrap();
    task.await.unwrap().unwrap();
    // Wait for the deliberately queued canceled command to leave the single slot.
    while engine.commands.capacity() == 0 {
        tokio::task::yield_now().await;
    }
    engine.release(true).await.unwrap();
    engine.begin().await.unwrap();
    let (reply, response) = oneshot::channel();
    engine
        .commands
        .try_send(Command {
            generation: 1,
            operation: Operation::Frame(vec![]),
            reply,
        })
        .unwrap_or_else(|_| panic!("queue full"));
    assert_eq!(
        response.await.unwrap().unwrap_err().kind,
        crate::ports::ErrorKind::Cancelled
    );
    engine.release(false).await.unwrap();
    assert_eq!(probe.frames.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancellation_storm_reuses_one_constructor_without_drain() {
    let probe = Arc::new(Probe::default());
    let engine = engine(probe.clone()).await;
    for _ in 0..100 {
        engine.begin().await.unwrap();
        engine.release(true).await.unwrap();
        assert_eq!(engine.commands.capacity(), 1);
    }
    assert_eq!(probe.loads.load(Ordering::SeqCst), 1);
    assert_eq!(probe.warmups.load(Ordering::SeqCst), 1);
    assert_eq!(probe.frames.load(Ordering::SeqCst), 0);
    assert_eq!(probe.resets.load(Ordering::SeqCst), 100);
    assert!(engine.available());
    assert!(!engine.fence.shutdown.is_cancelled());
}

#[tokio::test]
async fn native_errors_and_panics_permanently_fence_admission() {
    for failure in 1..=4 {
        let probe = Arc::new(Probe {
            failure,
            ..Default::default()
        });
        let engine = engine(probe).await;
        engine.begin().await.unwrap();
        if failure <= 2 {
            assert!(engine.frame(vec![]).await.is_err());
        } else {
            assert!(engine.release(false).await.is_err());
        }
        tokio::time::timeout(Duration::from_secs(1), engine.fence.shutdown.cancelled())
            .await
            .unwrap();
        assert!(!engine.available());
        assert!(engine.begin().await.is_err());
        assert!(engine.release(true).await.is_err());
    }
}

#[tokio::test]
async fn stuck_frame_cleanup_is_bounded_and_never_readmits() {
    let probe = Arc::new(Probe::default());
    let unblock = gate(&probe.frame_gate);
    let engine = engine(probe.clone()).await;
    engine.begin().await.unwrap();
    let task = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.frame(vec![]).await })
    };
    wait(&probe.entered).await;
    task.abort();
    let _ = task.await;
    assert!(
        tokio::time::timeout(Duration::from_secs(6), engine.release(true))
            .await
            .unwrap()
            .is_err()
    );
    assert!(!engine.available());
    assert!(engine.fence.shutdown.is_cancelled());
    assert!(engine.begin().await.is_err());
    unblock.send(()).unwrap();
}

#[tokio::test]
async fn startup_timeout_failure_and_command_channel_loss_are_fatal() {
    let shutdown = CancellationToken::new();
    assert!(
        NativeInference::start(
            || anyhow::bail!("construction failed"),
            Duration::from_secs(1),
            shutdown.clone()
        )
        .await
        .is_err()
    );
    assert!(shutdown.is_cancelled());
    let shutdown = CancellationToken::new();
    let (tx, rx) = std::sync::mpsc::channel();
    assert!(
        NativeInference::start(
            move || {
                rx.recv().unwrap();
                Ok(Box::new(Fake(Arc::new(Probe::default()))))
            },
            Duration::from_millis(10),
            shutdown.clone()
        )
        .await
        .is_err()
    );
    assert!(shutdown.is_cancelled());
    tx.send(()).unwrap();
    let engine = engine(Arc::new(Probe::default())).await;
    let shutdown = engine.fence.shutdown.clone();
    drop(engine);
    tokio::time::timeout(Duration::from_secs(1), shutdown.cancelled())
        .await
        .unwrap();
}

#[tokio::test]
async fn http_bound_is_two_with_one_deadline_cancelled_handoff_and_one_native_lease() {
    let _metrics = crate::telemetry::TEST_METRICS_LOCK.lock().await;
    use crate::{application::Application, config::Config, ports::ErrorKind};
    let probe = Arc::new(Probe::default());
    let unblock = gate(&probe.frame_gate);
    let reset = gate(&probe.reset_gate);
    let engine = engine(probe.clone()).await;
    let config: Config =
        toml::from_str(include_str!("../../../../config/kyutai-stt-cpu.toml")).unwrap();
    let app = Application::new(config, engine);
    let first = app.start(
        Box::pin(futures_util::stream::once(async { Ok(vec![0; 3840]) })),
        Duration::from_secs(10),
        true,
        app.admit().unwrap(),
    );
    wait(&probe.entered).await;
    let mut waiting = app.start(
        Box::pin(futures_util::stream::pending()),
        Duration::from_millis(20),
        false,
        app.admit().unwrap(),
    );
    assert_eq!(app.admit().unwrap_err().kind, ErrorKind::ResourceExhausted);
    assert_eq!(
        waiting.recv().await.unwrap().unwrap_err().kind,
        ErrorKind::DeadlineExceeded
    );
    drop(waiting);
    // The expired waiter must not release the active session or execute a frame.
    assert_eq!(probe.resets.load(Ordering::SeqCst), 0);
    assert_eq!(probe.frames.load(Ordering::SeqCst), 1);
    let permit = loop {
        if let Ok(permit) = app.admit() {
            break permit;
        }
        tokio::task::yield_now().await;
    };
    let waiting = app.start(
        Box::pin(futures_util::stream::pending()),
        Duration::from_secs(10),
        false,
        permit,
    );
    drop(waiting);
    drop(first);
    unblock.send(()).unwrap();
    wait(&probe.reset_entered).await;
    assert_eq!(probe.frames.load(Ordering::SeqCst), 1);
    reset.send(()).unwrap();
    app.tasks.close();
    tokio::time::timeout(Duration::from_secs(1), app.tasks.wait())
        .await
        .unwrap();
    assert_eq!(probe.resets.load(Ordering::SeqCst), 1);
    assert_eq!(probe.loads.load(Ordering::SeqCst), 1);
    assert!(app.admit().is_ok());
}

#[tokio::test]
async fn failed_native_cleanup_never_publishes_success_or_readmits() {
    let _metrics = crate::telemetry::TEST_METRICS_LOCK.lock().await;
    let probe = Arc::new(Probe {
        failure: 3,
        ..Default::default()
    });
    let engine = engine(probe.clone()).await;
    let config = toml::from_str(include_str!("../../../../config/kyutai-stt-cpu.toml")).unwrap();
    let app = crate::application::Application::new(config, engine);
    let mut output = app.start(
        Box::pin(futures_util::stream::once(async { Ok(vec![0; 3840]) })),
        Duration::from_secs(2),
        false,
        app.admit().unwrap(),
    );
    assert!(output.recv().await.unwrap().is_err());
    app.tasks.close();
    app.tasks.wait().await;
    assert!(app.admit().is_err());
    assert!(app.shutdown.is_cancelled());
    assert_eq!(probe.resets.load(Ordering::SeqCst), 1);
    assert_eq!(probe.loads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancellation_waiting_to_enqueue_never_executes_and_lost_cleanup_ack_is_fatal() {
    let probe = Arc::new(Probe::default());
    let unblock = gate(&probe.frame_gate);
    let reset = gate(&probe.reset_gate);
    let engine = engine(probe.clone()).await;
    engine.begin().await.unwrap();
    let task = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.frame(vec![]).await })
    };
    wait(&probe.entered).await;
    let (reply, response) = oneshot::channel();
    engine
        .commands
        .try_send(Command {
            generation: 1,
            operation: Operation::Frame(vec![]),
            reply,
        })
        .unwrap_or_else(|_| panic!("queue full"));
    drop(response);
    {
        let waiting = engine.frame(vec![]);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        // Dropping this future while the one-slot queue is full cancels enqueue.
    }
    unblock.send(()).unwrap();
    task.await.unwrap().unwrap();
    while engine.commands.capacity() == 0 {
        tokio::task::yield_now().await;
    }
    let release = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.release(true).await })
    };
    wait(&probe.reset_entered).await;
    release.abort();
    let _ = release.await;
    reset.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), engine.fence.shutdown.cancelled())
        .await
        .unwrap();
    assert_eq!(probe.frames.load(Ordering::SeqCst), 1);
    assert_eq!(probe.resets.load(Ordering::SeqCst), 1);
    assert!(!engine.available());
    assert!(engine.begin().await.is_err());
}

#[tokio::test]
async fn pending_handoff_cannot_start_next_frame_until_previous_reset_ack() {
    use futures_util::StreamExt;
    let _metrics = crate::telemetry::TEST_METRICS_LOCK.lock().await;
    let probe = Arc::new(Probe::default());
    let unblock = gate(&probe.frame_gate);
    let reset = gate(&probe.reset_gate);
    let engine = engine(probe.clone()).await;
    let config = toml::from_str(include_str!("../../../../config/kyutai-stt-cpu.toml")).unwrap();
    let app = crate::application::Application::new(config, engine);
    let audio = || {
        Box::pin(
            futures_util::stream::once(async { Ok(vec![0; 3840]) })
                .chain(futures_util::stream::pending()),
        )
    };
    let first = app.start(audio(), Duration::from_secs(2), true, app.admit().unwrap());
    wait(&probe.entered).await;
    drop(first);
    let mut second = app.start(audio(), Duration::from_secs(2), true, app.admit().unwrap());
    unblock.send(()).unwrap();
    wait(&probe.reset_entered).await;
    assert_eq!(probe.frames.load(Ordering::SeqCst), 1);
    assert!(second.try_recv().is_err());
    reset.send(()).unwrap();
    wait(&probe.entered).await;
    let interim = second.recv().await.unwrap().unwrap();
    assert_eq!(interim, ("isolated".into(), false));
    drop(second);
    app.tasks.close();
    tokio::time::timeout(Duration::from_secs(1), app.tasks.wait())
        .await
        .unwrap();
    assert_eq!(probe.frames.load(Ordering::SeqCst), 2);
    assert_eq!(probe.resets.load(Ordering::SeqCst), 2);
    assert_eq!(probe.loads.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn exported_handoff_telemetry_counts_only_the_actual_inference_session() {
    use opentelemetry::trace::TracerProvider;
    use opentelemetry_sdk::{
        metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
            data::{AggregatedMetrics, MetricData},
        },
        trace::{InMemorySpanExporter, SdkTracerProvider},
    };
    use tracing_subscriber::prelude::*;

    fn active(exporter: &InMemoryMetricExporter, name: &str) -> i64 {
        let metrics = exporter.get_finished_metrics().unwrap();
        metrics
            .last()
            .unwrap()
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find_map(|metric| match metric.data() {
                AggregatedMetrics::I64(MetricData::Sum(sum)) if metric.name() == name => {
                    Some(sum.data_points().map(|point| point.value()).sum())
                }
                _ => None,
            })
            .unwrap_or(0)
    }
    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    let _metrics = crate::telemetry::TEST_METRICS_LOCK.lock().await;
    let metrics = InMemoryMetricExporter::default();
    let meter = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(metrics.clone()).build())
        .build();
    opentelemetry::global::set_meter_provider(meter.clone());
    let spans = InMemorySpanExporter::default();
    let tracer = SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(tracer.tracer("handoff-test")));
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let probe = Arc::new(Probe::default());
    let unblock = gate(&probe.frame_gate);
    let reset = gate(&probe.reset_gate);
    let engine = engine(probe.clone()).await;
    let config = toml::from_str(include_str!("../../../../config/kyutai-stt-cpu.toml")).unwrap();
    let app = crate::application::Application::new(config, engine);
    let first = app.start(
        Box::pin(futures_util::stream::once(async { Ok(vec![0; 3840]) })),
        Duration::from_secs(2),
        true,
        app.admit().unwrap(),
    );
    wait(&probe.entered).await;
    let mut expired = app.start(
        Box::pin(futures_util::stream::pending()),
        Duration::from_millis(30),
        false,
        app.admit().unwrap(),
    );
    settle().await;
    meter.force_flush().unwrap();
    assert_eq!(active(&metrics, "stt.rpc.active"), 2);
    assert_eq!(active(&metrics, "stt.inference.active"), 1);
    assert_eq!(
        expired.recv().await.unwrap().unwrap_err().kind,
        crate::ports::ErrorKind::DeadlineExceeded
    );
    drop(expired);
    settle().await;
    assert!(
        !spans
            .get_finished_spans()
            .unwrap()
            .iter()
            .any(|span| span.name == "inference.session")
    );
    drop(first);
    unblock.send(()).unwrap();
    wait(&probe.reset_entered).await;
    let cancelled = app.start_diarization(
        Box::pin(futures_util::stream::pending()),
        Duration::from_secs(2),
        false,
        app.admit().unwrap(),
    );
    settle().await;
    meter.force_flush().unwrap();
    assert_eq!(active(&metrics, "stt.rpc.active"), 2);
    assert_eq!(active(&metrics, "stt.inference.active"), 0);
    assert_eq!(active(&metrics, "stt.cleanup.active"), 1);
    drop(cancelled);
    settle().await;
    assert_eq!(probe.frames.load(Ordering::SeqCst), 1);
    assert_eq!(probe.resets.load(Ordering::SeqCst), 1);
    reset.send(()).unwrap();
    app.tasks.close();
    tokio::time::timeout(Duration::from_secs(1), app.tasks.wait())
        .await
        .unwrap();
    drop(app);
    meter.force_flush().unwrap();
    for name in [
        "stt.rpc.active",
        "stt.inference.active",
        "stt.cleanup.active",
    ] {
        assert_eq!(active(&metrics, name), 0, "{name}");
    }
    let spans = spans.get_finished_spans().unwrap();
    let sessions: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "inference.session")
        .collect();
    assert_eq!(sessions.len(), 1);
    let rpcs: Vec<_> = spans.iter().filter(|span| span.name == "stt.rpc").collect();
    assert_eq!(rpcs.len(), 3);
    let actual = rpcs
        .iter()
        .find(|span| span.span_context.span_id() == sessions[0].parent_span_id)
        .unwrap();
    assert!(actual.start_time <= sessions[0].start_time);
    assert!(actual.end_time >= sessions[0].end_time);
    for waiter in rpcs
        .iter()
        .filter(|span| span.span_context.span_id() != sessions[0].parent_span_id)
    {
        assert!(
            !sessions
                .iter()
                .any(|session| session.parent_span_id == waiter.span_context.span_id())
        );
        let stage = waiter
            .attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == "failure_stage")
            .unwrap();
        assert_eq!(stage.value.as_str(), "admission");
    }
}
