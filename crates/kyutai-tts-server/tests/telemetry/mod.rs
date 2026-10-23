mod flow;

use super::*;
use opentelemetry::trace::{SpanId, TraceId, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData};
use tracing_subscriber::layer::SubscriberExt;

type Logs = Arc<std::sync::Mutex<Vec<u8>>>;
#[derive(Clone)]
struct LogWriter(Logs);
impl std::io::Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn collector() -> (
    SdkTracerProvider,
    InMemorySpanExporter,
    Logs,
    tracing::subscriber::DefaultGuard,
) {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
        .with_simple_exporter(exporter.clone())
        .build();
    let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = LogWriter(logs.clone());
    let subscriber = tracing_subscriber::registry()
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("tts-test"))
                .with_tracked_inactivity(false),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(move || writer.clone()),
        );
    let guard = tracing::subscriber::set_default(subscriber);
    (provider, exporter, logs, guard)
}

const PARENT: &str = "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01";
const SENTINEL: &str = "PRIVATE_SENTINEL_TEXT_METADATA";
fn request<T>(body: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    request
        .metadata_mut()
        .insert("traceparent", PARENT.parse().unwrap());
    request
        .metadata_mut()
        .insert("private", SENTINEL.parse().unwrap());
    request
}

async fn spans(exporter: &InMemorySpanExporter, count: usize) -> Vec<SpanData> {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let spans = exporter.get_finished_spans().unwrap();
            if spans.iter().filter(|s| s.name == "tts.rpc").count() >= count {
                return spans;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}
fn attr(span: &SpanData, key: &str) -> String {
    span.attributes
        .iter()
        .find(|v| v.key.as_str() == key)
        .unwrap()
        .value
        .to_string()
}
fn graph(spans: &[SpanData], count: usize) {
    let roots: Vec<_> = spans.iter().filter(|s| s.name == "tts.rpc").collect();
    assert_eq!(roots.len(), count);
    for root in roots {
        assert_eq!(
            root.span_context.trace_id(),
            TraceId::from_hex("1234567890abcdef1234567890abcdef").unwrap()
        );
        assert_eq!(
            root.parent_span_id,
            SpanId::from_hex("1234567890abcdef").unwrap()
        );
        for name in ["inference.session", "inference.cleanup"] {
            let child = spans
                .iter()
                .find(|s| s.name == name && s.parent_span_id == root.span_context.span_id())
                .unwrap();
            assert_eq!(child.span_context.trace_id(), root.span_context.trace_id());
            assert!(child.start_time >= root.start_time);
            assert!(child.end_time <= root.end_time);
            let outcome = attr(child, "outcome");
            assert!(matches!(
                outcome.as_str(),
                "success" | "failure" | "cancelled" | "deadline" | "invalid" | "incomplete"
            ));
            assert_eq!(
                child.status,
                if outcome == "success" {
                    opentelemetry::trace::Status::Ok
                } else {
                    opentelemetry::trace::Status::error(outcome)
                }
            );
        }
        let child = |name| {
            spans
                .iter()
                .find(|s| s.name == name && s.parent_span_id == root.span_context.span_id())
                .unwrap()
        };
        assert!(child("inference.session").end_time <= child("inference.cleanup").start_time);
        assert!(root.end_time >= child("inference.cleanup").end_time);
    }
    assert!(!format!("{spans:?}").contains(SENTINEL));
}

#[tokio::test(flavor = "current_thread")]
async fn exported_success_graph_covers_stream_drain_and_worker_reuse() {
    let (_provider, exporter, logs, _guard) = collector();
    let (mut client, app, task) = setup().await;
    let (tx, rx) = mpsc::channel(4);
    tx.send(config()).await.unwrap();
    let mut output = client
        .streaming_synthesize(request(ReceiverStream::new(rx)))
        .await
        .unwrap()
        .into_inner();
    tx.send(text(&format!("{SENTINEL} "))).await.unwrap();
    assert!(output.message().await.unwrap().is_some());
    assert!(
        exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .all(|s| s.name != "tts.rpc")
    );
    drop(tx);
    while output.message().await.unwrap().is_some() {}
    let first = spans(&exporter, 1).await;
    assert_eq!(
        attr(
            first.iter().find(|s| s.name == "tts.rpc").unwrap(),
            "outcome"
        ),
        "success"
    );
    let response = client
        .synthesize_speech(request(unary(SENTINEL)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(&response.audio_content[..4], b"RIFF");
    let finished = spans(&exporter, 2).await;
    graph(&finished, 2);
    for phase in finished
        .iter()
        .filter(|s| matches!(s.name.as_ref(), "inference.session" | "inference.cleanup"))
    {
        assert_eq!(phase.status, opentelemetry::trace::Status::Ok);
    }
    for root in finished.iter().filter(|s| s.name == "tts.rpc") {
        assert_eq!(attr(root, "rpc.grpc.status_code"), "0");
        for event in [
            "first_input",
            "first_output",
            "input_eof",
            "dispatch",
            "completion",
        ] {
            assert_eq!(root.events.iter().filter(|e| e.name == event).count(), 1);
        }
    }
    assert!(app.ready.load(Ordering::Acquire));
    assert!(!app.worker.lock().await.is_exited().unwrap());
    close(app, task).await;
    assert!(
        !String::from_utf8(logs.lock().unwrap().clone())
            .unwrap()
            .contains(SENTINEL)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn exported_backend_failure_reaps_before_server_and_cleanup_close() {
    let (_provider, exporter, logs, _guard) = collector();
    let (mut client, app, task) = setup().await;
    assert_eq!(
        client
            .synthesize_speech(request(unary("FAIL ")))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    let finished = spans(&exporter, 1).await;
    assert!(app.worker.lock().await.is_exited().unwrap());
    graph(&finished, 1);
    let root = finished.iter().find(|s| s.name == "tts.rpc").unwrap();
    assert_eq!(attr(root, "outcome"), "failure");
    assert_eq!(attr(root, "failure_stage"), "inference");
    assert_eq!(
        finished
            .iter()
            .find(|s| s.name == "inference.session")
            .unwrap()
            .status,
        opentelemetry::trace::Status::error("failure")
    );
    assert_eq!(
        finished
            .iter()
            .find(|s| s.name == "inference.cleanup")
            .unwrap()
            .status,
        opentelemetry::trace::Status::Ok
    );
    assert_eq!(
        attr(
            finished
                .iter()
                .find(|s| s.name == "inference.cleanup")
                .unwrap(),
            "cleanup.action"
        ),
        "stop_and_reap"
    );
    assert_eq!(
        client
            .synthesize_speech(request(unary(SENTINEL)))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    let finished = spans(&exporter, 2).await;
    let rejected = finished
        .iter()
        .filter(|s| s.name == "tts.rpc")
        .find(|s| attr(s, "failure_stage") == "admission")
        .unwrap();
    assert!(
        !finished
            .iter()
            .any(|s| s.parent_span_id == rejected.span_context.span_id())
    );
    close(app, task).await;
    assert!(
        !String::from_utf8(logs.lock().unwrap().clone())
            .unwrap()
            .contains(SENTINEL)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_missing_duplicate_are_roots_and_unsampled_parent_is_respected() {
    let (_provider, exporter, logs, _guard) = collector();
    let ambient = tracing::info_span!("ambient");
    let _entered = ambient.enter();
    let (mut client, app, task) = setup().await;
    for parent in [None, Some("invalid"), Some(PARENT)] {
        let mut req = tonic::Request::new(SynthesizeSpeechRequest::default());
        if let Some(parent) = parent {
            req.metadata_mut()
                .insert("traceparent", parent.parse().unwrap());
            if parent == PARENT {
                req.metadata_mut()
                    .append("traceparent", PARENT.parse().unwrap());
            }
        }
        assert_eq!(
            client.synthesize_speech(req).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let finished = spans(&exporter, 3).await;
    for root in finished.iter().filter(|s| s.name == "tts.rpc") {
        assert_eq!(root.parent_span_id, SpanId::INVALID);
        assert_ne!(
            root.span_context.trace_id(),
            TraceId::from_hex("1234567890abcdef1234567890abcdef").unwrap()
        );
        assert_eq!(attr(root, "failure_stage"), "config");
    }
    let mut req = request(unary(SENTINEL));
    req.metadata_mut().insert(
        "traceparent",
        "00-1234567890abcdef1234567890abcdef-1234567890abcdef-00"
            .parse()
            .unwrap(),
    );
    client.synthesize_speech(req).await.unwrap();
    close(app, task).await;
    assert!(
        !String::from_utf8(logs.lock().unwrap().clone())
            .unwrap()
            .contains(SENTINEL)
    );
    assert_eq!(
        exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .filter(|s| s.name == "tts.rpc")
            .count(),
        3
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_and_deadline_spans_wait_for_reap() {
    for deadline in [false, true] {
        let (_provider, exporter, logs, _guard) = collector();
        let (mut client, app, task) = setup().await;
        let (tx, rx) = mpsc::channel(2);
        tx.send(config()).await.unwrap();
        let mut req = request(ReceiverStream::new(rx));
        if deadline {
            req.set_timeout(Duration::from_millis(150));
        }
        let mut output = client.streaming_synthesize(req).await.unwrap().into_inner();
        tx.send(text("HANG ")).await.unwrap();
        // A held worker lock proves the driver has ownership before cancellation.
        tokio::time::timeout(Duration::from_secs(1), async {
            while app.worker.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if deadline {
            assert!(output.message().await.is_err());
        }
        drop(output);
        drop(tx);
        let finished = spans(&exporter, 1).await;
        assert!(app.worker.lock().await.is_exited().unwrap());
        graph(&finished, 1);
        let session = finished
            .iter()
            .find(|s| s.name == "inference.session")
            .unwrap();
        let session_outcome = attr(session, "outcome");
        assert!(matches!(session_outcome.as_str(), "cancelled" | "deadline"));
        assert_eq!(
            session.status,
            opentelemetry::trace::Status::error(session_outcome)
        );
        let root = finished.iter().find(|s| s.name == "tts.rpc").unwrap();
        assert!(matches!(
            attr(root, "outcome").as_str(),
            "cancelled" | "deadline"
        ));
        close(app, task).await;
        assert!(
            !String::from_utf8(logs.lock().unwrap().clone())
                .unwrap()
                .contains(SENTINEL)
        );
    }
}
