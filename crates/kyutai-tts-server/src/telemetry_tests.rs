use super::*;
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::{
    metrics::{
        InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    },
    trace::{InMemorySpanExporter, SdkTracerProvider},
};
use tracing_subscriber::layer::SubscriberExt;

#[derive(Clone)]
struct Writer(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn assert_rpc_labels(attrs: &[KeyValue]) {
    if attrs.contains(&KeyValue::new("method", "SynthesizeSpeech")) {
        assert_eq!(attrs.len(), 3);
        assert!(attrs.contains(&KeyValue::new("outcome", "failure")));
        assert!(attrs.contains(&KeyValue::new("grpc_status", Code::Unavailable as i64)));
    } else {
        assert_eq!(attrs.len(), 2);
        assert!(attrs.contains(&KeyValue::new("method", "StreamingSynthesize")));
        assert!(attrs.contains(&KeyValue::new("outcome", "cancelled")));
        assert!(!attrs.iter().any(|attr| attr.key.as_str() == "grpc_status"));
    }
}

#[test]
fn metrics_balance_and_arbitrary_status_text_is_never_exported() {
    let metrics = InMemoryMetricExporter::default();
    let meter = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(metrics.clone()).build())
        .build();
    global::set_meter_provider(meter.clone());
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let logs = Arc::new(Mutex::new(Vec::new()));
    let writer = Writer(logs.clone());
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")))
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(move || writer.clone()),
        );
    let _guard = tracing::subscriber::set_default(subscriber);
    let sentinel = "SECRET_RAW_ERROR_TEXT_AUDIO_METADATA";
    let rpc = Rpc::new(&MetadataMap::new(), "SynthesizeSpeech");
    let mut session = rpc.child(false, "");
    rpc.input(3);
    rpc.eof();
    rpc.output(6);
    drop(rpc.exchange());
    session.finish(Code::Unavailable);
    drop(session);
    let mut cleanup = rpc.child(true, "reuse_noop");
    cleanup.finish(Code::Ok);
    drop(cleanup);
    rpc.status(&Status::unavailable(sentinel), "inference");
    drop(rpc);
    let rpc = Rpc::new(&MetadataMap::new(), "StreamingSynthesize");
    drop(rpc.child(false, ""));
    drop(rpc.child(true, "stop_and_reap"));
    rpc.interrupted("cancelled", "downstream");
    drop(rpc);
    meter.force_flush().unwrap();
    let finished = metrics.get_finished_metrics().unwrap();
    let data: Vec<_> = finished
        .iter()
        .flat_map(|r| r.scope_metrics())
        .flat_map(|s| s.metrics())
        .collect();
    for name in ["tts.rpc.active", "tts.session.active", "tts.cleanup.active"] {
        let metric = data.iter().find(|m| m.name() == name).unwrap();
        let AggregatedMetrics::I64(MetricData::Sum(sum)) = metric.data() else {
            panic!("wrong active metric type")
        };
        assert_eq!(sum.data_points().map(|point| point.value()).sum::<i64>(), 0);
    }
    for (name, value) in [
        ("tts.input.bytes", 3),
        ("tts.output.bytes", 6),
        ("tts.input.frames", 1),
        ("tts.output.frames", 1),
        ("tts.worker.exchanges", 1),
    ] {
        let metric = data.iter().find(|m| m.name() == name).unwrap();
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
            panic!("wrong counter metric type")
        };
        assert_eq!(
            sum.data_points().map(|point| point.value()).sum::<u64>(),
            value
        );
    }
    let metric = data
        .iter()
        .find(|m| m.name() == "tts.rpc.completed")
        .unwrap();
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("wrong completion metric type")
    };
    assert_eq!(sum.data_points().count(), 2);
    for point in sum.data_points() {
        assert_rpc_labels(&point.attributes().cloned().collect::<Vec<_>>());
        assert_eq!(point.value(), 1);
    }
    let metric = data
        .iter()
        .find(|m| m.name() == "tts.rpc.duration")
        .unwrap();
    let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
        panic!("wrong duration metric type")
    };
    assert_eq!(histogram.data_points().count(), 2);
    for point in histogram.data_points() {
        assert_rpc_labels(&point.attributes().cloned().collect::<Vec<_>>());
        assert_eq!(point.count(), 1);
    }
    for (name, finished_outcome) in [
        ("tts.session.duration", "failure"),
        ("tts.cleanup.duration", "success"),
    ] {
        let metric = data.iter().find(|m| m.name() == name).unwrap();
        let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
            panic!("wrong lifecycle duration type")
        };
        let mut outcomes = Vec::new();
        for point in histogram.data_points() {
            let attrs: Vec<_> = point.attributes().cloned().collect();
            assert_eq!(attrs.len(), 1);
            assert_eq!(attrs[0].key.as_str(), "outcome");
            outcomes.push(attrs[0].value.to_string());
            assert_eq!(point.count(), 1);
        }
        outcomes.sort();
        let mut expected = vec![finished_outcome.to_string(), "incomplete".to_string()];
        expected.sort();
        assert_eq!(outcomes, expected);
    }
    let spans = exporter.get_finished_spans().unwrap();
    let root = spans
        .iter()
        .find(|span| {
            span.name == "tts.rpc"
                && span
                    .attributes
                    .iter()
                    .any(|attr| attr == &KeyValue::new("rpc.method", "SynthesizeSpeech"))
        })
        .unwrap();
    let child = |name| {
        spans
            .iter()
            .find(|span| span.name == name && span.parent_span_id == root.span_context.span_id())
            .unwrap()
    };
    assert!(child("inference.session").end_time <= child("inference.cleanup").start_time);
    assert!(root.end_time >= child("inference.cleanup").end_time);
    assert!(!format!("{spans:?}").contains(sentinel));
    assert!(!format!("{finished:?}").contains(sentinel));
    assert!(
        !String::from_utf8(logs.lock().unwrap().clone())
            .unwrap()
            .contains(sentinel)
    );
    meter.shutdown().unwrap();
}
