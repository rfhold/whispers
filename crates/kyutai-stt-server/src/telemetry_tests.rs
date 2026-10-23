use super::*;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};

fn active(exporter: &InMemoryMetricExporter, name: &str) -> i64 {
    let metrics = exporter.get_finished_metrics().unwrap();
    metrics
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|s| s.metrics())
        .find_map(|m| match m.data() {
            AggregatedMetrics::I64(MetricData::Sum(sum)) if m.name() == name => {
                Some(sum.data_points().map(|p| p.value()).sum())
            }
            _ => None,
        })
        .unwrap()
}

#[test]
fn activity_metrics_retain_rpc_until_cleanup_and_balance_on_drop() {
    let _metrics = TEST_METRICS_LOCK.blocking_lock();
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter.clone()).build())
        .build();
    opentelemetry::global::set_meter_provider(provider.clone());
    let rpc = Rpc::new(&Default::default(), false);
    let session = rpc.session();
    let mut cleanup = rpc.cleanup();
    drop(session);
    drop(rpc);
    provider.force_flush().unwrap();
    assert_eq!(active(&exporter, "stt.rpc.active"), 1);
    assert_eq!(active(&exporter, "stt.inference.active"), 0);
    assert_eq!(active(&exporter, "stt.cleanup.active"), 1);
    cleanup.completed();
    drop(cleanup);
    provider.force_flush().unwrap();
    for name in [
        "stt.rpc.active",
        "stt.inference.active",
        "stt.cleanup.active",
    ] {
        assert_eq!(active(&exporter, name), 0, "{name}");
    }
    let rpc = Rpc::new(&Default::default(), true);
    rpc.status(0, "none");
    drop(rpc);
    provider.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let metrics = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|s| s.metrics())
        .collect::<Vec<_>>();
    for name in ["stt.rpc.completed", "stt.rpc.duration"] {
        let metric = metrics.iter().find(|m| m.name() == name).unwrap();
        let attributes: Vec<Vec<KeyValue>> = match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                assert_eq!(sum.data_points().map(|p| p.value()).sum::<u64>(), 2);
                sum.data_points()
                    .map(|p| p.attributes().cloned().collect())
                    .collect()
            }
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|p| p.attributes().cloned().collect())
                .collect(),
            other => panic!("unexpected metric: {other:?}"),
        };
        assert_eq!(attributes.len(), 2);
        for expected in [
            vec![
                KeyValue::new("method", "Recognize"),
                KeyValue::new("outcome", "incomplete"),
            ],
            vec![
                KeyValue::new("method", "StreamingRecognize"),
                KeyValue::new("outcome", "success"),
                KeyValue::new("grpc_status", 0_i64),
            ],
        ] {
            assert!(
                attributes
                    .iter()
                    .any(|actual| actual.len() == expected.len()
                        && expected.iter().all(|a| actual.contains(a))),
                "{name}: {attributes:?}"
            );
        }
    }
    let metric = metrics
        .iter()
        .find(|m| m.name() == "stt.cleanup.duration")
        .unwrap();
    let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
        panic!("unexpected cleanup metric");
    };
    assert!(
        histogram
            .data_points()
            .all(|p| p.attributes().eq([&KeyValue::new("outcome", "success")]))
    );
    let rpc = Rpc::new(&Default::default(), true);
    rpc.failure(
        &crate::ports::Error::internal("PRIVATE_CLEANUP_ERROR"),
        "cleanup",
    );
    rpc.cancelled();
    {
        let state = rpc.0.state.lock().unwrap();
        assert_eq!(
            (state.outcome, state.stage, state.code),
            ("failure", "cleanup", None)
        );
    }
    rpc.status(4, "downstream");
    {
        let state = rpc.0.state.lock().unwrap();
        assert_eq!(
            (state.outcome, state.stage, state.code),
            ("failure", "cleanup", Some(4))
        );
    }
    drop(rpc);
    provider.shutdown().unwrap();
}
