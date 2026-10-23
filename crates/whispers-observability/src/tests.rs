use super::*;
use opentelemetry::{Key, metrics::MeterProvider as _};
use opentelemetry_sdk::{
    logs::InMemoryLogExporter,
    metrics::InMemoryMetricExporter,
    trace::{InMemorySpanExporter, SpanData, SpanExporter},
};
use std::sync::{Arc, Mutex};

const TARGETS: &[&str] = &["safe_service"];
const PARENT: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";

#[derive(Clone, Default)]
struct Output(Arc<Mutex<Vec<u8>>>);
impl io::Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Output {
    fn json(&self) -> Vec<serde_json::Value> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

fn fixture(entries: &[(&str, &str)]) -> TelemetryConfig {
    TelemetryConfig::from_lookup("default-service", |key| {
        Ok(entries
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| (*value).into()))
    })
    .unwrap()
}

#[test]
fn rejects_invalid_absent_and_duplicate_traceparents() {
    for value in [
        "",
        "00-00000000000000000000000000000000-0123456789abcdef-01",
        "00-0123456789abcdef0123456789abcdef-0000000000000000-01",
        "00-0123456789abcdef0123456789abcdeg-0123456789abcdef-01",
        "00-0123456789ABCDEF0123456789abcdef-0123456789abcdef-01",
        "ff-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
        "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01-extra",
        "00-0123456789abcdef0123456789abcdef-0123456789abcdef-0z",
    ] {
        assert!(!valid_traceparent(value));
        let mut metadata = MetadataMap::new();
        metadata.insert("traceparent", value.parse().unwrap());
        assert!(parent_context(&metadata).is_none());
    }
    assert!(parent_context(&MetadataMap::new()).is_none());
    let mut duplicate = MetadataMap::new();
    duplicate.append("traceparent", PARENT.parse().unwrap());
    duplicate.append("traceparent", PARENT.parse().unwrap());
    assert!(parent_context(&duplicate).is_none());
}

#[test]
fn sampled_and_unsampled_propagation_export_and_correlated_logs() {
    for sampled in [true, false] {
        let spans = InMemorySpanExporter::default();
        let logs = InMemoryLogExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
            .with_simple_exporter(spans.clone())
            .build();
        let logger = SdkLoggerProvider::builder()
            .with_simple_exporter(logs.clone())
            .build();
        let output = Output::default();
        let writer = output.clone();
        let correlation = Correlation::default();
        let subscriber = tracing_subscriber::registry()
            .with(
                tracing_opentelemetry::layer()
                    .with_tracer(provider.tracer("test"))
                    .with_filter(filter_fn(|meta| trace_allowed(meta, TARGETS))),
            )
            .with(correlation.clone().with_filter(filter_fn(|_| false)))
            .with(
                CorrelatedBridge(
                    OpenTelemetryTracingBridge::new(&logger),
                    correlation.clone(),
                )
                .with_filter(filter_fn(|meta| bridge_allowed(meta, TARGETS))),
            )
            .with(
                tracing_subscriber::fmt::layer()
                    .fmt_fields(tracing_subscriber::fmt::format::JsonFields::new())
                    .event_format(CorrelatedJson(correlation))
                    .with_writer(move || writer.clone())
                    .with_filter(filter_fn(|meta| allowed_target(meta.target(), TARGETS))),
            );
        let mut inbound = MetadataMap::new();
        let parent = if sampled {
            PARENT.to_string()
        } else {
            PARENT[..53].to_string() + "00"
        };
        inbound.insert("traceparent", parent.parse().unwrap());
        inbound.insert("tracestate", "private=secret".parse().unwrap());
        inbound.insert("baggage", "transcript=secret".parse().unwrap());
        let parent_context = parent_context(&inbound).unwrap();
        assert!(parent_context.span().span_context().is_remote());
        assert!(
            parent_context
                .span()
                .span_context()
                .trace_state()
                .header()
                .is_empty()
        );
        let mut ids = None;
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(target: "safe_service::request", "request", rpc.method = "Recognize");
            span.set_parent(parent_context).unwrap();
            let context = span.context();
            ids = Some(context.span().span_context().clone());
            {
                let _entered = span.enter();
                let mut outbound = MetadataMap::new();
                outbound.insert("traceparent", PARENT.parse().unwrap());
                outbound.insert("tracestate", "private=secret".parse().unwrap());
                outbound.insert("baggage", "transcript=secret".parse().unwrap());
                inject_context(&mut outbound);
                assert_eq!(outbound.len(), 1);
                let wire = outbound.get("traceparent").unwrap().to_str().unwrap();
                assert_eq!(&wire[3..35], &PARENT[3..35]);
                assert_eq!(
                    &wire[36..52],
                    context.span().span_context().span_id().to_string()
                );
                assert_eq!(&wire[53..55], if sampled { "01" } else { "00" });
                tracing::info!(target: "safe_service::telemetry", status = "ok", "request completed");
                tracing::info!(target: "safe_service::worker", "SECRET existing service log");
                tracing::info!(target: "reqwest", "SECRET dependency event");
            }
            // Explicit parents must work after exiting an async request's scope.
            tracing::info!(target: "safe_service::telemetry", parent: &span, status = "ok", "request completed after scope");
            tracing::info!(target: "safe_service::telemetry", parent: None, "unparented");
        });
        provider.force_flush().unwrap();
        logger.force_flush().unwrap();
        let sc = ids.unwrap();
        let exported = spans.get_finished_spans().unwrap();
        assert_eq!(exported.len(), usize::from(sampled));
        if sampled {
            assert_eq!(exported[0].span_context, sc);
            assert_eq!(exported[0].parent_span_id.to_string(), &PARENT[36..52]);
            assert!(
                exported[0].events.is_empty(),
                "arbitrary tracing events must not become span events"
            );
        }
        let logs = logs.get_emitted_logs().unwrap();
        assert_eq!(logs.len(), 3);
        for log in &logs[..2] {
            let context = log.record.trace_context().unwrap();
            assert_eq!(context.trace_id, sc.trace_id());
            assert_eq!(context.span_id, sc.span_id());
            assert_eq!(context.trace_flags.unwrap().is_sampled(), sampled);
            assert!(!format!("{log:?}").contains("SECRET"));
        }
        assert!(logs[2].record.trace_context().is_none());
        let json = output.json();
        assert_eq!(json.len(), 4);
        for index in [0, 2] {
            assert_eq!(json[index]["trace_id"], sc.trace_id().to_string());
            assert_eq!(json[index]["span_id"], sc.span_id().to_string());
        }
        assert!(json[3].get("trace_id").is_none());
        provider.shutdown().unwrap();
        logger.shutdown().unwrap();
    }
}

#[test]
fn no_exporter_still_generates_trace_identity_and_clears_stale_metadata() {
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    tracing::subscriber::with_default(subscriber, || {
        let span = tracing::info_span!("root");
        assert!(span.context().span().span_context().is_valid());
        assert!(span.context().span().span_context().is_sampled());
        let mut metadata = MetadataMap::new();
        metadata.insert("traceparent", PARENT.parse().unwrap());
        metadata.append("traceparent", PARENT.parse().unwrap());
        metadata.insert("tracestate", "private=secret".parse().unwrap());
        metadata.insert("baggage", "private=secret".parse().unwrap());
        inject_context(&mut metadata);
        assert!(metadata.is_empty());
    });
    provider.shutdown().unwrap();
}

#[test]
fn json_only_correlates_nested_explicit_parents_and_log_filters_do_not_disable_spans() {
    for directive in ["info", "off", "safe_service::telemetry=info"] {
        let logging = directive != "off";
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
            .build();
        let output = Output::default();
        let writer = output.clone();
        let correlation = Correlation::default();
        let subscriber = tracing_subscriber::registry()
            .with(
                tracing_opentelemetry::layer()
                    .with_tracer(provider.tracer("test"))
                    .with_filter(filter_fn(|meta| trace_allowed(meta, TARGETS))),
            )
            .with(correlation.clone().with_filter(filter_fn(|_| false)))
            .with(
                tracing_subscriber::fmt::layer()
                    .fmt_fields(tracing_subscriber::fmt::format::JsonFields::new())
                    .event_format(CorrelatedJson(correlation))
                    .with_writer(move || writer.clone())
                    .with_filter(json_filter_with_env(TARGETS, EnvFilter::new(directive))),
            );
        let mut child_context = None;
        tracing::subscriber::with_default(subscriber, || {
            let root = tracing::info_span!(target: "safe_service", "root");
            let child = tracing::info_span!(target: "safe_service", parent: &root, "child");
            child_context = Some(child.context());
            {
                let _entered = child.enter();
                tracing::info!(target: "safe_service::telemetry", "inside child");
            }
            tracing::info!(target: "safe_service::telemetry", parent: &child, "after child scope");
        });
        let context = child_context.unwrap();
        assert!(context.span().span_context().is_valid());
        assert_eq!(exporter.get_finished_spans().unwrap().len(), 2);
        let json = output.json();
        assert_eq!(json.len(), if logging { 2 } else { 0 });
        for event in json {
            assert_eq!(
                event["trace_id"],
                context.span().span_context().trace_id().to_string()
            );
            assert_eq!(
                event["span_id"],
                context.span().span_context().span_id().to_string()
            );
            assert!(event["timestamp"].as_str().is_some());
        }
        provider.shutdown().unwrap();
    }
}

#[derive(Debug, Clone, Default)]
struct ResourceExporter {
    spans: InMemorySpanExporter,
    resource: Arc<Mutex<Option<Resource>>>,
}
impl SpanExporter for ResourceExporter {
    async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
        self.spans.export(batch).await
    }
    fn set_resource(&mut self, resource: &Resource) {
        *self.resource.lock().unwrap() = Some(resource.clone());
    }
}

fn assert_resource(resource: &Resource) {
    for (key, value) in [
        ("service.namespace", "whispers"),
        ("service.name", "custom-service"),
        ("service.version", "test-version"),
        ("deployment.environment.name", "staging"),
        ("k8s.namespace.name", "speech"),
        ("k8s.pod.name", "pod-1"),
        ("k8s.pod.uid", "uid-1"),
        ("service.instance.id", "uid-1"),
    ] {
        assert_eq!(resource.get(&Key::new(key)).unwrap().as_str(), value);
    }
    assert_eq!(resource.len(), 8);
}

#[test]
fn all_signals_share_allowlisted_resource_without_environment_detectors() {
    let config = fixture(&[
        ("OTEL_SERVICE_NAME", "custom-service"),
        ("WHISPERS_DEPLOYMENT_ENVIRONMENT", "staging"),
        ("K8S_NAMESPACE", "speech"),
        ("K8S_POD_NAME", "pod-1"),
        ("K8S_POD_UID", "uid-1"),
        (
            "OTEL_RESOURCE_ATTRIBUTES",
            "secret=transcript,service.namespace=evil",
        ),
    ]);
    let resource = config.resource("test-version");
    let spans = ResourceExporter::default();
    let logs = InMemoryLogExporter::default();
    let metrics = InMemoryMetricExporter::default();
    let trace_provider = SdkTracerProvider::builder()
        .with_resource(resource.clone())
        .with_simple_exporter(spans.clone())
        .build();
    let log_provider = SdkLoggerProvider::builder()
        .with_resource(resource.clone())
        .with_simple_exporter(logs.clone())
        .build();
    let meter_provider = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_periodic_exporter(metrics.clone())
        .build();
    let correlation = Correlation::default();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(trace_provider.tracer("test")))
        .with(correlation.clone().with_filter(filter_fn(|_| false)))
        .with(CorrelatedBridge(
            OpenTelemetryTracingBridge::new(&log_provider),
            correlation,
        ));
    tracing::subscriber::with_default(subscriber, || {
        let _span = tracing::info_span!("test").entered();
        tracing::info!("safe test event");
    });
    meter_provider
        .meter("test")
        .u64_counter("requests")
        .build()
        .add(1, &[]);
    meter_provider.force_flush().unwrap();
    log_provider.force_flush().unwrap();
    assert_resource(spans.resource.lock().unwrap().as_ref().unwrap());
    assert_resource(&logs.get_emitted_logs().unwrap()[0].resource);
    assert_resource(metrics.get_finished_metrics().unwrap()[0].resource());
    trace_provider.shutdown().unwrap();
    log_provider.shutdown().unwrap();
    meter_provider.shutdown().unwrap();
    let defaults = fixture(&[]);
    assert_eq!(defaults.service_name, "default-service");
    assert_eq!(defaults.environment, "local");
    assert!(defaults.endpoints.iter().all(Option::is_none));
}

#[test]
fn endpoints_protocol_identity_and_redaction() {
    for value in [
        "https://user:secret@collector/",
        "https://collector/?token=secret",
        "https://collector/#secret",
        "file:///secret",
        "secret",
        " https://collector",
    ] {
        let error = validate_endpoint("OTEL_EXPORTER_OTLP_ENDPOINT", value).unwrap_err();
        assert_eq!(error.to_string(), "invalid OTEL_EXPORTER_OTLP_ENDPOINT");
    }
    for name in [
        "OTEL_SERVICE_NAME",
        "WHISPERS_DEPLOYMENT_ENVIRONMENT",
        "K8S_POD_NAME",
    ] {
        let error = TelemetryConfig::from_lookup("test", |key| {
            Ok((key == name).then(|| "secret / invalid".into()))
        })
        .err()
        .unwrap();
        assert_eq!(error.to_string(), format!("invalid {name}"));
    }
    for name in [
        "OTEL_EXPORTER_OTLP_PROTOCOL",
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
        "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
        "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL",
    ] {
        assert_eq!(
            TelemetryConfig::from_lookup("test", |key| Ok((key == name).then(|| "grpc".into())))
                .err()
                .unwrap()
                .to_string(),
            format!("invalid {name}")
        );
    }
    let config = fixture(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector/base/"),
        ("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://logs/v1/logs"),
    ]);
    assert_eq!(
        config.endpoints,
        [
            Some("https://collector/base/v1/traces".into()),
            Some("https://collector/base/v1/metrics".into()),
            Some("http://logs/v1/logs".into())
        ]
    );
    assert!(!allowed_target("safe_service_evil", TARGETS));
}
