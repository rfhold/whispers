use std::{env, io, time::Duration};

use opentelemetry::{
    Context, KeyValue, global,
    propagation::{Extractor, Injector, TextMapPropagator as _},
    trace::{TraceContextExt as _, TracerProvider as _},
};
use opentelemetry_otlp::{Protocol, WithExportConfig as _};
use opentelemetry_sdk::{
    Resource,
    metrics::SdkMeterProvider,
    propagation::TraceContextPropagator,
    trace::{Sampler, SdkTracerProvider},
};
use tonic::metadata::MetadataMap;
use tracing::{Level, Metadata, Subscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::{
    EnvFilter, Layer as _,
    filter::{FilterExt as _, filter_fn},
    layer::SubscriberExt as _,
    util::SubscriberInitExt as _,
};
use url::Url;

const SERVICE_NAME: &str = "whispers";
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

pub struct ObservabilityGuard {
    tracer: Option<SdkTracerProvider>,
    meter: Option<SdkMeterProvider>,
}

impl ObservabilityGuard {
    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        if let Some(meter) = self.meter.take()
            && meter.shutdown_with_timeout(SHUTDOWN_TIMEOUT).is_err()
        {
            tracing::warn!("failed to shut down meter provider");
        }
        if let Some(tracer) = self.tracer.take()
            && tracer.shutdown_with_timeout(SHUTDOWN_TIMEOUT).is_err()
        {
            tracing::warn!("failed to shut down tracer provider");
        }
    }
}

impl Drop for ObservabilityGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

struct TelemetryConfig {
    service_name: String,
    environment: String,
    traces: bool,
    metrics: bool,
    identity: Vec<KeyValue>,
}

impl TelemetryConfig {
    fn from_env() -> io::Result<Self> {
        let common = configured("OTEL_EXPORTER_OTLP_ENDPOINT")?;
        let traces = configured("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")?;
        let metrics = configured("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")?;
        for (name, value) in [
            ("OTEL_EXPORTER_OTLP_ENDPOINT", &common),
            ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", &traces),
            ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", &metrics),
        ] {
            if let Some(value) = value {
                validate_endpoint(name, value)?;
            }
        }
        for name in [
            "OTEL_EXPORTER_OTLP_PROTOCOL",
            "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
        ] {
            if let Some(value) = configured(name)?
                && value != "http/protobuf"
            {
                return Err(invalid(name));
            }
        }
        let service_name = identity("OTEL_SERVICE_NAME")?.unwrap_or_else(|| SERVICE_NAME.into());
        let environment =
            identity("WHISPERS_DEPLOYMENT_ENVIRONMENT")?.unwrap_or_else(|| "local".into());
        let mut attributes = Vec::new();
        for (key, name) in [
            ("k8s.namespace.name", "K8S_NAMESPACE"),
            ("k8s.pod.name", "K8S_POD_NAME"),
            ("k8s.pod.uid", "K8S_POD_UID"),
            ("service.instance.id", "K8S_POD_UID"),
        ] {
            if let Some(value) = identity(name)? {
                attributes.push(KeyValue::new(key, value));
            }
        }
        Ok(Self {
            service_name,
            environment,
            traces: common.is_some() || traces.is_some(),
            metrics: common.is_some() || metrics.is_some(),
            identity: attributes,
        })
    }

    fn resource(&self) -> Resource {
        // Do not import arbitrary OTEL_RESOURCE_ATTRIBUTES into speech telemetry.
        Resource::builder_empty()
            .with_attributes([
                KeyValue::new("service.name", self.service_name.clone()),
                KeyValue::new("service.namespace", SERVICE_NAME),
                KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
                KeyValue::new("deployment.environment.name", self.environment.clone()),
            ])
            .with_attributes(self.identity.clone())
            .build()
    }
}

fn invalid(name: &str) -> io::Error {
    io::Error::other(format!("invalid {name}"))
}

fn configured(name: &str) -> io::Result<Option<String>> {
    match env::var(name) {
        Ok(value) if value.trim().is_empty() => Err(invalid(name)),
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(invalid(name)),
    }
}

fn identity(name: &str) -> io::Result<Option<String>> {
    let value = configured(name)?;
    if value.as_ref().is_some_and(|value| {
        value.len() > 128
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    }) {
        return Err(invalid(name));
    }
    Ok(value)
}

fn validate_endpoint(name: &str, value: &str) -> io::Result<()> {
    let url = Url::parse(value).map_err(|_| invalid(name))?;
    if value.trim() != value
        || !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid(name));
    }
    Ok(())
}

pub fn init() -> Result<ObservabilityGuard, Box<dyn std::error::Error + Send + Sync>> {
    let config = TelemetryConfig::from_env()?;
    let resource = config.resource();
    let mut guard = ObservabilityGuard {
        tracer: None,
        meter: None,
    };
    let mut builder = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
        .with_resource(resource.clone());
    if config.traces {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .build()
            .map_err(|_| io::Error::other("failed to initialize OTLP trace exporter"))?;
        builder = builder.with_batch_exporter(exporter);
    }
    let tracer = builder.build();
    guard.tracer = Some(tracer.clone());
    if config.metrics {
        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .build()
            .map_err(|_| io::Error::other("failed to initialize OTLP metric exporter"))?;
        guard.meter = Some(
            SdkMeterProvider::builder()
                .with_resource(resource)
                .with_periodic_exporter(exporter)
                .build(),
        );
    }
    tracing_subscriber::registry()
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(tracer.tracer(SERVICE_NAME))
                .with_filter(filter_fn(trace_allowed)),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_filter(json_filter()),
        )
        .try_init()
        .map_err(|_| io::Error::other("failed to initialize logging"))?;
    global::set_text_map_propagator(TraceContextPropagator::new());
    global::set_tracer_provider(tracer);
    if let Some(meter) = &guard.meter {
        global::set_meter_provider(meter.clone());
    }
    tracing::info!(
        otlp.traces.enabled = config.traces,
        otlp.metrics.enabled = config.metrics,
        "observability initialized"
    );
    Ok(guard)
}

fn allowed_target(target: &str) -> bool {
    target == "whispers_server" || target.starts_with("whispers_server::")
}

fn trace_allowed(metadata: &Metadata<'_>) -> bool {
    allowed_target(metadata.target())
        && metadata.is_span()
        && matches!(*metadata.level(), Level::ERROR | Level::WARN | Level::INFO)
}

fn json_filter<S: Subscriber>() -> impl tracing_subscriber::layer::Filter<S> {
    filter_fn(|metadata| allowed_target(metadata.target())).and(
        EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| EnvFilter::new("whispers_server=info")),
    )
}

fn valid_traceparent(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 55
        && bytes[..3] == *b"00-"
        && bytes[35] == b'-'
        && bytes[52] == b'-'
        && bytes[3..35]
            .iter()
            .chain(&bytes[36..52])
            .chain(&bytes[53..55])
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        && bytes[3..35].iter().any(|b| *b != b'0')
        && bytes[36..52].iter().any(|b| *b != b'0')
}

struct TraceparentExtractor<'a>(&'a str);

impl Extractor for TraceparentExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        (key == "traceparent").then_some(self.0)
    }

    fn keys(&self) -> Vec<&str> {
        vec!["traceparent"]
    }
}

pub fn parent_context(metadata: &MetadataMap) -> Option<Context> {
    let mut values = metadata.get_all("traceparent").iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() || !valid_traceparent(value) {
        return None;
    }
    let context = TraceContextPropagator::new()
        .extract_with_context(&Context::new(), &TraceparentExtractor(value));
    context.span().span_context().is_valid().then_some(context)
}

struct TraceparentInjector<'a>(&'a mut MetadataMap);

impl Injector for TraceparentInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if key == "traceparent"
            && valid_traceparent(&value)
            && let Ok(value) = value.parse()
        {
            self.0.insert("traceparent", value);
        }
    }
}

pub fn inject_context(metadata: &mut MetadataMap) {
    // Never leave stale propagation values on a reused outbound request.
    metadata.remove("traceparent");
    metadata.remove("tracestate");
    metadata.remove("baggage");
    TraceContextPropagator::new().inject_context(
        &tracing::Span::current().context(),
        &mut TraceparentInjector(metadata),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    const PARENT: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";

    #[test]
    fn rejects_invalid_traceparents() {
        for value in [
            "",
            "00-00000000000000000000000000000000-0123456789abcdef-01",
            "00-0123456789abcdef0123456789abcdef-0000000000000000-01",
            "00-0123456789abcdef0123456789abcdeg-0123456789abcdef-01",
            "00-0123456789ABCDEF0123456789abcdef-0123456789abcdef-01",
            "ff-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01-extra",
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-0z",
            "00_0123456789abcdef0123456789abcdef-0123456789abcdef-01",
        ] {
            assert!(!valid_traceparent(value));
            let mut metadata = MetadataMap::new();
            metadata.insert("traceparent", value.parse().unwrap());
            assert!(parent_context(&metadata).is_none());
        }
        assert!(valid_traceparent(PARENT));
        assert!(valid_traceparent(&PARENT.replace("-01", "-00")));
        assert!(parent_context(&MetadataMap::new()).is_none());
        let mut duplicate = MetadataMap::new();
        duplicate.append("traceparent", PARENT.parse().unwrap());
        duplicate.append("traceparent", PARENT.parse().unwrap());
        assert!(parent_context(&duplicate).is_none());
    }

    #[test]
    fn propagation_is_traceparent_only_and_uses_current_span() {
        let mut inbound = MetadataMap::new();
        inbound.insert("traceparent", PARENT.parse().unwrap());
        inbound.insert("tracestate", "private=secret".parse().unwrap());
        inbound.insert("baggage", "transcript=secret".parse().unwrap());
        inbound.insert("authorization", "Bearer secret".parse().unwrap());
        let context = parent_context(&inbound).unwrap();
        assert!(context.span().span_context().is_remote());
        assert!(
            context
                .span()
                .span_context()
                .trace_state()
                .header()
                .is_empty()
        );
        let provider = SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("request");
            span.set_parent(context).unwrap();
            let _entered = span.enter();
            let mut outbound = MetadataMap::new();
            outbound.insert("tracestate", "private=secret".parse().unwrap());
            outbound.insert("baggage", "transcript=secret".parse().unwrap());
            inject_context(&mut outbound);
            assert_eq!(outbound.len(), 1);
            let value = outbound.get("traceparent").unwrap().to_str().unwrap();
            assert_eq!(&value[3..35], &PARENT[3..35]);
            assert_ne!(&value[36..52], &PARENT[36..52]);
        });
        provider.shutdown().unwrap();
    }

    #[test]
    fn endpoint_errors_do_not_include_values() {
        for value in [
            "https://user:secret@collector/",
            "https://collector/?token=secret",
            "https://collector/#secret",
            "file:///secret",
            "secret",
        ] {
            let error = validate_endpoint("OTEL_EXPORTER_OTLP_ENDPOINT", value).unwrap_err();
            assert_eq!(error.to_string(), "invalid OTEL_EXPORTER_OTLP_ENDPOINT");
        }
        for value in ["http://otel.monitoring:4318", "https://collector/v1/traces"] {
            assert!(validate_endpoint("OTEL_EXPORTER_OTLP_ENDPOINT", value).is_ok());
        }
    }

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

    #[test]
    fn json_layer_logs_events_without_dependency_targets() {
        let output = Output::default();
        let writer = output.clone();
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(move || writer.clone())
                .with_filter(filter_fn(|metadata| allowed_target(metadata.target()))),
        );
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(target: "whispers_server::observability", "observability initialized");
            tracing::info!(target: "reqwest", "dependency event");
        });
        let output = String::from_utf8(output.0.lock().unwrap().clone()).unwrap();
        assert!(output.contains("observability initialized"));
        assert!(!output.contains("dependency event"));
        assert_eq!(output.lines().count(), 1);
        assert!(output.starts_with('{'));
        assert!(!allowed_target("whispers_server_evil"));
    }
}
