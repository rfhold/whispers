use std::{
    env, io,
    sync::{Arc, OnceLock},
    time::Duration,
};

use opentelemetry::{
    Context, KeyValue, global,
    propagation::{Extractor, Injector, TextMapPropagator as _},
    trace::{TraceContextExt as _, TracerProvider as _},
};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{Protocol, WithExportConfig as _};
use opentelemetry_sdk::{
    Resource,
    logs::SdkLoggerProvider,
    metrics::SdkMeterProvider,
    propagation::TraceContextPropagator,
    trace::{Sampler, SdkTracerProvider},
};
use tonic::metadata::MetadataMap;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::{
    EnvFilter, Layer,
    filter::{FilterExt as _, filter_fn},
    fmt::{FmtContext, FormatEvent, FormatFields, format::Writer},
    layer::{Context as LayerContext, SubscriberExt as _},
    registry::LookupSpan,
    util::SubscriberInitExt as _,
};
use url::Url;

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

pub struct ObservabilityGuard {
    tracer: Option<SdkTracerProvider>,
    meter: Option<SdkMeterProvider>,
    logger: Option<SdkLoggerProvider>,
}

impl ObservabilityGuard {
    /// Flushes synchronously. Async services should call this via `spawn_blocking`.
    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        if let Some(meter) = self.meter.take() {
            let _ = meter.shutdown_with_timeout(SHUTDOWN_TIMEOUT);
        }
        if let Some(logger) = self.logger.take() {
            let _ = logger.shutdown_with_timeout(SHUTDOWN_TIMEOUT);
        }
        if let Some(tracer) = self.tracer.take() {
            let _ = tracer.shutdown_with_timeout(SHUTDOWN_TIMEOUT);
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
    endpoints: [Option<String>; 3],
    identity: Vec<KeyValue>,
}

impl TelemetryConfig {
    fn from_lookup(
        service: &str,
        get: impl Fn(&str) -> io::Result<Option<String>>,
    ) -> io::Result<Self> {
        let common = get("OTEL_EXPORTER_OTLP_ENDPOINT")?;
        if let Some(value) = &common {
            validate_endpoint("OTEL_EXPORTER_OTLP_ENDPOINT", value)?;
        }
        let mut endpoints = [None, None, None];
        for (index, signal) in ["TRACES", "METRICS", "LOGS"].iter().enumerate() {
            let name = format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT");
            let endpoint = get(&name)?;
            if let Some(value) = &endpoint {
                validate_endpoint(&name, value)?;
            }
            endpoints[index] = endpoint.or_else(|| {
                common.as_ref().map(|base| {
                    format!(
                        "{}/v1/{}",
                        base.trim_end_matches('/'),
                        signal.to_lowercase()
                    )
                })
            });
        }
        for name in [
            "OTEL_EXPORTER_OTLP_PROTOCOL",
            "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
            "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL",
        ] {
            if let Some(value) = get(name)?
                && value != "http/protobuf"
            {
                return Err(invalid(name));
            }
        }
        let identity_value = |name: &str| -> io::Result<Option<String>> {
            let value = get(name)?;
            if let Some(value) = &value {
                validate_identity(name, value)?;
            }
            Ok(value)
        };
        validate_identity("service.name", service)?;
        let service_name = identity_value("OTEL_SERVICE_NAME")?.unwrap_or_else(|| service.into());
        let environment =
            identity_value("WHISPERS_DEPLOYMENT_ENVIRONMENT")?.unwrap_or_else(|| "local".into());
        let mut identity = Vec::new();
        for (key, name) in [
            ("k8s.namespace.name", "K8S_NAMESPACE"),
            ("k8s.pod.name", "K8S_POD_NAME"),
            ("k8s.pod.uid", "K8S_POD_UID"),
            ("service.instance.id", "K8S_POD_UID"),
        ] {
            if let Some(value) = identity_value(name)? {
                identity.push(KeyValue::new(key, value));
            }
        }
        Ok(Self {
            service_name,
            environment,
            endpoints,
            identity,
        })
    }

    fn resource(&self, version: &'static str) -> Resource {
        // Never import arbitrary OTEL_RESOURCE_ATTRIBUTES or host detectors.
        Resource::builder_empty()
            .with_attributes([
                KeyValue::new("service.name", self.service_name.clone()),
                KeyValue::new("service.namespace", "whispers"),
                KeyValue::new("service.version", version),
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

fn validate_identity(name: &str, value: &str) -> io::Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(invalid(name));
    }
    Ok(())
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

/// `targets` are module roots. Spans and local JSON accept those roots and their
/// `::` descendants. OTLP logs accept only each root's exact `::telemetry` target.
/// Callers must keep telemetry span fields and telemetry-target events content-free.
///
/// Synchronous startup is supported inside Tokio: the pinned HTTP exporter builds
/// its blocking client on a dedicated thread. Shutdown is blocking; async callers
/// should move the guard to `spawn_blocking` when shutting down.
pub fn init(
    service_name: &'static str,
    version: &'static str,
    targets: &'static [&'static str],
) -> Result<ObservabilityGuard, Box<dyn std::error::Error + Send + Sync>> {
    let config = TelemetryConfig::from_lookup(service_name, configured)?;
    let resource = config.resource(version);
    let mut guard = ObservabilityGuard {
        tracer: None,
        meter: None,
        logger: None,
    };
    let mut builder = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
        .with_resource(resource.clone());
    if let Some(endpoint) = &config.endpoints[0] {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(endpoint)
            .build()
            .map_err(|_| io::Error::other("failed to initialize OTLP trace exporter"))?;
        builder = builder.with_batch_exporter(exporter);
    }
    let tracer = builder.build();
    guard.tracer = Some(tracer.clone());
    if let Some(endpoint) = &config.endpoints[1] {
        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(endpoint)
            .build()
            .map_err(|_| io::Error::other("failed to initialize OTLP metric exporter"))?;
        guard.meter = Some(
            SdkMeterProvider::builder()
                .with_resource(resource.clone())
                .with_periodic_exporter(exporter)
                .build(),
        );
    }
    let correlation = Correlation::default();
    let bridge = if let Some(endpoint) = &config.endpoints[2] {
        let exporter = opentelemetry_otlp::LogExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(endpoint)
            .build()
            .map_err(|_| io::Error::other("failed to initialize OTLP log exporter"))?;
        let provider = SdkLoggerProvider::builder()
            .with_resource(resource)
            .with_batch_exporter(exporter)
            .build();
        let bridge = CorrelatedBridge(
            OpenTelemetryTracingBridge::new(&provider),
            correlation.clone(),
        );
        guard.logger = Some(provider);
        Some(bridge.with_filter(filter_fn(move |meta| bridge_allowed(meta, targets))))
    } else {
        None
    };
    tracing_subscriber::registry()
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(tracer.tracer(service_name))
                .with_filter(filter_fn(move |meta| trace_allowed(meta, targets))),
        )
        .with(correlation.clone().with_filter(filter_fn(|_| false)))
        .with(bridge)
        .with(
            tracing_subscriber::fmt::layer()
                .fmt_fields(tracing_subscriber::fmt::format::JsonFields::new())
                .event_format(CorrelatedJson(correlation))
                .with_filter(json_filter(targets)),
        )
        .try_init()
        .map_err(|_| io::Error::other("failed to initialize logging"))?;
    global::set_tracer_provider(tracer);
    if let Some(meter) = &guard.meter {
        global::set_meter_provider(meter.clone());
    }
    Ok(guard)
}

fn allowed_target(target: &str, targets: &[&str]) -> bool {
    targets.iter().any(|root| {
        target == *root
            || target
                .strip_prefix(root)
                .is_some_and(|suffix| suffix.starts_with("::"))
    })
}

fn trace_allowed(metadata: &Metadata<'_>, targets: &[&str]) -> bool {
    allowed_target(metadata.target(), targets)
        && metadata.is_span()
        && matches!(*metadata.level(), Level::ERROR | Level::WARN | Level::INFO)
}

fn log_allowed(metadata: &Metadata<'_>, targets: &[&str]) -> bool {
    metadata.is_event()
        && targets
            .iter()
            .any(|root| metadata.target().strip_prefix(root) == Some("::telemetry"))
}

fn bridge_allowed(metadata: &Metadata<'_>, targets: &[&str]) -> bool {
    // Keep request spans visible to the bridge's filtered context lookup.
    trace_allowed(metadata, targets) || log_allowed(metadata, targets)
}

fn json_filter<S: Subscriber>(
    targets: &'static [&'static str],
) -> impl tracing_subscriber::layer::Filter<S> {
    json_filter_with_env(
        targets,
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
    )
}

fn json_filter_with_env<S: Subscriber>(
    targets: &'static [&'static str],
    env_filter: EnvFilter,
) -> impl tracing_subscriber::layer::Filter<S> {
    // An event-only RUST_LOG directive must not hide its request parent from fmt.
    filter_fn(move |metadata| trace_allowed(metadata, targets))
        .or(filter_fn(move |metadata| allowed_target(metadata.target(), targets)).and(env_filter))
}

#[derive(Clone, Default)]
struct Correlation(Arc<OnceLock<tracing::dispatcher::WeakDispatch>>);

impl Correlation {
    fn context(&self, id: &tracing::span::Id) -> Option<Context> {
        let dispatch = self.0.get()?.upgrade()?;
        tracing_opentelemetry::get_otel_context(id, &dispatch)
    }
}

impl<S: Subscriber> Layer<S> for Correlation {
    fn on_register_dispatch(&self, dispatch: &tracing::Dispatch) {
        // Event callbacks run with recursive default-dispatch lookup disabled.
        let _ = self.0.set(dispatch.downgrade());
    }
}

struct CorrelatedBridge(
    OpenTelemetryTracingBridge<SdkLoggerProvider, opentelemetry_sdk::logs::SdkLogger>,
    Correlation,
);

impl<S> Layer<S> for CorrelatedBridge
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_event(&self, event: &Event<'_>, ctx: LayerContext<'_, S>) {
        // SDK logging reads the attached context, not tracing's explicit event parent.
        let context = ctx
            .event_span(event)
            .and_then(|span| self.1.context(&span.id()))
            .unwrap_or_default();
        let _attached = context.attach();
        self.0.on_event(event, ctx);
    }
}

struct CorrelatedJson(Correlation);

impl<S, N> FormatEvent<S, N> for CorrelatedJson
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> std::fmt::Result {
        let context = ctx
            .event_scope()
            .and_then(|mut scope| scope.next())
            .and_then(|span| self.0.context(&span.id()));
        let context = context.unwrap_or_default();
        let span = context.span();
        let sc = span.span_context();
        let metadata = event.metadata();
        write!(writer, "{{\"timestamp\":\"")?;
        tracing_subscriber::fmt::time::FormatTime::format_time(
            &tracing_subscriber::fmt::time::SystemTime,
            &mut writer,
        )?;
        write!(
            writer,
            "\",\"level\":\"{}\",\"target\":{},",
            metadata.level(),
            serde_json::to_string(metadata.target()).map_err(|_| std::fmt::Error)?
        )?;
        if sc.is_valid() {
            write!(
                writer,
                "\"trace_id\":\"{}\",\"span_id\":\"{}\",",
                sc.trace_id(),
                sc.span_id()
            )?;
        }
        write!(writer, "\"fields\":")?;
        ctx.field_format().format_fields(writer.by_ref(), event)?;
        writeln!(writer, "}}")
    }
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
    metadata.remove("traceparent");
    metadata.remove("tracestate");
    metadata.remove("baggage");
    TraceContextPropagator::new().inject_context(
        &tracing::Span::current().context(),
        &mut TraceparentInjector(metadata),
    );
}

#[cfg(test)]
mod tests;
