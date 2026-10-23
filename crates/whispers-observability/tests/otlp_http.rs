use opentelemetry::{global, trace::TraceContextExt as _};
use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    },
    common::v1::{KeyValue, any_value::Value},
    resource::v1::Resource,
};
use prost::Message as _;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

#[test]
fn otlp_child() {
    let Ok(mode) = std::env::var("WHISPERS_OTLP_TEST_CHILD") else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let guard = if mode == "blocking-init" {
            tokio::task::spawn_blocking(|| whispers_observability::init("wire-service", "wire-version", &["wire_service"]).unwrap()).await.unwrap()
        } else {
            whispers_observability::init("wire-service", "wire-version", &["wire_service"]).unwrap()
        };
        let span = tracing::info_span!(target: "wire_service", "wire request", rpc.method = "Recognize");
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".parse().unwrap());
        span.set_parent(whispers_observability::parent_context(&metadata).unwrap()).unwrap();
        let context = span.context();
        assert!(context.span().span_context().is_valid());
        tracing::info!(target: "wire_service::telemetry", parent: &span, status = "ok", "wire completed");
        tracing::info!(target: "wire_service::worker", "SECRET must not export");
        global::meter("wire-test").u64_counter("wire_requests").build().add(1, &[]);
        drop(span);
        let started = Instant::now();
        if mode == "runtime-shutdown" {
            guard.shutdown();
        } else {
            tokio::task::spawn_blocking(move || guard.shutdown()).await.unwrap();
        }
        eprintln!("OTLP shutdown elapsed: {:?}", started.elapsed());
    });
}

#[derive(Debug)]
struct Request {
    path: String,
    body: Vec<u8>,
}

fn read_request(mut stream: TcpStream) -> Request {
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut bytes = Vec::new();
    let header_end = loop {
        let mut buf = [0; 4096];
        let read = stream.read(&mut buf).unwrap();
        assert_ne!(read, 0, "collector connection closed before headers");
        bytes.extend_from_slice(&buf[..read]);
        if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
        assert!(bytes.len() < 64 * 1024);
    };
    let headers = std::str::from_utf8(&bytes[..header_end]).unwrap();
    let path = headers
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_string();
    let headers: BTreeMap<_, _> = headers
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .map(|(key, value)| (key.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("application/x-protobuf")
    );
    let length: usize = headers
        .get("content-length")
        .expect("bounded content-length request")
        .parse()
        .unwrap();
    assert!(length < 1024 * 1024);
    while bytes.len() - header_end < length {
        let mut buf = [0; 4096];
        let read = stream.read(&mut buf).unwrap();
        assert_ne!(read, 0, "collector connection closed before body");
        bytes.extend_from_slice(&buf[..read]);
    }
    stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
    Request {
        path,
        body: bytes[header_end..header_end + length].to_vec(),
    }
}

fn assert_resource(resource: &Option<Resource>) {
    let resource = resource.as_ref().unwrap();
    let attrs: BTreeMap<_, _> = resource
        .attributes
        .iter()
        .map(|KeyValue { key, value, .. }| {
            let Some(Value::StringValue(value)) = value
                .as_ref()
                .map(|value| &value.value)
                .and_then(Option::as_ref)
            else {
                panic!("expected string identity");
            };
            (key.as_str(), value.as_str())
        })
        .collect();
    assert_eq!(attrs.get("service.namespace"), Some(&"whispers"));
    assert_eq!(attrs.get("service.name"), Some(&"wire-service-override"));
    assert_eq!(attrs.get("service.version"), Some(&"wire-version"));
    assert_eq!(
        attrs.get("deployment.environment.name"),
        Some(&"wire-environment")
    );
    assert_eq!(
        attrs.len(),
        4,
        "arbitrary resource attributes must not export"
    );
}

#[test]
fn real_exporters_send_all_signals_to_loopback_collector() {
    for mode in [
        "runtime-init",
        "blocking-init",
        "signal-endpoints",
        "runtime-shutdown",
    ] {
        verify_exporters(mode);
    }
}

fn verify_exporters(mode: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = requests.clone();
    let stopped = Arc::new(AtomicBool::new(false));
    let stop = stopped.clone();
    let collector = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !stop.load(Ordering::Relaxed) && Instant::now() < deadline {
            match listener.accept() {
                Ok((stream, _)) => captured.lock().unwrap().push(read_request(stream)),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5))
                }
                Err(error) => panic!("collector accept: {error}"),
            }
        }
    });
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.env_clear();
    if mode == "signal-endpoints" {
        for (signal, path) in [
            ("TRACES", "traces"),
            ("METRICS", "metrics"),
            ("LOGS", "logs"),
        ] {
            command.env(
                format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT"),
                format!("{endpoint}/v1/{path}"),
            );
        }
    } else {
        command.env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint);
    }
    let mut child = command
        .args(["--exact", "otlp_child", "--nocapture"])
        .env("WHISPERS_OTLP_TEST_CHILD", mode)
        .env("OTEL_EXPORTER_OTLP_TIMEOUT", "2000")
        .env("OTEL_SERVICE_NAME", "wire-service-override")
        .env("WHISPERS_DEPLOYMENT_ENVIRONMENT", "wire-environment")
        .env(
            "OTEL_RESOURCE_ATTRIBUTES",
            "secret=transcript,service.namespace=evil",
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(18);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    stopped.store(true, Ordering::Relaxed);
    collector.join().unwrap();
    assert!(
        output.status.success(),
        "child failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!("{}", String::from_utf8_lossy(&output.stderr));
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 3, "{requests:?}");
    let traces = ExportTraceServiceRequest::decode(
        requests
            .iter()
            .find(|request| request.path == "/v1/traces")
            .unwrap()
            .body
            .as_slice(),
    )
    .unwrap();
    let metrics = ExportMetricsServiceRequest::decode(
        requests
            .iter()
            .find(|request| request.path == "/v1/metrics")
            .unwrap()
            .body
            .as_slice(),
    )
    .unwrap();
    let logs = ExportLogsServiceRequest::decode(
        requests
            .iter()
            .find(|request| request.path == "/v1/logs")
            .unwrap()
            .body
            .as_slice(),
    )
    .unwrap();
    assert_eq!(traces.resource_spans.len(), 1);
    assert_eq!(metrics.resource_metrics.len(), 1);
    assert_eq!(logs.resource_logs.len(), 1);
    assert_resource(&traces.resource_spans[0].resource);
    assert_resource(&metrics.resource_metrics[0].resource);
    assert_resource(&logs.resource_logs[0].resource);
    let spans: Vec<_> = traces.resource_spans[0]
        .scope_spans
        .iter()
        .flat_map(|scope| &scope.spans)
        .collect();
    let logs: Vec<_> = logs.resource_logs[0]
        .scope_logs
        .iter()
        .flat_map(|scope| &scope.log_records)
        .collect();
    assert_eq!(spans.len(), 1);
    assert!(spans[0].events.is_empty());
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].flags & 1, 1);
    let metric_names: Vec<_> = metrics.resource_metrics[0]
        .scope_metrics
        .iter()
        .flat_map(|scope| &scope.metrics)
        .map(|metric| metric.name.as_str())
        .collect();
    assert_eq!(metric_names, ["wire_requests"]);
    assert_eq!(
        spans[0].trace_id,
        [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef].repeat(2)
    );
    assert_eq!(
        spans[0].parent_span_id,
        [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]
    );
    assert_eq!(logs[0].trace_id, spans[0].trace_id);
    assert_eq!(logs[0].span_id, spans[0].span_id);
    assert_eq!(logs[0].trace_id.len(), 16);
    assert_eq!(logs[0].span_id.len(), 8);
    assert!(!format!("{logs:?}{spans:?}").contains("SECRET"));
}
