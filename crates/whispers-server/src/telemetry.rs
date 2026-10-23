use opentelemetry::{KeyValue, global};
use std::time::Instant;
use tonic::Code;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

pub(crate) fn outcome(code: Code) -> &'static str {
    match code {
        Code::Ok => "success",
        Code::Cancelled => "cancelled",
        Code::DeadlineExceeded => "deadline",
        Code::InvalidArgument | Code::NotFound => "invalid",
        _ => "failure",
    }
}

pub(crate) fn terminal_labels(
    labels: &[KeyValue],
    code: Option<Code>,
    fallback: &'static str,
) -> Vec<KeyValue> {
    let mut labels = labels.to_vec();
    labels.push(KeyValue::new(
        "outcome",
        code.map(outcome).unwrap_or(fallback),
    ));
    if let Some(code) = code {
        labels.push(KeyValue::new("grpc_status", code as i64));
    }
    labels
}

fn terminal_span(span: &Span, outcome: &'static str) {
    span.record("outcome", outcome);
    span.set_status(if outcome == "success" {
        opentelemetry::trace::Status::Ok
    } else {
        opentelemetry::trace::Status::error(outcome)
    });
}

pub(crate) fn event(span: &Span, name: &'static str) {
    span.add_event(name, vec![]);
    tracing::info!(target: "whispers_server::telemetry", parent: span, milestone = name);
}

pub(crate) fn duration(name: &'static str, started: Instant, labels: &[KeyValue]) {
    global::meter("whispers")
        .f64_histogram(name)
        .with_unit("s")
        .build()
        .record(started.elapsed().as_secs_f64(), labels);
}

pub(crate) struct Queue {
    span: Span,
    started: Instant,
    labels: Vec<KeyValue>,
    status: Option<Code>,
    deadline: tokio::time::Instant,
}
impl Queue {
    pub(crate) fn new(parent: &Span, labels: &[KeyValue], deadline: tokio::time::Instant) -> Self {
        let span = tracing::info_span!(parent: parent, "whispers.stt.queue", outcome = tracing::field::Empty, grpc_status = tracing::field::Empty);
        global::meter("whispers")
            .i64_up_down_counter("rpc.queue.depth")
            .build()
            .add(1, labels);
        Self {
            span,
            started: Instant::now(),
            labels: labels.to_vec(),
            status: None,
            deadline,
        }
    }
    pub(crate) fn finish(&mut self, code: Code) {
        self.status = Some(code);
    }
    pub(crate) fn acquired(&mut self) {
        self.finish(Code::Ok);
    }
}
impl Drop for Queue {
    fn drop(&mut self) {
        let fallback = if tokio::time::Instant::now() >= self.deadline {
            "deadline"
        } else {
            "cancelled"
        };
        terminal_span(&self.span, self.status.map(outcome).unwrap_or(fallback));
        if let Some(code) = self.status {
            self.span.record("grpc_status", code as i64);
        }
        duration(
            "rpc.queue.wait",
            self.started,
            &terminal_labels(&self.labels, self.status, fallback),
        );
        global::meter("whispers")
            .i64_up_down_counter("rpc.queue.depth")
            .build()
            .add(-1, &self.labels);
    }
}

pub(crate) struct Upstream {
    pub(crate) span: Span,
    started: Instant,
    labels: Vec<KeyValue>,
    status: Option<Code>,
    fallback: &'static str,
}
impl Upstream {
    pub(crate) fn new(parent: &Span, labels: &[KeyValue]) -> Self {
        let span = tracing::info_span!(parent: parent, "whispers.upstream", otel.kind = "client", grpc_status = tracing::field::Empty, outcome = tracing::field::Empty);
        event(parent, "dispatch");
        global::meter("whispers")
            .i64_up_down_counter("rpc.backend.active")
            .build()
            .add(1, labels);
        Self {
            span,
            started: Instant::now(),
            labels: labels.to_vec(),
            status: None,
            fallback: "incomplete",
        }
    }
    pub(crate) fn finish(&mut self, code: Option<Code>, fallback: &'static str) {
        self.status = code;
        self.fallback = fallback;
    }
}
impl Drop for Upstream {
    fn drop(&mut self) {
        terminal_span(
            &self.span,
            self.status.map(outcome).unwrap_or(self.fallback),
        );
        if let Some(code) = self.status {
            self.span.record("grpc_status", code as i64);
        }
        duration(
            "rpc.backend.duration",
            self.started,
            &terminal_labels(&self.labels, self.status, self.fallback),
        );
        global::meter("whispers")
            .i64_up_down_counter("rpc.backend.active")
            .build()
            .add(-1, &self.labels);
    }
}
