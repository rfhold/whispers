//! Content-free adapter telemetry. Transport and inference hold independent RPC leases.
#[cfg(test)]
#[path = "telemetry_tests.rs"]
mod tests;

use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, UpDownCounter},
};
use tracing_opentelemetry::OpenTelemetrySpanExt;

#[derive(Clone)]
pub(crate) struct Rpc(Arc<RpcInner>);
struct RpcInner {
    span: tracing::Span,
    started: Instant,
    state: Mutex<State>,
    active: UpDownCounter<i64>,
    duration: Histogram<f64>,
    completed: Counter<u64>,
    method: &'static str,
}
struct State {
    outcome: &'static str,
    stage: &'static str,
    code: Option<i32>,
}
impl Rpc {
    pub(crate) fn new(metadata: &tonic::metadata::MetadataMap, streaming: bool) -> Self {
        let method = if streaming {
            "StreamingRecognize"
        } else {
            "Recognize"
        };
        let span = tracing::info_span!(parent: None, "stt.rpc", otel.kind = "server", rpc.system = "grpc", rpc.method = method, outcome = tracing::field::Empty, failure_stage = tracing::field::Empty, grpc_status = tracing::field::Empty, duration_seconds = tracing::field::Empty);
        let _ =
            span.set_parent(whispers_observability::parent_context(metadata).unwrap_or_default());
        let meter = opentelemetry::global::meter("kyutai-stt");
        let active = meter.i64_up_down_counter("stt.rpc.active").build();
        active.add(1, &[]);
        Self(Arc::new(RpcInner {
            span,
            started: Instant::now(),
            state: Mutex::new(State {
                outcome: "incomplete",
                stage: "config",
                code: None,
            }),
            active,
            method,
            completed: meter.u64_counter("stt.rpc.completed").build(),
            duration: meter
                .f64_histogram("stt.rpc.duration")
                .with_unit("s")
                .build(),
        }))
    }
    pub(crate) fn span(&self) -> tracing::Span {
        self.0.span.clone()
    }
    pub(crate) fn status(&self, code: i32, stage: &'static str) {
        let mut state = self.0.state.lock().unwrap();
        if state.code == Some(code) {
            return;
        }
        state.code = Some(code);
        if state.stage == "cleanup" && state.outcome == "failure" {
            return;
        }
        state.outcome = match code {
            0 => "success",
            1 => "cancelled",
            4 => "deadline",
            3 => "invalid",
            _ => "failure",
        };
        state.stage = if code == 0 {
            "none"
        } else if stage == "config" {
            state.stage
        } else {
            stage
        };
    }
    pub(crate) fn failure(&self, error: &crate::ports::Error, stage: &'static str) {
        use crate::ports::ErrorKind;
        let mut state = self.0.state.lock().unwrap();
        if stage == "cleanup" {
            state.outcome = "failure";
            state.stage = "cleanup";
            return;
        }
        if state.code.is_some() || state.outcome == "cancelled" {
            return;
        }
        state.outcome = match error.kind {
            ErrorKind::DeadlineExceeded => "deadline",
            ErrorKind::Cancelled => "cancelled",
            ErrorKind::InvalidArgument => "invalid",
            _ => "failure",
        };
        state.stage = stage;
    }
    pub(crate) fn final_output(&self) {
        self.0.span.add_event("output.final", vec![]);
    }
    pub(crate) fn stage(&self, stage: &'static str) {
        let mut state = self.0.state.lock().unwrap();
        if state.code.is_none() {
            state.stage = stage;
        }
    }
    pub(crate) fn cancelled(&self) {
        let mut state = self.0.state.lock().unwrap();
        if state.code.is_none() && state.stage != "cleanup" {
            state.outcome = "cancelled";
            state.stage = "downstream";
        }
    }
    pub(crate) fn headers(&self, headers: &tonic::codegen::http::HeaderMap) {
        if let Some(code) = headers
            .get("grpc-status")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<i32>().ok())
        {
            self.status(code, "config");
        }
    }
    pub(crate) fn session(&self) -> Session {
        let mut state = self.0.state.lock().unwrap();
        state.stage = "inference";
        drop(state);
        Session::new(self.clone())
    }
    pub(crate) fn cleanup(&self) -> Cleanup {
        Cleanup::new(self.clone())
    }
}
impl Drop for RpcInner {
    fn drop(&mut self) {
        let state = self.state.lock().unwrap();
        self.span.set_status(if state.outcome == "success" {
            opentelemetry::trace::Status::Ok
        } else {
            opentelemetry::trace::Status::error(state.outcome)
        });
        self.span.record("outcome", state.outcome);
        self.span.record("failure_stage", state.stage);
        if let Some(code) = state.code {
            self.span.record("grpc_status", code);
        }
        let elapsed = self.started.elapsed().as_secs_f64();
        self.span.record("duration_seconds", elapsed);
        self.active.add(-1, &[]);
        let mut attributes = vec![
            KeyValue::new("method", self.method),
            KeyValue::new("outcome", state.outcome),
        ];
        if let Some(code) = state.code {
            attributes.push(KeyValue::new("grpc_status", i64::from(code)));
        }
        self.completed.add(1, &attributes);
        self.duration.record(elapsed, &attributes);
        tracing::info!(target: "kyutai_stt_server::telemetry", parent: &self.span, outcome = state.outcome, failure_stage = state.stage, "rpc.completed");
    }
}

pub(crate) struct Session {
    rpc: Rpc,
    span: tracing::Span,
    started: Instant,
    bytes: u64,
    frames: u64,
    waits: u64,
    wait_seconds: f64,
    input: bool,
    output: bool,
    outcome: &'static str,
    stage: &'static str,
    active: UpDownCounter<i64>,
}
impl Session {
    fn new(rpc: Rpc) -> Self {
        let span = tracing::info_span!(parent: rpc.span(), "inference.session", outcome = tracing::field::Empty, failure_stage = tracing::field::Empty, input_bytes = tracing::field::Empty, frames = tracing::field::Empty, worker_wait_count = tracing::field::Empty, worker_wait_seconds = tracing::field::Empty, duration_seconds = tracing::field::Empty);
        let active = opentelemetry::global::meter("kyutai-stt")
            .i64_up_down_counter("stt.inference.active")
            .build();
        active.add(1, &[]);
        span.add_event("session.started", vec![]);
        Self {
            rpc,
            span,
            started: Instant::now(),
            bytes: 0,
            frames: 0,
            waits: 0,
            wait_seconds: 0.0,
            input: false,
            output: false,
            outcome: "incomplete",
            stage: "inference",
            active,
        }
    }
    pub(crate) fn span(&self) -> tracing::Span {
        self.span.clone()
    }
    pub(crate) fn input(&mut self, bytes: usize) {
        self.bytes += bytes as u64;
        if !self.input {
            self.input = true;
            self.span.add_event("input.first", vec![]);
        }
    }
    pub(crate) fn eof(&self) {
        self.span.add_event("input.eof", vec![]);
    }
    pub(crate) fn output(&mut self) {
        if !self.output {
            self.output = true;
            self.span.add_event("output.first", vec![]);
        }
    }
    pub(crate) async fn wait<T>(
        &mut self,
        frame: bool,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        self.waits += 1;
        self.frames += u64::from(frame);
        struct Wait<'a>(Instant, &'a mut f64);
        impl Drop for Wait<'_> {
            fn drop(&mut self) {
                *self.1 += self.0.elapsed().as_secs_f64();
            }
        }
        let _wait = Wait(Instant::now(), &mut self.wait_seconds);
        future.await
    }
    pub(crate) fn result<T>(&mut self, result: &Result<T, crate::ports::Error>) {
        use crate::ports::ErrorKind;
        (self.outcome, self.stage) = match result.as_ref().err().map(|e| e.kind) {
            None => ("success", "none"),
            Some(ErrorKind::DeadlineExceeded) => ("deadline", self.stage),
            Some(ErrorKind::Cancelled) => ("cancelled", "downstream"),
            Some(ErrorKind::InvalidArgument) => ("invalid", "input"),
            _ => ("failure", self.stage),
        };
        let mut state = self.rpc.0.state.lock().unwrap();
        if state.code.is_none() && state.outcome != "cancelled" {
            state.stage = self.stage;
            state.outcome = self.outcome;
        }
    }
    pub(crate) fn stage(&mut self, stage: &'static str) {
        self.stage = stage;
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        self.span.set_status(if self.outcome == "success" {
            opentelemetry::trace::Status::Ok
        } else {
            opentelemetry::trace::Status::error(self.outcome)
        });
        self.span.record("outcome", self.outcome);
        self.span.record("failure_stage", self.stage);
        self.span
            .record("input_bytes", self.bytes.min(i64::MAX as u64) as i64);
        self.span
            .record("frames", self.frames.min(i64::MAX as u64) as i64);
        self.span
            .record("worker_wait_count", self.waits.min(i64::MAX as u64) as i64);
        self.span.record("worker_wait_seconds", self.wait_seconds);
        let elapsed = self.started.elapsed().as_secs_f64();
        self.span.record("duration_seconds", elapsed);
        self.span.add_event("session.completed", vec![]);
        let meter = opentelemetry::global::meter("kyutai-stt");
        meter
            .f64_histogram("stt.inference.duration")
            .with_unit("s")
            .build()
            .record(elapsed, &[KeyValue::new("outcome", self.outcome)]);
        meter
            .u64_histogram("stt.input.bytes")
            .with_unit("By")
            .build()
            .record(self.bytes, &[]);
        meter
            .u64_histogram("stt.inference.frames")
            .build()
            .record(self.frames, &[]);
        meter
            .f64_histogram("stt.worker.wait.duration")
            .with_unit("s")
            .build()
            .record(self.wait_seconds, &[]);
        meter
            .u64_histogram("stt.worker.wait.count")
            .build()
            .record(self.waits, &[]);
        self.active.add(-1, &[]);
    }
}

pub(crate) struct Cleanup {
    _rpc: Rpc,
    span: tracing::Span,
    started: Instant,
    failed: bool,
    completed: bool,
    active: UpDownCounter<i64>,
}
impl Cleanup {
    fn new(rpc: Rpc) -> Self {
        let span = tracing::info_span!(parent: rpc.span(), "inference.cleanup", outcome = tracing::field::Empty, failure_stage = tracing::field::Empty, duration_seconds = tracing::field::Empty);
        let active = opentelemetry::global::meter("kyutai-stt")
            .i64_up_down_counter("stt.cleanup.active")
            .build();
        active.add(1, &[]);
        Self {
            _rpc: rpc,
            span,
            started: Instant::now(),
            failed: false,
            completed: false,
            active,
        }
    }
    pub(crate) fn span(&self) -> tracing::Span {
        self.span.clone()
    }
    pub(crate) fn failed(&mut self) {
        self.failed = true;
    }
    pub(crate) fn completed(&mut self) {
        self.completed = true;
    }
}
impl Drop for Cleanup {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed().as_secs_f64();
        let outcome = if !self.completed {
            "incomplete"
        } else if self.failed {
            "failure"
        } else {
            "success"
        };
        self.span.record("outcome", outcome);
        self.span.set_status(if outcome == "success" {
            opentelemetry::trace::Status::Ok
        } else {
            opentelemetry::trace::Status::error(outcome)
        });
        self.span.record(
            "failure_stage",
            if self.failed || !self.completed {
                "cleanup"
            } else {
                "none"
            },
        );
        self.span.record("duration_seconds", elapsed);
        self.active.add(-1, &[]);
        opentelemetry::global::meter("kyutai-stt")
            .f64_histogram("stt.cleanup.duration")
            .with_unit("s")
            .build()
            .record(elapsed, &[KeyValue::new("outcome", outcome)]);
    }
}

#[cfg(test)]
pub(crate) static TEST_METRICS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
