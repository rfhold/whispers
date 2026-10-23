//! Content-free adapter lifecycle telemetry. Ownership, not response headers, ends an RPC.
#[cfg(test)]
#[path = "telemetry_tests.rs"]
mod tests;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use opentelemetry::{KeyValue, global, trace::Status as OtelStatus};
use tonic::{Code, Status, metadata::MetadataMap};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

#[derive(Default)]
struct State {
    terminal: Option<Code>,
    outcome: Option<&'static str>,
    stage: &'static str,
    input_bytes: u64,
    input_frames: u64,
    output_bytes: u64,
    output_frames: u64,
    exchanges: u64,
    exchange_seconds: f64,
    eof: bool,
    session_finished: bool,
}

pub(crate) struct Rpc {
    pub span: Span,
    started: Instant,
    method: &'static str,
    state: Mutex<State>,
}

impl Rpc {
    pub fn new(metadata: &MetadataMap, method: &'static str) -> Arc<Self> {
        let span = tracing::info_span!(parent: None, "tts.rpc", otel.kind = "server", rpc.system = "grpc", rpc.service = "google.cloud.texttospeech.v1.TextToSpeech", rpc.method = method);
        let _ =
            span.set_parent(whispers_observability::parent_context(metadata).unwrap_or_default());
        global::meter("kyutai-tts")
            .i64_up_down_counter("tts.rpc.active")
            .build()
            .add(1, &[]);
        let rpc = Arc::new(Self {
            span,
            started: Instant::now(),
            method,
            state: Mutex::new(State {
                stage: "admission",
                ..State::default()
            }),
        });
        rpc.event("headers_received");
        rpc
    }

    pub fn event(&self, name: &'static str) {
        self.span.add_event(name, vec![]);
    }

    pub fn stage(&self, stage: &'static str) {
        self.state.lock().unwrap().stage = stage;
    }

    pub fn status(&self, status: &Status, stage: &'static str) {
        let mut state = self.state.lock().unwrap();
        state.terminal = Some(status.code());
        state.stage = stage;
    }

    pub fn session_finished(&self) {
        self.state.lock().unwrap().session_finished = true;
    }

    pub fn deadline(&self) {
        let mut state = self.state.lock().unwrap();
        state.terminal = Some(Code::DeadlineExceeded);
        if state.session_finished {
            state.stage = "downstream";
        }
    }

    pub fn interrupted(&self, outcome: &'static str, stage: &'static str) {
        let mut state = self.state.lock().unwrap();
        state.outcome = Some(outcome);
        state.stage = stage;
    }

    pub fn failed(&self, status: &Status) {
        self.state.lock().unwrap().outcome = Some(outcome(status.code()));
    }

    pub fn terminal(&self, code: Code) {
        self.state.lock().unwrap().terminal = Some(code);
    }

    pub fn input(&self, bytes: usize) {
        let mut state = self.state.lock().unwrap();
        if state.input_frames == 0 {
            self.event("first_input");
        }
        state.input_frames += 1;
        state.input_bytes += bytes as u64;
    }

    pub fn eof(&self) {
        let mut state = self.state.lock().unwrap();
        if !state.eof {
            self.event("input_eof");
            state.eof = true;
        }
    }

    pub fn output(&self, bytes: usize) {
        let mut state = self.state.lock().unwrap();
        if state.output_frames == 0 {
            self.event("first_output");
        }
        state.output_frames += 1;
        state.output_bytes += bytes as u64;
    }

    pub fn exchange(self: &Arc<Self>) -> Exchange {
        Exchange {
            rpc: self.clone(),
            started: Instant::now(),
        }
    }

    pub fn child(&self, cleanup: bool, action: &'static str) -> Lifetime {
        let span = if cleanup {
            tracing::info_span!(parent: &self.span, "inference.cleanup", cleanup.action = action)
        } else {
            tracing::info_span!(parent: &self.span, "inference.session")
        };
        let metric = if cleanup {
            "tts.cleanup"
        } else {
            "tts.session"
        };
        global::meter("kyutai-tts")
            .i64_up_down_counter(format!("{metric}.active"))
            .build()
            .add(1, &[]);
        Lifetime {
            span,
            started: Instant::now(),
            metric,
            outcome: "incomplete",
        }
    }
}

pub(crate) fn outcome(code: Code) -> &'static str {
    match code {
        Code::Ok => "success",
        Code::Cancelled => "cancelled",
        Code::DeadlineExceeded => "deadline",
        Code::InvalidArgument => "invalid",
        _ => "failure",
    }
}

impl Drop for Rpc {
    fn drop(&mut self) {
        let state = self.state.lock().unwrap();
        let outcome = state
            .terminal
            .map(outcome)
            .or(state.outcome)
            .unwrap_or("incomplete");
        let failure_stage = if state.terminal == Some(Code::Ok) {
            "none"
        } else {
            state.stage
        };
        self.span.set_attribute("outcome", outcome);
        self.span.set_attribute("failure_stage", failure_stage);
        if let Some(code) = state.terminal {
            self.span.set_attribute("rpc.grpc.status_code", code as i64);
            if code != Code::Ok {
                self.span.set_status(OtelStatus::error(outcome));
            }
        }
        for (key, value) in [
            ("input.bytes", state.input_bytes),
            ("input.frames", state.input_frames),
            ("output.bytes", state.output_bytes),
            ("output.frames", state.output_frames),
            ("worker.exchange.count", state.exchanges),
        ] {
            self.span.set_attribute(key, value as i64);
        }
        self.span
            .set_attribute("worker.exchange.duration_seconds", state.exchange_seconds);
        self.event("completion");
        tracing::info!(target: "kyutai_tts_server::telemetry", parent: &self.span,
            event = "rpc_complete", outcome, failure_stage,
            grpc_status = state.terminal.map(|code| code as i32),
            input_bytes = state.input_bytes, input_frames = state.input_frames,
            output_bytes = state.output_bytes, output_frames = state.output_frames,
            exchanges = state.exchanges, exchange_seconds = state.exchange_seconds,
            duration_seconds = self.started.elapsed().as_secs_f64(), "synthesis complete");
        let meter = global::meter("kyutai-tts");
        meter
            .i64_up_down_counter("tts.rpc.active")
            .build()
            .add(-1, &[]);
        let attrs = [KeyValue::new("outcome", outcome)];
        for (name, value) in [
            ("tts.input.bytes", state.input_bytes),
            ("tts.input.frames", state.input_frames),
            ("tts.output.bytes", state.output_bytes),
            ("tts.output.frames", state.output_frames),
            ("tts.worker.exchanges", state.exchanges),
        ] {
            meter.u64_counter(name).build().add(value, &attrs);
        }
        meter
            .f64_histogram("tts.worker.exchange.duration")
            .with_unit("s")
            .build()
            .record(state.exchange_seconds, &attrs);
        let mut rpc_attrs = vec![
            KeyValue::new("method", self.method),
            KeyValue::new("outcome", outcome),
        ];
        if let Some(code) = state.terminal {
            rpc_attrs.push(KeyValue::new("grpc_status", code as i64));
        }
        meter
            .u64_counter("tts.rpc.completed")
            .build()
            .add(1, &rpc_attrs);
        meter
            .f64_histogram("tts.rpc.duration")
            .with_unit("s")
            .build()
            .record(self.started.elapsed().as_secs_f64(), &rpc_attrs);
    }
}

pub(crate) struct Exchange {
    rpc: Arc<Rpc>,
    started: Instant,
}
impl Drop for Exchange {
    fn drop(&mut self) {
        let mut state = self.rpc.state.lock().unwrap();
        state.exchanges += 1;
        state.exchange_seconds += self.started.elapsed().as_secs_f64();
    }
}

pub(crate) struct Lifetime {
    pub span: Span,
    started: Instant,
    metric: &'static str,
    outcome: &'static str,
}
impl Lifetime {
    pub fn finish(&mut self, code: Code) {
        self.outcome = outcome(code);
    }
}
impl Drop for Lifetime {
    fn drop(&mut self) {
        let duration = self.started.elapsed().as_secs_f64();
        self.span.set_attribute("duration_seconds", duration);
        self.span.set_attribute("outcome", self.outcome);
        self.span.set_status(if self.outcome == "success" {
            OtelStatus::Ok
        } else {
            OtelStatus::error(self.outcome)
        });
        let meter = global::meter("kyutai-tts");
        meter
            .i64_up_down_counter(format!("{}.active", self.metric))
            .build()
            .add(-1, &[]);
        meter
            .f64_histogram(format!("{}.duration", self.metric))
            .with_unit("s")
            .build()
            .record(duration, &[KeyValue::new("outcome", self.outcome)]);
    }
}
