use super::*;
#[path = "telemetry_cleanup.rs"]
mod cleanup;
use cleanup::cleanup_failure_graph;
use opentelemetry::{
    Value,
    trace::{SpanId, TraceId, TracerProvider},
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData};
use tracing_subscriber::prelude::*;

#[derive(Clone, Default)]
struct LogBuffer(Arc<std::sync::Mutex<Vec<u8>>>);
impl std::io::Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = Self;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn attr<'a>(span: &'a SpanData, key: &str) -> &'a Value {
    &span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == key)
        .unwrap_or_else(|| panic!("missing {key}: {span:?}"))
        .value
}
fn spans(exporter: &InMemorySpanExporter) -> Vec<SpanData> {
    exporter.get_finished_spans().unwrap()
}
async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
}
fn graph(data: &[SpanData], parented: bool, outcome: &str) {
    let rpc = data.iter().find(|s| s.name == "stt.rpc").unwrap();
    assert_eq!(attr(rpc, "outcome").as_str(), outcome);
    assert_eq!(rpc.span_kind, opentelemetry::trace::SpanKind::Server);
    if parented {
        assert_eq!(
            rpc.parent_span_id,
            SpanId::from_hex("00f067aa0ba902b7").unwrap()
        );
        assert_eq!(
            rpc.span_context.trace_id(),
            TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap()
        );
    } else {
        assert_eq!(rpc.parent_span_id, SpanId::INVALID);
    }
    let session = data.iter().find(|s| s.name == "inference.session").unwrap();
    let cleanup = data.iter().find(|s| s.name == "inference.cleanup").unwrap();
    assert!(session.end_time <= cleanup.start_time);
    for name in ["inference.session", "inference.cleanup"] {
        let span = data.iter().find(|s| s.name == name).unwrap();
        assert_eq!(span.parent_span_id, rpc.span_context.span_id());
        assert_eq!(span.span_context.trace_id(), rpc.span_context.trace_id());
        assert!(span.end_time <= rpc.end_time);
    }
}

// One thread-local subscriber covers every spawned mock transport and cleanup owner.
#[tokio::test(flavor = "current_thread")]
async fn exported_stt_graph_outcomes_lifetimes_sampling_and_privacy() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
        .with_simple_exporter(exporter.clone())
        .build();
    let logs = LogBuffer::default();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("stt-test")))
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(logs.clone())
                .with_ansi(false)
                .without_time(),
        );
    let _default = tracing::subscriber::set_default(subscriber);

    for streaming in [false, true] {
        exporter.reset();
        let mut h = Harness::new(false).await;
        if streaming {
            let mut request =
                Request::new(tokio_stream::iter(vec![initial(), audio(vec![0; 3840])]));
            request
                .metadata_mut()
                .insert("traceparent", PARENT.parse().unwrap());
            request.metadata_mut().insert(
                "private-sentinel",
                "PRIVATE_METADATA_SENTINEL".parse().unwrap(),
            );
            request.metadata_mut().insert(
                "tracestate",
                "private=PRIVATE_TRACESTATE_SENTINEL".parse().unwrap(),
            );
            let response = h.client.streaming_recognize(request).await.unwrap();
            assert!(!response.metadata().contains_key("tracestate"));
            let propagated = response
                .metadata()
                .get("traceparent")
                .unwrap()
                .to_str()
                .unwrap();
            assert!(propagated.starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-"));
            assert_ne!(propagated, PARENT);
            assert!(!response.metadata().contains_key("baggage"));
            let mut response = response.into_inner();
            while response.message().await.unwrap().is_some() {}
        } else {
            let mut request = Request::new(unary());
            request
                .metadata_mut()
                .insert("traceparent", PARENT.parse().unwrap());
            h.client.recognize(request).await.unwrap();
        }
        h.close().await;
        settle().await;
        let data = spans(&exporter);
        graph(&data, true, "success");
        let rpc = data.iter().find(|s| s.name == "stt.rpc").unwrap();
        assert_eq!(*attr(rpc, "grpc_status"), Value::I64(0));
        let session = data.iter().find(|s| s.name == "inference.session").unwrap();
        assert_eq!(
            *attr(session, "frames"),
            Value::I64((DRAIN_FRAMES + 1) as i64)
        );
        for milestone in [
            "session.started",
            "input.first",
            "input.eof",
            "output.first",
            "session.completed",
        ] {
            assert_eq!(
                session
                    .events
                    .iter()
                    .filter(|e| e.name == milestone)
                    .count(),
                1
            );
        }
        let dump = format!("{data:?}");
        for forbidden in [
            "PRIVATE_",
            "test drain",
            "nonexistent-test-model-dir",
            "tracestate",
            "transcript",
            "speaker_label",
        ] {
            assert!(!dump.contains(forbidden), "{forbidden}: {dump}");
        }
    }

    exporter.reset();
    let storage = support::Storage::new(
        "printf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"PRIVATE_SPEAKER_SENTINEL\"}' > \"$6\"\n",
    );
    let mut h = Harness::with_diarization(Arc::new(Fake::default()), Some(storage.config())).await;
    let first = diarized_initial(stt::RecognitionFeatures {
        diarization_config: Some(stt::SpeakerDiarizationConfig::default()),
        ..Default::default()
    });
    let mut response = h
        .client
        .streaming_recognize(tokio_stream::iter(vec![first, audio(vec![0; 3840])]))
        .await
        .unwrap()
        .into_inner();
    let mut final_seen = false;
    while let Some(response) = response.message().await.unwrap() {
        final_seen |= response.results.iter().any(|r| r.is_final);
    }
    assert!(final_seen);
    h.close().await;
    settle().await;
    let data = spans(&exporter);
    graph(&data, false, "success");
    assert!(!format!("{data:?}").contains("PRIVATE_"));
    assert!(storage.empty());

    cleanup_failure_graph(&exporter).await;
    cleanup::final_delivery_graphs(&exporter).await;

    // Absent, invalid and duplicate traceparent must not inherit an ambient span.
    for kind in ["absent", "invalid", "duplicate", "unsampled"] {
        exporter.reset();
        let mut h = Harness::new(false).await;
        let mut request = Request::new(unary());
        match kind {
            "invalid" => {
                request
                    .metadata_mut()
                    .insert("traceparent", "PRIVATE_INVALID_SENTINEL".parse().unwrap());
            }
            "duplicate" => {
                request
                    .metadata_mut()
                    .append("traceparent", PARENT.parse().unwrap());
                request
                    .metadata_mut()
                    .append("traceparent", PARENT.parse().unwrap());
            }
            "unsampled" => {
                request
                    .metadata_mut()
                    .insert("traceparent", PARENT.replace("-01", "-00").parse().unwrap());
            }
            _ => {}
        }
        let ambient = tracing::info_span!("ambient");
        let _ambient = ambient.enter();
        h.client.recognize(request).await.unwrap();
        h.close().await;
        settle().await;
        let data = spans(&exporter);
        if kind == "unsampled" {
            assert!(data.iter().all(|s| s.name != "stt.rpc"
                && s.name != "inference.session"
                && s.name != "inference.cleanup"));
        } else {
            graph(&data, false, "success");
        }
    }

    exporter.reset();
    let mut h = Harness::with_engine(Arc::new(Fake {
        fail: true,
        ..Default::default()
    }))
    .await;
    assert_eq!(
        h.client.recognize(unary()).await.unwrap_err().code(),
        Code::Internal
    );
    h.close().await;
    settle().await;
    let data = spans(&exporter);
    graph(&data, false, "failure");
    assert!(!format!("{data:?}").contains("PRIVATE_BACKEND_ERROR_SENTINEL"));

    for (deadline, diarized) in [(false, false), (true, false), (false, true), (true, true)] {
        exporter.reset();
        let storage = support::Storage::new(
            "printf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"PRIVATE_SPEAKER_SENTINEL\"}' > \"$6\"\n",
        );
        let h = Harness::with_diarization(
            Arc::new(Fake {
                delay: true,
                ..Default::default()
            }),
            diarized.then(|| storage.config()),
        )
        .await;
        let socket = tokio::net::TcpStream::connect(h.app.config.listen)
            .await
            .unwrap();
        let (mut raw, connection) = h2::client::handshake(socket).await.unwrap();
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let (response, mut input) = raw
            .send_request(
                raw_request(
                    &h,
                    "StreamingRecognize",
                    if deadline { "80m" } else { "2S" },
                ),
                false,
            )
            .unwrap();
        let first = if diarized {
            diarized_initial(stt::RecognitionFeatures {
                diarization_config: Some(stt::SpeakerDiarizationConfig::default()),
                ..Default::default()
            })
        } else {
            initial()
        };
        let payload = [wire_frame(first), wire_frame(audio(vec![0; 3840]))].concat();
        input.send_data(payload.into(), false).unwrap();
        if deadline {
            assert_eq!(raw_status(response).await, Code::DeadlineExceeded);
        } else {
            let _response = response.await.unwrap();
            settle().await;
            input.send_reset(h2::Reason::CANCEL);
        }
        tokio::time::timeout(Duration::from_secs(2), h.engine.cancel_started.notified())
            .await
            .unwrap();
        settle().await;
        assert!(
            spans(&exporter)
                .iter()
                .all(|s| s.name != "stt.rpc" && s.name != "inference.cleanup")
        );
        assert!(h.app.admit().is_err());
        h.engine.finish_cancel.notify_one();
        drop(input);
        drop(raw);
        driver.abort();
        h.close().await;
        settle().await;
        let data = spans(&exporter);
        graph(
            &data,
            false,
            if deadline { "deadline" } else { "cancelled" },
        );
        let rpc = data.iter().find(|s| s.name == "stt.rpc").unwrap();
        if deadline {
            assert_eq!(*attr(rpc, "grpc_status"), Value::I64(4));
        } else {
            assert!(
                rpc.attributes
                    .iter()
                    .all(|a| a.key.as_str() != "grpc_status")
            );
        }
    }

    // Rejections are exported even when no inference owner is created.
    for busy in [false, true] {
        exporter.reset();
        let mut h = Harness::new(false).await;
        let permit = busy.then(|| h.app.admit().unwrap());
        let mut request = unary();
        if !busy {
            request.config = None;
        }
        let status = h.client.recognize(request).await.unwrap_err();
        assert_eq!(
            status.code(),
            if busy {
                Code::ResourceExhausted
            } else {
                Code::InvalidArgument
            }
        );
        drop(permit);
        h.close().await;
        settle().await;
        let data = spans(&exporter);
        let rpc = data.iter().find(|s| s.name == "stt.rpc").unwrap();
        assert_eq!(
            attr(rpc, "failure_stage").as_str(),
            if busy { "admission" } else { "config" }
        );
        assert!(data.iter().all(|s| s.name != "inference.session"));
    }
    exporter.reset();
    let h = Harness::new(false).await;
    let socket = tokio::net::TcpStream::connect(h.app.config.listen)
        .await
        .unwrap();
    let (mut raw, connection) = h2::client::handshake(socket).await.unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let (response, _) = raw
        .send_request(
            raw_request(&h, "Recognize", "PRIVATE_TIMEOUT_SENTINEL"),
            true,
        )
        .unwrap();
    assert_eq!(raw_status(response).await, Code::InvalidArgument);
    drop(raw);
    driver.abort();
    h.close().await;
    settle().await;
    let data = spans(&exporter);
    let rpc = data.iter().find(|s| s.name == "stt.rpc").unwrap();
    assert_eq!(attr(rpc, "outcome").as_str(), "invalid");
    assert_eq!(attr(rpc, "failure_stage").as_str(), "config");
    assert!(!format!("{data:?}").contains("PRIVATE_TIMEOUT_SENTINEL"));

    exporter.reset();
    stalled_response_deadline().await;
    settle().await;
    let data = spans(&exporter);
    let trace = data
        .iter()
        .find(|s| s.name == "inference.session")
        .unwrap()
        .span_context
        .trace_id();
    let call = data
        .into_iter()
        .filter(|s| s.span_context.trace_id() == trace)
        .collect::<Vec<_>>();
    graph(&call, false, "deadline");
    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("kyutai_stt_server::telemetry"));
    assert!(logs.contains("rpc.completed"));
    assert!(logs.contains("outcome="));
    assert!(!logs.contains("PRIVATE_"));
    provider.shutdown().unwrap();
}
