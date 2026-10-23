mod support;

use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use std::time::Duration;
use support::{Kind, RunningFixture};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tracing::{Instrument as _, instrument::WithSubscriber as _};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::{filter::filter_fn, prelude::*};
use whispers_proto::{stt, tts};
use whispers_server::{config::Config, runtime};

const SECRET: &str = "privacy-sentinel-never-export";

fn stt_request(bytes: &[u8]) -> stt::RecognizeRequest {
    stt::RecognizeRequest {
        config: Some(stt::RecognitionConfig {
            model: support::STT_MODEL.into(),
            ..Default::default()
        }),
        audio_source: Some(stt::recognize_request::AudioSource::Content(bytes.into())),
        ..Default::default()
    }
}
fn stt_config() -> stt::StreamingRecognizeRequest {
    stt::StreamingRecognizeRequest {
        streaming_request: Some(
            stt::streaming_recognize_request::StreamingRequest::StreamingConfig(
                stt::StreamingRecognitionConfig {
                    config: stt_request(b"").config,
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}
fn tts_request() -> tts::SynthesizeSpeechRequest {
    tts::SynthesizeSpeechRequest {
        input: Some(tts::SynthesisInput {
            input_source: Some(tts::synthesis_input::InputSource::Text(SECRET.into())),
            ..Default::default()
        }),
        voice: Some(tts::VoiceSelectionParams {
            model_name: support::TTS_MODEL.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn metadata<T>(body: T, parent: &str) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("traceparent", parent.parse().unwrap());
    request
        .metadata_mut()
        .insert("x-request-id", SECRET.parse().unwrap());
    request
        .metadata_mut()
        .insert("authorization", SECRET.parse().unwrap());
    request
}
async fn until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn attr<'a>(span: &'a SpanData, key: &str) -> Option<&'a opentelemetry::Value> {
    span.attributes
        .iter()
        .find(|a| a.key.as_str() == key)
        .map(|a| &a.value)
}
fn assert_graph(
    spans: &[SpanData],
    method: &str,
    trace: opentelemetry::trace::TraceId,
    parent: opentelemetry::trace::SpanId,
    outgoing: &str,
) {
    let rpc = spans
        .iter()
        .find(|s| {
            s.name == "whispers.rpc"
                && attr(s, "rpc.method").is_some_and(|v| v.as_str() == method)
                && s.span_context.trace_id() == trace
        })
        .unwrap();
    assert_eq!(rpc.parent_span_id, parent);
    assert_eq!(rpc.span_kind, opentelemetry::trace::SpanKind::Server);
    let upstream = spans
        .iter()
        .find(|s| s.name == "whispers.upstream" && s.parent_span_id == rpc.span_context.span_id())
        .unwrap();
    assert_eq!(upstream.span_kind, opentelemetry::trace::SpanKind::Client);
    assert_eq!(upstream.status, opentelemetry::trace::Status::Ok);
    assert_eq!(attr(upstream, "outcome").unwrap().as_str(), "success");
    assert_eq!(attr(upstream, "grpc_status").unwrap().as_str(), "0");
    assert_eq!(upstream.span_context.trace_id(), trace);
    assert_eq!(
        &outgoing[36..52],
        upstream.span_context.span_id().to_string()
    );
    assert_eq!(&outgoing[3..35], trace.to_string());
    assert_eq!(attr(rpc, "outcome").unwrap().as_str(), "success");
    for milestone in [
        "first_input",
        "input_eof",
        "dispatch",
        "first_output",
        "completion",
    ] {
        assert!(
            rpc.events.iter().any(|e| e.name == milestone),
            "{method}: missing {milestone}"
        );
    }
    if method.contains("Recognize") {
        let queue = spans
            .iter()
            .find(|s| {
                s.name == "whispers.stt.queue" && s.parent_span_id == rpc.span_context.span_id()
            })
            .unwrap();
        assert_eq!(queue.status, opentelemetry::trace::Status::Ok);
        assert!(queue.end_time <= upstream.start_time);
    } else {
        assert!(
            !spans.iter().any(|s| s.name == "whispers.stt.queue"
                && s.parent_span_id == rpc.span_context.span_id())
        );
    }
}

async fn queued_server_deadline(endpoint: &str, parent: &str) -> tonic::Code {
    use prost::Message as _;

    let socket = tokio::net::TcpStream::connect(endpoint.trim_start_matches("http://"))
        .await
        .unwrap();
    let (mut client, connection) = h2::client::handshake(socket).await.unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    // Raw H2 sends the server budget without tonic's competing client watchdog.
    let request = tonic::codegen::http::Request::builder()
        .method("POST")
        .uri(format!(
            "{endpoint}/google.cloud.speech.v2.Speech/Recognize"
        ))
        .header("content-type", "application/grpc")
        .header("traceparent", parent)
        .header("grpc-timeout", "150m")
        .header("x-request-id", SECRET)
        .header("authorization", SECRET)
        .body(())
        .unwrap();
    let (response, mut upload) = client.send_request(request, false).unwrap();
    let bytes = stt_request(SECRET.as_bytes()).encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(&bytes);
    upload.send_data(bytes::Bytes::from(frame), true).unwrap();
    let response = response.await.unwrap();
    let header_status = tonic::Status::from_header_map(response.headers());
    let mut body = response.into_body();
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
    }
    let trailers = body.trailers().await.unwrap();
    let status = trailers
        .as_ref()
        .and_then(tonic::Status::from_header_map)
        .or(header_status)
        .expect("server terminal gRPC status");
    drop(upload);
    driver.abort();
    let _ = driver.await;
    status.code()
}

fn metric_value(
    provider: &opentelemetry_sdk::metrics::SdkMeterProvider,
    exporter: &opentelemetry_sdk::metrics::InMemoryMetricExporter,
    name: &str,
) -> i64 {
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    provider.force_flush().unwrap();
    let metrics = exporter.get_finished_metrics().unwrap();
    metrics
        .last()
        .into_iter()
        .flat_map(|r| r.scope_metrics())
        .flat_map(|s| s.metrics())
        .filter(|m| m.name() == name)
        .map(|m| match m.data() {
            AggregatedMetrics::I64(MetricData::Sum(sum)) => {
                sum.data_points().map(|p| p.value()).sum::<i64>()
            }
            _ => panic!("wrong metric type"),
        })
        .sum()
}

fn metric_labels(
    provider: &opentelemetry_sdk::metrics::SdkMeterProvider,
    exporter: &opentelemetry_sdk::metrics::InMemoryMetricExporter,
    name: &str,
) -> Vec<Vec<opentelemetry::KeyValue>> {
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    provider.force_flush().unwrap();
    let metrics = exporter.get_finished_metrics().unwrap();
    metrics
        .last()
        .into_iter()
        .flat_map(|r| r.scope_metrics())
        .flat_map(|s| s.metrics())
        .filter(|m| m.name() == name)
        .flat_map(|m| match m.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|p| p.attributes().cloned().collect())
                .collect::<Vec<_>>(),
            AggregatedMetrics::I64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|p| p.attributes().cloned().collect())
                .collect(),
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|p| p.attributes().cloned().collect())
                .collect(),
            _ => panic!("wrong metric type for {name}"),
        })
        .collect()
}

fn label<'a>(
    labels: &'a [opentelemetry::KeyValue],
    name: &str,
) -> Option<&'a opentelemetry::Value> {
    labels
        .iter()
        .find(|a| a.key.as_str() == name)
        .map(|a| &a.value)
}

#[tokio::test]
async fn exported_wire_graph_lifetimes_parent_isolation_and_privacy() {
    let metric_exporter = opentelemetry_sdk::metrics::InMemoryMetricExporter::default();
    let meter = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
        .with_reader(
            opentelemetry_sdk::metrics::PeriodicReader::builder(metric_exporter.clone()).build(),
        )
        .build();
    opentelemetry::global::set_meter_provider(meter.clone());
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry().with(
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("router-graph"))
            .with_filter(filter_fn(|m| {
                m.is_span()
                    && (m.target().starts_with("whispers_server")
                        || m.target() == "telemetry_graph")
            })),
    );
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let fixture_stt = RunningFixture::start(Kind::Stt).await.unwrap();
    let fixture_tts = RunningFixture::start(Kind::Tts).await.unwrap();
    let mut config = Config::from_yaml(include_str!("../../../config/local.yaml")).unwrap();
    config
        .routes
        .stt
        .insert(support::STT_MODEL.into(), fixture_stt.endpoint.clone());
    config
        .routes
        .tts
        .insert(support::TTS_MODEL.into(), fixture_tts.endpoint.clone());
    config.limits.default_timeout_ms = 5000;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (stop_tx, stop_rx) = oneshot::channel();
    let server = tokio::spawn(
        async move {
            runtime::serve(listener, config, async {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
        }
        .with_current_subscriber(),
    );
    let mut speech = stt::speech_client::SpeechClient::connect(endpoint.clone())
        .await
        .unwrap();
    let mut voice = tts::text_to_speech_client::TextToSpeechClient::connect(endpoint.clone())
        .await
        .unwrap();
    let kuri = tracing::info_span!("kuri.speech");
    let context = kuri.context();
    let sc = context.span().span_context().clone();
    let incoming = format!("00-{}-{}-01", sc.trace_id(), sc.span_id());

    speech
        .recognize(metadata(stt_request(SECRET.as_bytes()), &incoming))
        .await
        .unwrap();
    voice
        .synthesize_speech(metadata(tts_request(), &incoming))
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(4);
    tx.send(stt_config()).await.unwrap();
    tx.send(stt::StreamingRecognizeRequest {
        streaming_request: Some(stt::streaming_recognize_request::StreamingRequest::Audio(
            SECRET.as_bytes().into(),
        )),
        ..Default::default()
    })
    .await
    .unwrap();
    let mut output = speech
        .streaming_recognize(metadata(ReceiverStream::new(rx), &incoming))
        .await
        .unwrap()
        .into_inner();
    assert!(output.message().await.unwrap().is_some());
    let spans = exporter.get_finished_spans().unwrap();
    assert!(!spans.iter().any(|s| s.name == "whispers.rpc"
        && attr(s, "rpc.method").is_some_and(|v| v.as_str() == "StreamingRecognize")));
    assert!(!spans.iter().any(|s| {
        s.name == "whispers.upstream"
            && s.span_context.trace_id() == sc.trace_id()
            && spans
                .iter()
                .all(|r| r.span_context.span_id() != s.parent_span_id)
    }));
    drop(tx);
    while output.message().await.unwrap().is_some() {}
    let config = tts::StreamingSynthesizeRequest {
        streaming_request: Some(
            tts::streaming_synthesize_request::StreamingRequest::StreamingConfig(
                tts::StreamingSynthesizeConfig {
                    voice: tts_request().voice,
                    ..Default::default()
                },
            ),
        ),
    };
    let input = tts::StreamingSynthesizeRequest {
        streaming_request: Some(tts::streaming_synthesize_request::StreamingRequest::Input(
            tts::StreamingSynthesisInput {
                input_source: Some(tts::streaming_synthesis_input::InputSource::Text(
                    SECRET.into(),
                )),
                ..Default::default()
            },
        )),
    };
    let mut output = voice
        .streaming_synthesize(metadata(tokio_stream::iter([config, input]), &incoming))
        .await
        .unwrap()
        .into_inner();
    while output.message().await.unwrap().is_some() {}
    until(|| {
        exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .filter(|s| s.name == "whispers.rpc")
            .count()
            == 4
    })
    .await;
    let spans = exporter.get_finished_spans().unwrap();
    let stt_observations = fixture_stt.stats.observations.lock().unwrap().clone();
    let tts_observations = fixture_tts.stats.observations.lock().unwrap().clone();
    for (method, outgoing) in [
        ("Recognize", &stt_observations[0]),
        ("StreamingRecognize", &stt_observations[1]),
        ("SynthesizeSpeech", &tts_observations[0]),
        ("StreamingSynthesize", &tts_observations[1]),
    ] {
        assert_graph(
            &spans,
            method,
            sc.trace_id(),
            sc.span_id(),
            outgoing.traceparent.as_deref().unwrap(),
        );
    }
    assert!(!format!("{spans:?}").contains(SECRET));

    // Invalid, duplicate and missing parents must not inherit even a live ambient span.
    for variant in 0..3 {
        let ambient = tracing::info_span!("ambient");
        let ambient_id = ambient.context().span().span_context().trace_id();
        let before = exporter.get_finished_spans().unwrap().len();
        let mut request = Request::new(stt_request(SECRET.as_bytes()));
        if variant == 0 {
            request
                .metadata_mut()
                .insert("traceparent", "malformed".parse().unwrap());
        }
        if variant == 1 {
            request
                .metadata_mut()
                .append("traceparent", incoming.parse().unwrap());
            request
                .metadata_mut()
                .append("traceparent", incoming.parse().unwrap());
        }
        speech.recognize(request).instrument(ambient).await.unwrap();
        until(|| {
            exporter.get_finished_spans().unwrap()[before..]
                .iter()
                .any(|s| s.name == "whispers.rpc")
        })
        .await;
        let spans = exporter.get_finished_spans().unwrap();
        let root = spans[before..]
            .iter()
            .find(|s| s.name == "whispers.rpc")
            .unwrap();
        assert_eq!(root.parent_span_id, opentelemetry::trace::SpanId::INVALID);
        assert_ne!(root.span_context.trace_id(), ambient_id);
        assert_ne!(root.span_context.trace_id(), sc.trace_id());
    }
    let unsampled = incoming[..incoming.len() - 2].to_owned() + "00";
    let before = exporter.get_finished_spans().unwrap().len();
    speech
        .recognize(metadata(stt_request(SECRET.as_bytes()), &unsampled))
        .await
        .unwrap();
    until(|| {
        fixture_stt
            .stats
            .active
            .load(std::sync::atomic::Ordering::SeqCst)
            == 0
    })
    .await;
    tokio::task::yield_now().await;
    assert_eq!(exporter.get_finished_spans().unwrap().len(), before);
    assert!(
        fixture_stt
            .stats
            .observations
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .traceparent
            .as_ref()
            .unwrap()
            .ends_with("-00")
    );

    let rejected_parent = "00-dddddddddddddddddddddddddddddddd-1234567890abcdef-01";
    let mut rejected = metadata(stt_request(SECRET.as_bytes()), rejected_parent);
    rejected
        .metadata_mut()
        .insert("grpc-timeout", "bad".parse().unwrap());
    assert_eq!(
        speech.recognize(rejected).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    let rejected_trace = opentelemetry::trace::TraceId::from_hex(&rejected_parent[3..35]).unwrap();
    until(|| {
        exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .any(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == rejected_trace)
    })
    .await;
    let spans = exporter.get_finished_spans().unwrap();
    let rejected = spans
        .iter()
        .find(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == rejected_trace)
        .unwrap();
    assert_eq!(
        attr(rejected, "failure_stage").unwrap().as_str(),
        "admission"
    );
    assert_eq!(attr(rejected, "grpc_status").unwrap().as_str(), "3");
    assert_eq!(rejected.parent_span_id.to_string(), "1234567890abcdef");
    assert!(
        !spans
            .iter()
            .any(|s| s.name == "whispers.upstream" && s.span_context.trace_id() == rejected_trace)
    );

    // Open TTS upload: neither server nor backend spans end at response headers.
    let tts_parent = "00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-1234567890abcdef-01";
    let tts_trace = opentelemetry::trace::TraceId::from_hex(&tts_parent[3..35]).unwrap();
    let (tts_tx, tts_rx) = mpsc::channel(4);
    tts_tx
        .send(tts::StreamingSynthesizeRequest {
            streaming_request: Some(
                tts::streaming_synthesize_request::StreamingRequest::StreamingConfig(
                    tts::StreamingSynthesizeConfig {
                        voice: tts_request().voice,
                        ..Default::default()
                    },
                ),
            ),
        })
        .await
        .unwrap();
    tts_tx
        .send(tts::StreamingSynthesizeRequest {
            streaming_request: Some(tts::streaming_synthesize_request::StreamingRequest::Input(
                tts::StreamingSynthesisInput {
                    input_source: Some(tts::streaming_synthesis_input::InputSource::Text(
                        SECRET.into(),
                    )),
                    ..Default::default()
                },
            )),
        })
        .await
        .unwrap();
    let mut tts_output = voice
        .streaming_synthesize(metadata(ReceiverStream::new(tts_rx), tts_parent))
        .await
        .unwrap()
        .into_inner();
    assert!(tts_output.message().await.unwrap().is_some());
    assert!(
        !exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .any(|s| s.span_context.trace_id() == tts_trace)
    );
    assert_eq!(
        metric_value(&meter, &metric_exporter, "rpc.backend.active"),
        1
    );
    drop(tts_output);
    drop(tts_tx);
    until(|| {
        exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .any(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == tts_trace)
    })
    .await;
    let spans = exporter.get_finished_spans().unwrap();
    let rpc = spans
        .iter()
        .find(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == tts_trace)
        .unwrap();
    assert_eq!(attr(rpc, "outcome").unwrap().as_str(), "cancelled");
    let upstream = spans
        .iter()
        .find(|s| s.name == "whispers.upstream" && s.span_context.trace_id() == tts_trace)
        .unwrap();
    assert_eq!(attr(upstream, "outcome").unwrap().as_str(), "cancelled");
    assert_eq!(
        upstream.status,
        opentelemetry::trace::Status::error("cancelled")
    );
    assert!(
        attr(upstream, "grpc_status").is_none(),
        "downstream cancellation is not an observed backend status"
    );
    assert_eq!(
        metric_value(&meter, &metric_exporter, "rpc.backend.active"),
        0
    );
    assert_eq!(
        spans
            .iter()
            .filter(|s| s.name == "whispers.upstream" && s.span_context.trace_id() == tts_trace)
            .count(),
        1
    );

    // A first output is a barrier proving the STT slot is held by this open upload.
    let (hold_tx, hold_rx) = mpsc::channel(4);
    hold_tx.send(stt_config()).await.unwrap();
    hold_tx
        .send(stt::StreamingRecognizeRequest {
            streaming_request: Some(stt::streaming_recognize_request::StreamingRequest::Audio(
                b"hold".to_vec(),
            )),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut held_output = speech
        .streaming_recognize(metadata(ReceiverStream::new(hold_rx), &incoming))
        .await
        .unwrap()
        .into_inner();
    assert!(held_output.message().await.unwrap().is_some());
    let observed = fixture_stt.stats.observations.lock().unwrap().len();
    for (index, deadline) in [false, true].into_iter().enumerate() {
        let queued_parent = format!("00-{:032x}-1234567890abcdef-01", index + 100);
        let queued_trace = opentelemetry::trace::TraceId::from_hex(&queued_parent[3..35]).unwrap();
        let task = if deadline {
            let endpoint = endpoint.clone();
            let parent = queued_parent.clone();
            tokio::spawn(
                async move { queued_server_deadline(&endpoint, &parent).await }
                    .with_current_subscriber(),
            )
        } else {
            let mut queued_client = speech.clone();
            let request = metadata(stt_request(SECRET.as_bytes()), &queued_parent);
            tokio::spawn(
                async move {
                    queued_client
                        .recognize(request)
                        .await
                        .map(|_| tonic::Code::Ok)
                        .unwrap_or_else(|status| status.code())
                }
                .with_current_subscriber(),
            )
        };
        until(|| metric_value(&meter, &metric_exporter, "rpc.queue.depth") == 1).await;
        assert_eq!(
            metric_value(&meter, &metric_exporter, "rpc.backend.active"),
            1
        );
        assert_eq!(
            fixture_stt.stats.observations.lock().unwrap().len(),
            observed
        );
        assert!(!exporter.get_finished_spans().unwrap().iter().any(|s| s.name == "whispers.upstream" && s.span_context.trace_id() == queued_trace));
        if deadline {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(3), task)
                    .await
                    .unwrap()
                    .unwrap(),
                tonic::Code::DeadlineExceeded
            );
        } else {
            task.abort();
            let _ = task.await;
        }
        until(|| {
            exporter
                .get_finished_spans()
                .unwrap()
                .iter()
                .any(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == queued_trace)
        })
        .await;
        let spans = exporter.get_finished_spans().unwrap();
        let rpc = spans
            .iter()
            .find(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == queued_trace)
            .unwrap();
        assert_eq!(
            attr(rpc, "outcome").unwrap().as_str(),
            if deadline { "deadline" } else { "cancelled" }
        );
        assert_eq!(
            attr(rpc, "grpc_status").unwrap().as_str(),
            if deadline { "4" } else { "1" }
        );
        assert_eq!(attr(rpc, "failure_stage").unwrap().as_str(), "queue");
        let queue = spans
            .iter()
            .find(|s| {
                s.name == "whispers.stt.queue" && s.parent_span_id == rpc.span_context.span_id()
            })
            .unwrap();
        let expected = if deadline { "deadline" } else { "cancelled" };
        assert_eq!(attr(queue, "outcome").unwrap().as_str(), expected);
        assert_eq!(queue.status, opentelemetry::trace::Status::error(expected));
        assert!(!spans.iter().any(|s| s.name == "whispers.upstream" && s.span_context.trace_id() == queued_trace));
        assert_eq!(metric_value(&meter, &metric_exporter, "rpc.queue.depth"), 0);
    }
    drop(held_output);
    drop(hold_tx);
    until(|| metric_value(&meter, &metric_exporter, "rpc.active") == 0).await;

    for deadline in [false, true] {
        // Zero response window separates completed unary inference from downstream drain.
        let socket = tokio::net::TcpStream::connect(endpoint.trim_start_matches("http://"))
            .await
            .unwrap();
        let (mut raw, mut connection) = h2::client::Builder::new()
            .initial_window_size(0)
            .handshake::<_, bytes::Bytes>(socket)
            .await
            .unwrap();
        let (resume_tx, resume_rx) = oneshot::channel();
        let driver = tokio::spawn(async move {
            tokio::select! { _ = &mut connection => return, _ = resume_rx => connection.set_initial_window_size(1_048_576).unwrap() }
            let _ = connection.await;
        });
        let drain_parent = if deadline {
            "00-cccccccccccccccccccccccccccccccc-1234567890abcdef-01"
        } else {
            "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1234567890abcdef-01"
        };
        let request = tonic::codegen::http::Request::builder()
            .method("POST")
            .uri(format!(
                "{endpoint}/google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech"
            ))
            .header("content-type", "application/grpc")
            .header("traceparent", drain_parent)
            .header("grpc-timeout", if deadline { "100m" } else { "5000m" })
            .body(())
            .unwrap();
        let (response, mut upload) = raw.send_request(request, false).unwrap();
        let mut request = tts_request();
        request.input.as_mut().unwrap().input_source =
            Some(tts::synthesis_input::InputSource::Text("x".repeat(20_000)));
        use prost::Message as _;
        let bytes = request.encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        frame.extend_from_slice(&bytes);
        upload.send_data(frame.into(), true).unwrap();
        let response = response.await.unwrap();
        let trace = opentelemetry::trace::TraceId::from_hex(&drain_parent[3..35]).unwrap();
        until(|| {
            exporter
                .get_finished_spans()
                .unwrap()
                .iter()
                .any(|s| s.name == "whispers.upstream" && s.span_context.trace_id() == trace)
        })
        .await;
        assert!(
            !exporter
                .get_finished_spans()
                .unwrap()
                .iter()
                .any(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == trace)
        );
        if deadline {
            until(|| {
                exporter
                    .get_finished_spans()
                    .unwrap()
                    .iter()
                    .any(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == trace)
            })
            .await;
            let spans = exporter.get_finished_spans().unwrap();
            let rpc = spans
                .iter()
                .find(|s| s.name == "whispers.rpc" && s.span_context.trace_id() == trace)
                .unwrap();
            assert_eq!(attr(rpc, "outcome").unwrap().as_str(), "deadline");
            assert_eq!(attr(rpc, "failure_stage").unwrap().as_str(), "downstream");
            let upstream = spans
                .iter()
                .find(|s| s.name == "whispers.upstream" && s.span_context.trace_id() == trace)
                .unwrap();
            assert!(upstream.end_time < rpc.end_time);
            assert_eq!(metric_value(&meter, &metric_exporter, "rpc.active"), 0);
        } else {
            assert_eq!(metric_value(&meter, &metric_exporter, "rpc.active"), 1);
        }
        assert_eq!(
            metric_value(&meter, &metric_exporter, "rpc.backend.active"),
            0
        );
        resume_tx.send(()).unwrap();
        let mut body = response.into_body();
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            body.flow_control().release_capacity(data.len()).unwrap();
        }
        let trailers = body.trailers().await.unwrap().unwrap();
        assert_eq!(
            tonic::Status::from_header_map(&trailers).unwrap().code(),
            if deadline {
                tonic::Code::DeadlineExceeded
            } else {
                tonic::Code::Ok
            }
        );
        until(|| metric_value(&meter, &metric_exporter, "rpc.active") == 0).await;
        driver.abort();
        let _ = driver.await;
    }

    speech
        .recognize(metadata(stt_request(support::FAIL), &incoming))
        .await
        .unwrap_err();
    until(|| {
        exporter.get_finished_spans().unwrap().iter().any(|s| {
            s.name == "whispers.rpc" && attr(s, "outcome").is_some_and(|v| v.as_str() == "failure")
        })
    })
    .await;
    let spans = exporter.get_finished_spans().unwrap();
    let failed_upstream = spans
        .iter()
        .find(|s| {
            s.name == "whispers.upstream"
                && attr(s, "grpc_status").is_some_and(|v| v.as_str() == "14")
        })
        .unwrap();
    assert_eq!(
        attr(failed_upstream, "outcome").unwrap().as_str(),
        "failure"
    );
    assert_eq!(
        failed_upstream.status,
        opentelemetry::trace::Status::error("failure")
    );
    let exported = format!("{spans:?}");
    for forbidden in [
        SECRET,
        "deliberate fixture failure",
        "fixture-status-details",
        "fixture:final",
        "NOT-AUDIO",
        "http://127.0.0.1",
    ] {
        assert!(!exported.contains(forbidden), "exported {forbidden}");
    }
    drop(kuri);
    drop(speech);
    drop(voice);
    stop_tx.send(()).unwrap();
    server.await.unwrap();
    assert_eq!(metric_value(&meter, &metric_exporter, "rpc.active"), 0);
    assert_eq!(metric_value(&meter, &metric_exporter, "rpc.queue.depth"), 0);
    assert_eq!(
        metric_value(&meter, &metric_exporter, "rpc.backend.active"),
        0
    );
    for name in [
        "rpc.completed",
        "rpc.duration",
        "rpc.queue.wait",
        "rpc.backend.duration",
        "rpc.downstream.drain",
    ] {
        let points = metric_labels(&meter, &metric_exporter, name);
        assert!(!points.is_empty(), "missing {name}");
        for labels in &points {
            assert!(label(labels, "rpc.method").is_some());
            let outcome = label(labels, "outcome").unwrap().as_str();
            assert!(matches!(
                outcome.as_ref(),
                "success" | "failure" | "cancelled" | "deadline" | "invalid" | "incomplete"
            ));
            if let Some(status) = label(labels, "grpc_status") {
                assert!(matches!(status, opentelemetry::Value::I64(0..=16)));
            } else {
                assert!(matches!(name, "rpc.queue.wait" | "rpc.backend.duration"));
                assert!(matches!(
                    outcome.as_ref(),
                    "cancelled" | "deadline" | "incomplete"
                ));
            }
            assert!(labels.iter().all(|a| matches!(
                a.key.as_str(),
                "rpc.method" | "route" | "rpc.status" | "outcome" | "grpc_status"
            )));
        }
        for expected in ["success", "cancelled"] {
            assert!(
                points
                    .iter()
                    .any(|p| label(p, "outcome").is_some_and(|v| v.as_str() == expected)),
                "{name} missing {expected}"
            );
        }
        if name == "rpc.backend.duration" {
            assert!(points.iter().any(|p| {
                label(p, "outcome").is_some_and(|v| v.as_str() == "cancelled")
                    && label(p, "grpc_status").is_none()
            }));
            assert!(points.iter().any(|p| {
                label(p, "outcome").is_some_and(|v| v.as_str() == "failure")
                    && label(p, "grpc_status") == Some(&opentelemetry::Value::I64(14))
            }));
        } else {
            assert!(
                points
                    .iter()
                    .any(|p| label(p, "outcome").is_some_and(|v| v.as_str() == "deadline")),
                "{name} missing deadline"
            );
        }
    }
    for labels in metric_labels(&meter, &metric_exporter, "rpc.backend.active") {
        assert!(
            labels
                .iter()
                .all(|a| matches!(a.key.as_str(), "rpc.method" | "route"))
        );
    }
    {
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        let snapshots = metric_exporter.get_finished_metrics().unwrap();
        let mut series = 0;
        for metric in snapshots
            .last()
            .unwrap()
            .scope_metrics()
            .flat_map(|s| s.metrics())
            .filter(|m| m.name() == "rpc.backend.active")
        {
            let AggregatedMetrics::I64(MetricData::Sum(sum)) = metric.data() else {
                panic!("wrong backend active type")
            };
            for point in sum.data_points() {
                series += 1;
                assert_eq!(point.value(), 0, "backend active series did not balance");
            }
        }
        assert!(series >= 4, "expected separate method/route active series");
    }
    let metrics = format!("{:?}", metric_exporter.get_finished_metrics().unwrap());
    assert!(!metrics.contains(SECRET));
    assert!(!metrics.contains("http://127.0.0.1"));
    meter.shutdown().unwrap();
}
