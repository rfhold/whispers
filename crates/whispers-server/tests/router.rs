mod support;

use prost::Message;

use std::{sync::atomic::Ordering, time::Duration};
use support::{Kind, RunningFixture};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request};
use tracing::instrument::WithSubscriber;
use whispers_proto::{stt, tts};
use whispers_server::{config::Config, runtime};

struct RunningRouter {
    endpoint: String,
    task: JoinHandle<()>,
    stop: Option<oneshot::Sender<()>>,
}
impl RunningRouter {
    async fn start(stt: &str, tts: &str, timeout: u64, concurrency: usize) -> Self {
        let mut config = Config::from_yaml(include_str!("../../../config/local.yaml")).unwrap();
        config
            .routes
            .stt
            .insert(support::STT_MODEL.into(), stt.into());
        config
            .routes
            .tts
            .insert(support::TTS_MODEL.into(), tts.into());
        config.routes.stt.insert("alias-stt".into(), stt.into());
        config.limits.default_timeout_ms = timeout;
        config.limits.max_concurrent_calls = concurrency;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = oneshot::channel();
        let task = tokio::spawn(
            async move {
                runtime::serve(listener, config, async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
            }
            .with_current_subscriber(),
        );
        Self {
            endpoint,
            task,
            stop: Some(tx),
        }
    }
}
impl Drop for RunningRouter {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.task.abort();
    }
}
fn unary(model: &str, bytes: &[u8]) -> stt::RecognizeRequest {
    stt::RecognizeRequest {
        config: Some(stt::RecognitionConfig {
            model: model.into(),
            ..Default::default()
        }),
        audio_source: Some(stt::recognize_request::AudioSource::Content(bytes.into())),
        ..Default::default()
    }
}
fn config_frame() -> stt::StreamingRecognizeRequest {
    stt::StreamingRecognizeRequest {
        streaming_request: Some(
            stt::streaming_recognize_request::StreamingRequest::StreamingConfig(
                stt::StreamingRecognitionConfig {
                    config: Some(stt::RecognitionConfig {
                        model: support::STT_MODEL.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}
fn audio_frame(bytes: &[u8]) -> stt::StreamingRecognizeRequest {
    stt::StreamingRecognizeRequest {
        streaming_request: Some(stt::streaming_recognize_request::StreamingRequest::Audio(
            bytes.into(),
        )),
        ..Default::default()
    }
}
async fn idle(stats: &support::Stats) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while stats.active.load(Ordering::SeqCst) != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn pcm_config(model: &str) -> stt::RecognitionConfig {
    stt::RecognitionConfig {
        model: model.into(),
        decoding_config: Some(
            stt::recognition_config::DecodingConfig::ExplicitDecodingConfig(
                stt::ExplicitDecodingConfig {
                    encoding: stt::explicit_decoding_config::AudioEncoding::Linear16 as i32,
                    sample_rate_hertz: 24_000,
                    audio_channel_count: 1,
                },
            ),
        ),
        ..Default::default()
    }
}

fn pcm_frame(model: &str) -> stt::StreamingRecognizeRequest {
    stt::StreamingRecognizeRequest {
        streaming_request: Some(
            stt::streaming_recognize_request::StreamingRequest::StreamingConfig(
                stt::StreamingRecognitionConfig {
                    config: Some(pcm_config(model)),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

async fn active_stream(
    endpoint: &str,
) -> (
    mpsc::Sender<stt::StreamingRecognizeRequest>,
    tonic::Streaming<stt::StreamingRecognizeResponse>,
) {
    let mut client = stt::speech_client::SpeechClient::connect(endpoint.to_owned())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(4);
    tx.send(config_frame()).await.unwrap();
    tx.send(audio_frame(b"active")).await.unwrap();
    let mut output = client
        .streaming_recognize(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    assert!(output.message().await.unwrap().is_some());
    (tx, output)
}

async fn drain(mut output: tonic::Streaming<stt::StreamingRecognizeResponse>) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while output.message().await.unwrap().is_some() {}
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn queued_stream_estimates_update_and_short_unary_overtakes_across_aliases() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 64).await;
    let (active_tx, active_output) = active_stream(&router.endpoint).await;
    let mut streaming = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(4);
    tx.send(pcm_frame("alias-stt")).await.unwrap();
    tx.send(audio_frame(&[1; 48])).await.unwrap();
    let long =
        tokio::spawn(async move { streaming.streaming_recognize(ReceiverStream::new(rx)).await });
    tokio::time::sleep(Duration::from_millis(40)).await;
    let mut unary_client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let mut request = unary(support::STT_MODEL, &[2; 480]);
    request.config = Some(pcm_config(support::STT_MODEL));
    let short = tokio::spawn(async move { unary_client.recognize(request).await });
    // The stream was initially shorter; new observed audio must change its queued priority.
    tx.send(audio_frame(&vec![3; 48_000])).await.unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(fixture.stats.observations.lock().unwrap().len(), 1);
    assert!(!long.is_finished());
    assert!(!short.is_finished());
    drop(active_tx);
    drain(active_output).await;
    tokio::time::timeout(Duration::from_secs(2), short)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut output = tokio::time::timeout(Duration::from_secs(2), long)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    assert!(output.message().await.unwrap().is_some());
    // Upload remains open: selection must not require its eventual total or half-close.
    tx.send(audio_frame(b"after-selection")).await.unwrap();
    drop(tx);
    drain(output).await;
}

#[tokio::test]
async fn short_open_stream_overtakes_long_unary_without_preempting_active_call() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 64).await;
    let (active_tx, active_output) = active_stream(&router.endpoint).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let mut request = unary(support::STT_MODEL, &vec![1; 48_000]);
    request.config = Some(pcm_config(support::STT_MODEL));
    let long = tokio::spawn(async move { client.recognize(request).await });
    tokio::time::sleep(Duration::from_millis(40)).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(2);
    tx.send(pcm_frame("alias-stt")).await.unwrap();
    tx.send(audio_frame(&[2; 480])).await.unwrap();
    let short =
        tokio::spawn(async move { client.streaming_recognize(ReceiverStream::new(rx)).await });
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(fixture.stats.observations.lock().unwrap().len(), 1);
    drop(active_tx);
    drain(active_output).await;
    let mut output = tokio::time::timeout(Duration::from_secs(2), short)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    assert!(output.message().await.unwrap().is_some());
    assert!(
        !long.is_finished(),
        "active short stream retains the endpoint slot"
    );
    drop(tx);
    drain(output).await;
    tokio::time::timeout(Duration::from_secs(2), long)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn queued_expiry_and_cancellation_release_capacity_without_backend_dispatch() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 3).await;
    let (active_tx, active_output) = active_stream(&router.endpoint).await;
    let (mut raw, connection) = raw_client(&router.endpoint, 65_535).await;
    let (expired, mut expired_input) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/Recognize",
                "200m",
            ),
            false,
        )
        .unwrap();
    expired_input
        .send_data(
            wire_frame(unary(support::STT_MODEL, b"expire")).into(),
            true,
        )
        .unwrap();
    let (cancelled, mut cancelled_input) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/StreamingRecognize",
                "5S",
            ),
            false,
        )
        .unwrap();
    cancelled_input
        .send_data(wire_frame(pcm_frame("alias-stt")).into(), false)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    assert_eq!(
        client
            .recognize(unary(support::STT_MODEL, b"over-cap"))
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    cancelled_input.send_reset(h2::Reason::CANCEL);
    drop(cancelled);
    assert_eq!(raw_status(expired).await, Code::DeadlineExceeded);
    assert_eq!(fixture.stats.observations.lock().unwrap().len(), 1);
    drop(active_tx);
    drain(active_output).await;
    tokio::time::timeout(
        Duration::from_secs(2),
        client.recognize(unary(support::STT_MODEL, b"after")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(fixture.stats.observations.lock().unwrap().len(), 2);
    connection.abort();
}

#[tokio::test]
async fn queued_stream_lookahead_applies_http2_backpressure() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 64).await;
    let (active_tx, active_output) = active_stream(&router.endpoint).await;
    let (mut raw, connection) = raw_client(&router.endpoint, 65_535).await;
    let (response, mut input) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/StreamingRecognize",
                "5S",
            ),
            false,
        )
        .unwrap();
    input
        .send_data(wire_frame(pcm_frame("alias-stt")).into(), false)
        .unwrap();
    let mut sent = 0;
    let result = tokio::time::timeout(Duration::from_millis(200), async {
        for _ in 0..200 {
            let mut frame = bytes::Bytes::from(wire_frame(audio_frame(&vec![1; 20_000])));
            while !frame.is_empty() {
                input.reserve_capacity(frame.len());
                let capacity = std::future::poll_fn(|cx| input.poll_capacity(cx))
                    .await
                    .unwrap()
                    .unwrap();
                if capacity == 0 {
                    continue;
                }
                let count = capacity.min(frame.len());
                input.send_data(frame.split_to(count), false).unwrap();
                sent += count;
            }
        }
    })
    .await;
    assert!(
        result.is_err(),
        "queued upload must stop advancing at bounded lookahead"
    );
    assert!(
        sent < 2_000_000,
        "unexpected queued buffering: {sent} bytes"
    );
    assert_eq!(fixture.stats.observations.lock().unwrap().len(), 1);
    input.send_reset(h2::Reason::CANCEL);
    drop(response);
    drop(active_tx);
    drain(active_output).await;
    connection.abort();
}

#[tokio::test]
async fn four_rpcs_are_incremental_and_preserve_halfclose_outputs_and_trailers() {
    let stt = RunningFixture::start(Kind::Stt).await.unwrap();
    let tts = RunningFixture::start(Kind::Tts).await.unwrap();
    let router = RunningRouter::start(&stt.endpoint, &tts.endpoint, 5000, 64).await;
    support::smoke(&router.endpoint).await.unwrap();
    runtime::health(router.endpoint.clone()).await.unwrap();
}

#[tokio::test]
async fn selection_status_details_metadata_and_unimplemented_are_preserved() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 64).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    assert_eq!(
        client.recognize(unary("", b"x")).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(
        client
            .recognize(unary("unknown", b"x"))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let failure = client
        .recognize(unary(support::STT_MODEL, support::FAIL))
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::Unavailable);
    assert_eq!(failure.details(), support::ERROR_DETAILS);
    assert_eq!(
        failure.metadata().get("x-backend-id").unwrap(),
        support::BACKEND_ID
    );
    assert_eq!(
        client
            .get_config(stt::GetConfigRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    let mut tts = tts::text_to_speech_client::TextToSpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    assert_eq!(
        tts.list_voices(tts::ListVoicesRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(fixture.stats.observations.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn stream_framing_and_backend_failure_are_not_silent_eof() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 64).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    for frames in [
        vec![],
        vec![audio_frame(b"x")],
        vec![config_frame(), config_frame()],
        vec![config_frame(), audio_frame(support::FAIL)],
    ] {
        let expected = if frames.last().is_some_and(|f| matches!(&f.streaming_request, Some(stt::streaming_recognize_request::StreamingRequest::Audio(bytes)) if bytes == support::FAIL)) { Code::Unavailable } else { Code::InvalidArgument };
        match client.streaming_recognize(tokio_stream::iter(frames)).await {
            Err(status) => assert_eq!(status.code(), expected),
            Ok(response) => {
                let status = response.into_inner().message().await.unwrap_err();
                assert_eq!(status.code(), expected);
                if expected == Code::Unavailable {
                    assert_eq!(status.details(), support::ERROR_DETAILS);
                }
            }
        }
    }
}

#[tokio::test]
async fn deadline_covers_first_frame_unary_and_entire_stream() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 150, 64).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let status = client
        .recognize(unary(support::STT_MODEL, support::WAIT))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::DeadlineExceeded);
    let (_tx, rx) = mpsc::channel::<stt::StreamingRecognizeRequest>(1);
    assert_eq!(
        client
            .streaming_recognize(ReceiverStream::new(rx))
            .await
            .unwrap_err()
            .code(),
        Code::DeadlineExceeded
    );
    let (tx, rx) = mpsc::channel(2);
    tx.send(config_frame()).await.unwrap();
    tx.send(audio_frame(b"first")).await.unwrap();
    let mut output = client
        .streaming_recognize(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    assert!(output.message().await.unwrap().is_some());
    assert_eq!(
        output.message().await.unwrap_err().code(),
        Code::DeadlineExceeded
    );
    drop(tx);
    idle(&fixture.stats).await;
}

#[tokio::test]
async fn output_drop_cancels_upstream_and_releases_global_permit() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 1).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(2);
    tx.send(config_frame()).await.unwrap();
    tx.send(audio_frame(b"first")).await.unwrap();
    let mut output = client
        .streaming_recognize(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    assert!(output.message().await.unwrap().is_some());
    assert_eq!(
        client
            .recognize(unary(support::STT_MODEL, b"x"))
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    drop(output);
    drop(tx);
    idle(&fixture.stats).await;
    assert!(fixture.stats.cancelled.load(Ordering::SeqCst) > 0);
    client
        .recognize(unary(support::STT_MODEL, b"x"))
        .await
        .unwrap();
}

#[tokio::test]
async fn lazy_backend_outage_does_not_break_readiness() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unavailable = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let router = RunningRouter::start(&unavailable, &unavailable, 1000, 64).await;
    runtime::health(router.endpoint.clone()).await.unwrap();
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    assert_eq!(
        client
            .recognize(unary(support::STT_MODEL, b"x"))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
}

#[test]
fn strict_config_and_deadline_validation() {
    let yaml = include_str!("../../../config/local.yaml");
    Config::from_yaml(yaml).unwrap();
    assert!(Config::from_yaml(&format!("{yaml}\nunknown: true\n")).is_err());
    for endpoint in [
        "http://user:pass@host",
        "ftp://host",
        "http://host?q=x",
        "http://host/#fragment",
        "http://host/path",
    ] {
        let mut config = Config::from_yaml(yaml).unwrap();
        config.routes.stt.insert("bad".into(), endpoint.into());
        assert!(config.validate().is_err());
    }
    let mut config = Config::from_yaml(yaml).unwrap();
    config.limits.stream_buffer_capacity = 0;
    assert!(config.validate().is_err());
    for value in ["", "1", "-1S", "123456789S", "1x", "1.5S"] {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert("grpc-timeout", value.parse().unwrap());
        assert_eq!(
            whispers_server::application::deadline(&metadata, 1000)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
}

#[tokio::test]
async fn explicit_http2_cancel_while_backend_headers_are_delayed() {
    use prost::Message;
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_endpoint = format!("http://{}", backend.local_addr().unwrap());
    let (started_tx, started_rx) = oneshot::channel();
    let backend_task = tokio::spawn(async move {
        let (socket, _) = backend.accept().await.unwrap();
        let mut connection = h2::server::handshake(socket).await.unwrap();
        let (_, mut response) = connection.accept().await.unwrap().unwrap();
        started_tx.send(()).unwrap();
        let reset = std::future::poll_fn(|cx| response.poll_reset(cx));
        tokio::pin!(reset);
        loop {
            tokio::select! {
                reason = &mut reset => { assert_eq!(reason.unwrap(), h2::Reason::CANCEL); break; }
                _ = connection.accept() => {},
            }
        }
    });
    let router = RunningRouter::start(&backend_endpoint, &backend_endpoint, 5000, 64).await;
    let socket = tokio::net::TcpStream::connect(router.endpoint.trim_start_matches("http://"))
        .await
        .unwrap();
    let (mut client, connection) = h2::client::handshake(socket).await.unwrap();
    let connection_task = tokio::spawn(connection);
    let request = tonic::codegen::http::Request::builder()
        .method("POST")
        .uri(format!(
            "{}/google.cloud.speech.v2.Speech/StreamingRecognize",
            router.endpoint
        ))
        .header("content-type", "application/grpc")
        .body(())
        .unwrap();
    let (_response, mut body) = client.send_request(request, false).unwrap();
    let protobuf = config_frame().encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&(protobuf.len() as u32).to_be_bytes());
    frame.extend_from_slice(&protobuf);
    body.send_data(frame.into(), false).unwrap();
    tokio::time::timeout(Duration::from_secs(3), started_rx)
        .await
        .unwrap()
        .unwrap();
    body.send_reset(h2::Reason::CANCEL);
    tokio::time::timeout(Duration::from_secs(3), backend_task)
        .await
        .unwrap()
        .unwrap();
    connection_task.abort();
}

#[tokio::test]
async fn forced_shutdown_cleans_up_active_backend_stream_and_relay() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let mut config = Config::from_yaml(include_str!("../../../config/local.yaml")).unwrap();
    config
        .routes
        .stt
        .insert(support::STT_MODEL.into(), fixture.endpoint.clone());
    config.limits.shutdown_timeout_ms = 50;
    config.limits.default_timeout_ms = 5000;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (stop_tx, stop_rx) = oneshot::channel();
    let task = tokio::spawn(runtime::serve(listener, config, async {
        let _ = stop_rx.await;
    }));
    let mut client = stt::speech_client::SpeechClient::connect(endpoint)
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(2);
    tx.send(config_frame()).await.unwrap();
    tx.send(audio_frame(b"first")).await.unwrap();
    let mut output = client
        .streaming_recognize(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    assert!(output.message().await.unwrap().is_some());
    stop_tx.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("shutdown timed out")
    );
    idle(&fixture.stats).await;
    assert!(fixture.stats.cancelled.load(Ordering::SeqCst) > 0);
    drop(tx);
}

#[tokio::test]
async fn explicit_deadline_counts_time_spent_waiting_for_first_config() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 64).await;
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(2);
    let mut request = Request::new(ReceiverStream::new(rx));
    request.set_timeout(Duration::from_millis(250));
    let call = tokio::spawn(async move { client.streaming_recognize(request).await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    tx.send(config_frame()).await.unwrap();
    let mut output = call.await.unwrap().unwrap().into_inner();
    let started = tokio::time::Instant::now();
    assert_eq!(
        output.message().await.unwrap_err().code(),
        Code::DeadlineExceeded
    );
    assert!(started.elapsed() < Duration::from_millis(220));
    idle(&fixture.stats).await;
    drop(tx);
}

#[tokio::test]
async fn reflection_works_and_incoming_message_size_is_bounded() {
    let mut config = Config::from_yaml(include_str!("../../../config/local.yaml")).unwrap();
    config.limits.max_message_bytes = 1024;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (stop_tx, stop_rx) = oneshot::channel();
    let task = tokio::spawn(runtime::serve(listener, config, async {
        let _ = stop_rx.await;
    }));
    let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut reflection =
        tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient::new(channel);
    let response = reflection.server_reflection_info(tokio_stream::iter([tonic_reflection::pb::v1::ServerReflectionRequest {
        host: String::new(),
        message_request: Some(tonic_reflection::pb::v1::server_reflection_request::MessageRequest::ListServices(String::new())),
    }])).await.unwrap();
    let message = response.into_inner().message().await.unwrap().unwrap();
    let Some(
        tonic_reflection::pb::v1::server_reflection_response::MessageResponse::ListServicesResponse(
            services,
        ),
    ) = message.message_response
    else {
        panic!("expected reflected service list")
    };
    assert!(
        services
            .service
            .iter()
            .any(|service| service.name == "google.cloud.speech.v2.Speech")
    );
    let mut client = stt::speech_client::SpeechClient::connect(endpoint)
        .await
        .unwrap();
    assert_eq!(
        client
            .recognize(unary(support::STT_MODEL, &vec![0; 2048]))
            .await
            .unwrap_err()
            .code(),
        Code::OutOfRange
    );
    drop(client);
    drop(reflection);
    stop_tx.send(()).unwrap();
    task.await.unwrap().unwrap();
}

fn wire_frame(message: impl Message) -> Vec<u8> {
    let payload = message.encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

async fn raw_client(
    endpoint: &str,
    window: u32,
) -> (h2::client::SendRequest<bytes::Bytes>, JoinHandle<()>) {
    let socket = tokio::net::TcpStream::connect(endpoint.trim_start_matches("http://"))
        .await
        .unwrap();
    let (client, connection) = h2::client::Builder::new()
        .initial_window_size(window)
        .handshake(socket)
        .await
        .unwrap();
    (
        client,
        tokio::spawn(async move {
            let _ = connection.await;
        }),
    )
}

fn raw_request(endpoint: &str, path: &str, timeout: &str) -> tonic::codegen::http::Request<()> {
    tonic::codegen::http::Request::builder()
        .method("POST")
        .uri(format!("{endpoint}/{path}"))
        .header("content-type", "application/grpc")
        .header("grpc-timeout", timeout)
        .body(())
        .unwrap()
}

async fn raw_status(response: h2::client::ResponseFuture) -> Code {
    tokio::time::timeout(Duration::from_secs(2), async {
        let response = response.await.unwrap();
        if let Some(status) = tonic::Status::from_header_map(response.headers()) {
            assert!(
                response.body().is_end_stream(),
                "grpc-status on nonterminal HEADERS"
            );
            return status.code();
        }
        let mut body = response.into_body();
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            body.flow_control().release_capacity(data.len()).unwrap();
        }
        tonic::Status::from_header_map(&body.trailers().await.unwrap().unwrap())
            .unwrap()
            .code()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn raw_terminal_validation_malformed_unimplemented_and_unavailable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unavailable = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let router = RunningRouter::start(&unavailable, &unavailable, 1000, 64).await;
    let (mut raw, connection) = raw_client(&router.endpoint, 65535).await;
    for (payload, expected) in [
        (
            wire_frame(stt::RecognizeRequest::default()),
            Code::InvalidArgument,
        ),
        (vec![0, 0, 0, 0, 1, 255], Code::Internal),
        (
            wire_frame(unary(support::STT_MODEL, b"x")),
            Code::Unavailable,
        ),
    ] {
        let (response, mut upload) = raw
            .send_request(
                raw_request(
                    &router.endpoint,
                    "google.cloud.speech.v2.Speech/Recognize",
                    "1S",
                ),
                false,
            )
            .unwrap();
        upload.send_data(payload.into(), true).unwrap();
        assert_eq!(raw_status(response).await, expected);
    }
    let (response, _) = raw
        .send_request(
            raw_request(&router.endpoint, "unknown.Service/Unknown", "1S"),
            true,
        )
        .unwrap();
    assert_eq!(raw_status(response).await, Code::Unimplemented);
    connection.abort();
}

#[tokio::test]
async fn stalled_http2_response_does_not_hold_permit_or_backend_past_deadline() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 1).await;
    let (mut raw, connection) = raw_client(&router.endpoint, 0).await;
    let (response, mut input) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/StreamingRecognize",
                "150m",
            ),
            false,
        )
        .unwrap();
    let frames = [
        wire_frame(config_frame()),
        wire_frame(audio_frame(&vec![7; 20_000])),
        wire_frame(audio_frame(support::WAIT)),
    ]
    .concat();
    input.send_data(frames.into(), false).unwrap();
    let stalled_response = response.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.stats.cancelled.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.stats.active.load(Ordering::SeqCst), 0);
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    assert_eq!(
        client
            .recognize(stt::RecognizeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    // The zero-window response and open request are deliberately still retained.
    drop(stalled_response);
    drop(input);
    connection.abort();
}

#[tokio::test]
async fn full_response_queue_retains_deadline_trailers_after_flow_resumes() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 1).await;
    let socket = tokio::net::TcpStream::connect(router.endpoint.trim_start_matches("http://"))
        .await
        .unwrap();
    let (mut raw, mut connection) = h2::client::Builder::new()
        .initial_window_size(0)
        .handshake::<_, bytes::Bytes>(socket)
        .await
        .unwrap();
    let (resume_tx, resume_rx) = oneshot::channel();
    let driver = tokio::spawn(async move {
        tokio::select! {
            result = &mut connection => { result.unwrap(); return; }
            _ = resume_rx => { connection.set_initial_window_size(1_048_576).unwrap(); }
        }
        let _ = connection.await;
    });
    let (response, mut input) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/StreamingRecognize",
                "200m",
            ),
            false,
        )
        .unwrap();
    let mut frames = wire_frame(config_frame());
    for _ in 0..40 {
        frames.extend(wire_frame(audio_frame(&vec![7; 20_000])));
    }
    frames.extend(wire_frame(audio_frame(support::WAIT)));
    input.send_data(frames.into(), false).unwrap();
    let response = response.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.stats.cancelled.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.stats.active.load(Ordering::SeqCst), 0);
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    assert_eq!(
        client
            .recognize(stt::RecognizeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    // Backend cleanup and permit reuse must precede reopening the response window.
    resume_tx.send(()).unwrap();
    let mut body = response.into_body();
    let (bytes, trailers) = tokio::time::timeout(Duration::from_secs(3), async {
        let mut bytes = 0;
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            bytes += data.len();
            body.flow_control().release_capacity(data.len()).unwrap();
        }
        (
            bytes,
            body.trailers()
                .await
                .unwrap()
                .expect("deadline trailers retained"),
        )
    })
    .await
    .unwrap();
    assert!(
        bytes >= 8 * 40_000,
        "expected a saturated response queue, got {bytes} bytes"
    );
    assert_eq!(
        tonic::Status::from_header_map(&trailers).unwrap().code(),
        Code::DeadlineExceeded
    );
    assert!(
        body.trailers().await.unwrap().is_none(),
        "terminal status delivered once"
    );
    drop(input);
    driver.abort();
}

async fn assert_large_unary_response_deadline(kind: Kind) {
    let fixture = RunningFixture::start(kind).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 1).await;
    let (path, payload) = match kind {
        Kind::Stt => (
            "google.cloud.speech.v2.Speech/Recognize",
            wire_frame(unary(support::STT_MODEL, &vec![7; 64_000])),
        ),
        Kind::Tts => (
            "google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech",
            wire_frame(tts::SynthesizeSpeechRequest {
                voice: Some(tts::VoiceSelectionParams {
                    model_name: support::TTS_MODEL.into(),
                    ..Default::default()
                }),
                input: Some(tts::SynthesisInput {
                    input_source: Some(tts::synthesis_input::InputSource::Text(
                        "x".repeat(128_000),
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ),
    };
    let (mut raw, connection) = raw_client(&router.endpoint, 65_535).await;
    let (response, mut input) = raw
        .send_request(raw_request(&router.endpoint, path, "200m"), false)
        .unwrap();
    input.send_data(payload.into(), true).unwrap();
    let response = tokio::time::timeout(Duration::from_secs(2), response)
        .await
        .unwrap()
        .unwrap();
    // Hold the default receive window beyond the deadline before consuming DATA.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let mut body = response.into_body();
    let (bytes, trailers) = tokio::time::timeout(Duration::from_secs(3), async {
        let mut bytes = 0;
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            bytes += data.len();
            body.flow_control().release_capacity(data.len()).unwrap();
        }
        (
            bytes,
            body.trailers().await.unwrap().expect("terminal status"),
        )
    })
    .await
    .unwrap();
    connection.abort();
    assert!(
        bytes > 65_535,
        "response must exceed the default window: {bytes}"
    );
    assert_eq!(
        tonic::Status::from_header_map(&trailers).unwrap().code(),
        Code::DeadlineExceeded
    );
}

#[tokio::test]
async fn large_unary_tts_response_deadline_includes_blocked_last_data() {
    assert_large_unary_response_deadline(Kind::Tts).await;
}

#[tokio::test]
async fn large_unary_stt_response_deadline_includes_blocked_last_data() {
    assert_large_unary_response_deadline(Kind::Stt).await;
}

#[tokio::test]
async fn unary_headers_admit_before_body_and_timeout_includes_halfclose() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 2).await;
    let (mut raw, connection) = raw_client(&router.endpoint, 65535).await;
    let (first, _first_body) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/Recognize",
                "200m",
            ),
            false,
        )
        .unwrap();
    let (second, mut second_body) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/Recognize",
                "200m",
            ),
            false,
        )
        .unwrap();
    second_body
        .send_data(wire_frame(unary(support::STT_MODEL, b"x")).into(), false)
        .unwrap();
    let (third, _third_body) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/Recognize",
                "200m",
            ),
            false,
        )
        .unwrap();
    assert_eq!(raw_status(third).await, Code::ResourceExhausted);
    runtime::health(router.endpoint.clone()).await.unwrap();
    assert_eq!(raw_status(first).await, Code::DeadlineExceeded);
    assert_eq!(raw_status(second).await, Code::DeadlineExceeded);
    assert!(fixture.stats.observations.lock().unwrap().is_empty());
    let mut client = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    client
        .recognize(unary(support::STT_MODEL, b"x"))
        .await
        .unwrap();
    connection.abort();
}

#[tokio::test]
async fn unary_upload_consumes_upstream_budget() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 2).await;
    let (mut raw, connection) = raw_client(&router.endpoint, 65535).await;
    let (response, mut body) = raw
        .send_request(
            raw_request(
                &router.endpoint,
                "google.cloud.speech.v2.Speech/Recognize",
                "300m",
            ),
            false,
        )
        .unwrap();
    // Deliberately spend part of the header-established budget uploading.
    tokio::time::sleep(Duration::from_millis(150)).await;
    body.send_data(
        wire_frame(unary(support::STT_MODEL, support::WAIT)).into(),
        true,
    )
    .unwrap();
    assert_eq!(raw_status(response).await, Code::DeadlineExceeded);
    let observations = fixture.stats.observations.lock().unwrap();
    let value = observations[0].grpc_timeout.as_ref().unwrap();
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("grpc-timeout", value.parse().unwrap());
    let upstream_end = whispers_server::application::deadline(&metadata, 5000).unwrap();
    assert!(upstream_end.duration_since(tokio::time::Instant::now()) < Duration::from_millis(220));
    connection.abort();
}

#[tokio::test]
async fn all_four_rpc_selectors_share_syntax_validation() {
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let router = RunningRouter::start(&fixture.endpoint, &fixture.endpoint, 5000, 64).await;
    let mut stt = stt::speech_client::SpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    let mut tts = tts::text_to_speech_client::TextToSpeechClient::connect(router.endpoint.clone())
        .await
        .unwrap();
    for (selector, expected) in [
        ("bad/model".to_owned(), Code::InvalidArgument),
        ("x".repeat(129), Code::InvalidArgument),
        ("".to_owned(), Code::InvalidArgument),
        ("valid-unknown_1.2".to_owned(), Code::NotFound),
    ] {
        assert_eq!(
            stt.recognize(unary(&selector, b"x"))
                .await
                .unwrap_err()
                .code(),
            expected
        );
        assert_eq!(
            tts.synthesize_speech(tts::SynthesizeSpeechRequest {
                voice: Some(tts::VoiceSelectionParams {
                    model_name: selector.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code(),
            expected
        );
        let mut frame = config_frame();
        if let Some(stt::streaming_recognize_request::StreamingRequest::StreamingConfig(config)) =
            frame.streaming_request.as_mut()
        {
            config.config.as_mut().unwrap().model = selector.clone();
        }
        assert_eq!(
            stt.streaming_recognize(tokio_stream::iter([frame]))
                .await
                .unwrap_err()
                .code(),
            expected
        );
        let frame = tts::StreamingSynthesizeRequest {
            streaming_request: Some(
                tts::streaming_synthesize_request::StreamingRequest::StreamingConfig(
                    tts::StreamingSynthesizeConfig {
                        voice: Some(tts::VoiceSelectionParams {
                            model_name: selector,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
            ),
        };
        assert_eq!(
            tts.streaming_synthesize(tokio_stream::iter([frame]))
                .await
                .unwrap_err()
                .code(),
            expected
        );
    }
}
