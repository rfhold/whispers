mod telemetry;

use std::{
    path::PathBuf,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use kyutai_tts_server::{
    application::Application, config::Config, inference::Worker, transport::Service,
    validation::MODEL,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;
use whispers_proto::tts::{
    text_to_speech_client::TextToSpeechClient, text_to_speech_server::TextToSpeechServer, *,
};

fn voice() -> VoiceSelectionParams {
    VoiceSelectionParams {
        language_code: "en-US".into(),
        model_name: MODEL.into(),
        ..Default::default()
    }
}

fn config() -> StreamingSynthesizeRequest {
    StreamingSynthesizeRequest {
        streaming_request: Some(
            streaming_synthesize_request::StreamingRequest::StreamingConfig(
                StreamingSynthesizeConfig {
                    voice: Some(voice()),
                    streaming_audio_config: Some(StreamingAudioConfig {
                        audio_encoding: AudioEncoding::Pcm as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
        ),
    }
}

fn text(value: &str) -> StreamingSynthesizeRequest {
    StreamingSynthesizeRequest {
        streaming_request: Some(streaming_synthesize_request::StreamingRequest::Input(
            StreamingSynthesisInput {
                input_source: Some(streaming_synthesis_input::InputSource::Text(value.into())),
                ..Default::default()
            },
        )),
    }
}

async fn setup() -> (
    TextToSpeechClient<tonic::transport::Channel>,
    Arc<Application>,
    tokio::task::JoinHandle<()>,
) {
    setup_with(fake_config()).await
}

fn fake_config() -> Config {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    Config {
        listen: "127.0.0.1:0".into(),
        python: "python3".into(),
        worker: root
            .join("services/kyutai-tts/tests/fake_worker.py")
            .to_str()
            .unwrap()
            .into(),
        model_dir: "unused".into(),
        device: "cpu".into(),
        default_voice: "expresso-happy".into(),
        load_timeout_seconds: 5,
        session_timeout_seconds: 2,
        max_text_bytes: 5000,
        max_audio_seconds: 120,
        max_steps: 100,
        threads: 1,
    }
}

#[tokio::test]
async fn cuda_worker_arguments_and_startup_failure() {
    let mut config = fake_config();
    config.device = "cuda:3".into();
    config.model_dir = "cuda-unavailable".into();
    let error = Worker::spawn(&config).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert!(error.message().contains("CUDA device unavailable"));
    assert!(error.message().contains("no CPU fallback"));
}

async fn setup_with(
    mut c: Config,
) -> (
    TextToSpeechClient<tonic::transport::Channel>,
    Arc<Application>,
    tokio::task::JoinHandle<()>,
) {
    let worker = Worker::spawn(&c).await.unwrap();
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    reporter
        .set_service_status(
            "google.cloud.texttospeech.v1.TextToSpeech",
            tonic_health::ServingStatus::Serving,
        )
        .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    c.listen = address.to_string();
    let app = Application::new(c, worker, reporter);
    let service = Service(app.clone());
    let shutdown = app.shutdown.clone();
    let server_app = app.clone();
    let task = tokio::spawn(async move {
        let routes =
            tonic::service::Routes::new(health).add_service(TextToSpeechServer::new(service));
        kyutai_tts_server::runtime::serve(listener, routes, server_app, shutdown.cancelled_owned())
            .await
            .unwrap();
    });
    let client = TextToSpeechClient::connect(format!("http://{address}"))
        .await
        .unwrap();
    (client, app, task)
}

#[tokio::test]
async fn idle_worker_exit_updates_both_health_services_reaps_child_and_shutdown_finishes() {
    let mut config = fake_config();
    config.model_dir = "exit-idle".into();
    let (mut client, app, server) = setup_with(config).await;
    assert!(app.ready.load(Ordering::Acquire));
    tokio::time::timeout(Duration::from_secs(2), async {
        while app.ready.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", app.config.listen))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
    for service in ["", "google.cloud.texttospeech.v1.TextToSpeech"] {
        let status = health
            .check(tonic_health::pb::HealthCheckRequest {
                service: service.into(),
            })
            .await
            .unwrap()
            .into_inner()
            .status;
        assert_eq!(
            status,
            tonic_health::pb::health_check_response::ServingStatus::NotServing as i32
        );
    }
    assert!(app.worker.lock().await.is_exited().unwrap());
    assert_eq!(
        client
            .synthesize_speech(unary("not ready"))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    drop(health);
    close(app, server).await;
}

#[tokio::test]
async fn owned_monitor_does_not_retain_application() {
    let config = fake_config();
    let worker = Worker::spawn(&config).await.unwrap();
    let (reporter, _) = tonic_health::server::health_reporter();
    let app = Application::new(config, worker, reporter);
    let weak = Arc::downgrade(&app);
    let monitor = app.monitor();
    drop(app);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(weak.upgrade().is_none());
    tokio::time::timeout(Duration::from_millis(300), monitor.stop())
        .await
        .unwrap();
}

async fn close(app: Arc<Application>, task: tokio::task::JoinHandle<()>) {
    app.shutdown.cancel();
    app.worker.lock().await.stop().await;
    tokio::time::timeout(Duration::from_secs(7), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn bidi_outputs_before_halfclose_preserves_partial_and_final_words_and_reuses_worker() {
    let (mut client, app, task) = setup().await;
    let (tx, rx) = mpsc::channel(4);
    tx.send(config()).await.unwrap();
    let mut output = client
        .streaming_synthesize(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    tx.send(text("Hel")).await.unwrap();
    tx.send(text("lo ")).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(1), output.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        first.audio_content,
        "Hello"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>()
    );
    let err = client.synthesize_speech(unary("other")).await.unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    tx.send(text("terminal")).await.unwrap();
    drop(tx);
    let final_audio = output.message().await.unwrap().unwrap();
    assert_eq!(
        final_audio.audio_content,
        "terminal"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>()
    );
    assert!(output.message().await.unwrap().is_none());
    let audio = client
        .synthesize_speech(unary("one"))
        .await
        .unwrap()
        .into_inner()
        .audio_content;
    assert_eq!(&audio[..4], b"RIFF");
    assert_eq!(audio.len(), 44 + 6);
    close(app, task).await;
}

fn unary(value: &str) -> SynthesizeSpeechRequest {
    SynthesizeSpeechRequest {
        input: Some(SynthesisInput {
            input_source: Some(synthesis_input::InputSource::Text(value.into())),
            ..Default::default()
        }),
        voice: Some(voice()),
        audio_config: Some(AudioConfig {
            audio_encoding: 1,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn invalid_order_and_formats_do_not_touch_worker() {
    let (mut client, app, task) = setup().await;
    assert_eq!(
        client
            .streaming_synthesize(tokio_stream::iter([text("bad")]))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let mut request = unary("hello");
    request.audio_config.as_mut().unwrap().audio_encoding = AudioEncoding::Mp3 as i32;
    assert_eq!(
        client.synthesize_speech(request).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(
        client
            .list_voices(ListVoicesRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert!(app.ready.load(Ordering::Acquire));
    close(app, task).await;
}

#[tokio::test]
async fn worker_failure_is_sanitized_and_not_recycled() {
    let (mut client, app, task) = setup().await;
    assert_eq!(
        client
            .synthesize_speech(unary("FAIL "))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert!(!app.ready.load(Ordering::Acquire));
    assert_eq!(
        client
            .synthesize_speech(unary("next"))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    close(app, task).await;
}

#[tokio::test]
async fn session_deadline_kills_hung_worker() {
    let (mut client, app, task) = setup().await;
    let mut request = tonic::Request::new(unary("HANG "));
    request.set_timeout(Duration::from_millis(100));
    let error = client.synthesize_speech(request).await.unwrap_err();
    assert!(matches!(
        error.code(),
        Code::DeadlineExceeded | Code::Cancelled
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!app.ready.load(Ordering::Acquire));
    close(app, task).await;
}

#[tokio::test]
async fn dropping_response_cancels_and_kills_worker() {
    let (mut client, app, task) = setup().await;
    let (tx, rx) = mpsc::channel(2);
    tx.send(config()).await.unwrap();
    let output = client
        .streaming_synthesize(ReceiverStream::new(rx))
        .await
        .unwrap();
    tx.send(text("HANG ")).await.unwrap();
    drop(output);
    drop(tx);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!app.ready.load(Ordering::Acquire));
    close(app, task).await;
}

#[tokio::test]
#[ignore = "requires explicitly prepared artifacts and CPU PyTorch; no downloads"]
async fn real_cpu_bidi_and_unary() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut c: Config = toml::from_str(
        &std::fs::read_to_string(root.join("config/kyutai-tts-local.toml")).unwrap(),
    )
    .unwrap();
    c.python = std::env::var("KYUTAI_TTS_REAL_PYTHON").expect("set KYUTAI_TTS_REAL_PYTHON");
    c.model_dir =
        std::env::var("KYUTAI_TTS_REAL_MODEL_DIR").expect("set KYUTAI_TTS_REAL_MODEL_DIR");
    c.worker = root
        .join("services/kyutai-tts/python/worker.py")
        .to_str()
        .unwrap()
        .into();
    let (mut client, app, task) = setup_with(c).await;
    let (tx, rx) = mpsc::channel(4);
    tx.send(config()).await.unwrap();
    let mut output = client
        .streaming_synthesize(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    tx.send(text("Hello from the streaming speech synthesis service. This sentence provides enough complete words for the upstream lookahead and acoustic delay before the client sends the final part of the request. ")).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(60), output.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!first.audio_content.is_empty());
    let mut bytes = first.audio_content.len();
    tx.send(text("Goodbye.")).await.unwrap();
    drop(tx);
    while let Some(frame) = output.message().await.unwrap() {
        bytes += frame.audio_content.len();
    }
    assert!(bytes > 48000);
    let audio = client
        .synthesize_speech(unary("Hello."))
        .await
        .unwrap()
        .into_inner()
        .audio_content;
    assert_eq!(&audio[..4], b"RIFF");
    assert!(audio.len() > 44);
    assert!(app.ready.load(Ordering::Acquire));
    close(app, task).await;
}

async fn raw(
    app: &Application,
    window: u32,
) -> (
    h2::client::SendRequest<bytes::Bytes>,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let socket = tokio::net::TcpStream::connect(&app.config.listen)
        .await
        .unwrap();
    let (sender, mut connection) = h2::client::Builder::new()
        .initial_window_size(window)
        .handshake(socket)
        .await
        .unwrap();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        tokio::select! {
            _ = &mut connection => return,
            _ = resumed => { connection.set_initial_window_size(65535).unwrap(); }
        }
        let _ = connection.await;
    });
    (sender, resume, task)
}

fn raw_request(app: &Application, deadline: &str) -> tonic::codegen::http::Request<()> {
    tonic::codegen::http::Request::builder()
        .method("POST")
        .uri(format!(
            "http://{}/google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech",
            app.config.listen
        ))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("grpc-timeout", deadline)
        .body(())
        .unwrap()
}

async fn raw_status(response: h2::client::ResponseFuture) -> Code {
    tokio::time::timeout(Duration::from_secs(3), async {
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

fn grpc(value: impl prost::Message) -> bytes::Bytes {
    let payload = value.encode_to_vec();
    let mut bytes = vec![0];
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend(payload);
    bytes.into()
}

#[tokio::test]
async fn raw_terminal_validation_malformed_unimplemented_and_unavailable() {
    let (_client, app, server) = setup().await;
    let (mut raw, _resume, connection) = raw(&app, 65535).await;
    for (payload, expected) in [
        (
            grpc(SynthesizeSpeechRequest::default()),
            Code::InvalidArgument,
        ),
        (
            bytes::Bytes::from_static(&[0, 0, 0, 0, 1, 255]),
            Code::Internal,
        ),
    ] {
        let (response, mut upload) = raw.send_request(raw_request(&app, "1S"), false).unwrap();
        upload.send_data(payload, true).unwrap();
        assert_eq!(raw_status(response).await, expected);
    }
    let mut request = raw_request(&app, "1S");
    *request.uri_mut() = format!("http://{}/unknown.Service/Unknown", app.config.listen)
        .parse()
        .unwrap();
    let (response, _) = raw.send_request(request, true).unwrap();
    assert_eq!(raw_status(response).await, Code::Unimplemented);
    app.ready.store(false, Ordering::Release);
    let (response, _) = raw.send_request(raw_request(&app, "1S"), true).unwrap();
    assert_eq!(raw_status(response).await, Code::Unavailable);
    connection.abort();
    close(app, server).await;
}

#[tokio::test]
async fn default_window_last_data_keeps_deadline_until_all_response_capacity_clears() {
    let (_client, app, server) = setup().await;
    let (mut raw, resume, connection) = raw(&app, 65535).await;
    let mut request = raw_request(&app, "2S");
    *request.uri_mut() = format!(
        "http://{}/google.cloud.texttospeech.v1.TextToSpeech/StreamingSynthesize",
        app.config.listen
    )
    .parse()
    .unwrap();
    let (response, mut upload) = raw.send_request(request, false).unwrap();
    upload.send_data(grpc(config()), false).unwrap();
    upload.send_data(grpc(text("BULK ")), true).unwrap();
    let response = response.await.unwrap();
    tokio::time::sleep(Duration::from_millis(2300)).await;
    resume.send(()).unwrap();
    let mut body = response.into_body();
    let mut bytes = 0;
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        bytes += data.len();
        body.flow_control().release_capacity(data.len()).unwrap();
    }
    assert!(bytes > 35000);
    let trailers = body.trailers().await.unwrap().unwrap();
    assert_eq!(trailers["grpc-status"], "4");
    connection.abort();
    let _ = connection.await;
    close(app, server).await;
}

#[tokio::test]
async fn zero_window_full_audio_queue_keeps_terminal_deadline_and_reaps_worker() {
    let (_client, app, server) = setup().await;
    let (mut raw, resume, connection) = raw(&app, 0).await;
    let mut request = raw_request(&app, "150m");
    *request.uri_mut() = format!(
        "http://{}/google.cloud.texttospeech.v1.TextToSpeech/StreamingSynthesize",
        app.config.listen
    )
    .parse()
    .unwrap();
    let (response, mut upload) = raw.send_request(request, false).unwrap();
    upload.send_data(grpc(config()), false).unwrap();
    upload.send_data(grpc(text("FLOOD ")), true).unwrap();
    let response = response.await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!app.ready.load(Ordering::Acquire));
    assert!(app.worker.lock().await.is_exited().unwrap());
    assert_eq!(
        app.admit(Duration::from_secs(1)).err().unwrap().code(),
        Code::Unavailable
    );
    resume.send(()).unwrap();
    let mut body = response.into_body();
    let mut bytes = 0;
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        bytes += data.len();
        body.flow_control().release_capacity(data.len()).unwrap();
    }
    assert!(bytes > 35000 && bytes < 350000);
    assert_eq!(body.trailers().await.unwrap().unwrap()["grpc-status"], "4");
    connection.abort();
    let _ = connection.await;
    close(app, server).await;
}

#[tokio::test]
async fn header_admission_bounds_unary_uploads_without_end_stream_and_returns_explicit_deadline() {
    let (mut client, app, server) = setup().await;
    let (mut raw, _resume, connection) = raw(&app, 65535).await;
    let (first, mut upload) = raw.send_request(raw_request(&app, "150m"), false).unwrap();
    upload.send_data(grpc(unary("held upload")), false).unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let (second, _second_upload) = raw.send_request(raw_request(&app, "1S"), false).unwrap();
    let second = second.await.unwrap();
    assert!(second.body().is_end_stream());
    assert_eq!(second.headers()["grpc-status"], "8");
    let first = tokio::time::timeout(Duration::from_secs(1), first)
        .await
        .unwrap()
        .unwrap();
    assert!(first.body().is_end_stream());
    assert_eq!(first.headers()["grpc-status"], "4");
    assert!(app.ready.load(Ordering::Acquire));
    assert!(client.synthesize_speech(unary("next")).await.is_ok());
    connection.abort();
    let _ = connection.await;
    close(app, server).await;
}

#[tokio::test]
async fn response_zero_window_keeps_deadline_status_and_releases_admission_without_client_credit() {
    let (mut client, app, server) = setup().await;
    let (mut raw, resume, connection) = raw(&app, 0).await;
    let (response, mut upload) = raw.send_request(raw_request(&app, "150m"), false).unwrap();
    upload
        .send_data(grpc(unary(&"word ".repeat(200))), true)
        .unwrap();
    let response = response.await.unwrap();
    assert!(!response.headers().contains_key("grpc-status"));
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(client.synthesize_speech(unary("next")).await.is_ok());
    resume.send(()).unwrap();
    let mut body = response.into_body();
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
    }
    let trailers = body.trailers().await.unwrap().unwrap();
    assert_eq!(trailers["grpc-status"], "4");
    connection.abort();
    let _ = connection.await;
    close(app, server).await;
}
