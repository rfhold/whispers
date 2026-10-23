#[allow(dead_code)]
mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use kyutai_stt_server::{
    adapters::grpc::Grpc,
    application::{Application, Framer},
    config::Config,
    ports::{DRAIN_FRAMES, Error, ErrorKind, FRAME_SAMPLES, Inference},
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify},
};
use tonic::{Code, Request};
use whispers_proto::stt::{self, speech_client::SpeechClient, speech_server::SpeechServer};

#[derive(Default)]
struct Fake {
    frames: Mutex<Vec<Vec<f32>>>,
    releases: AtomicUsize,
    cancel_started: Notify,
    finish_cancel: Notify,
    delay: bool,
    flood: bool,
    wide: bool,
    block_after_first: bool,
    huge: bool,
    cancellations: AtomicUsize,
    begin_started: Notify,
    unavailable: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl Inference for Fake {
    fn available(&self) -> bool {
        !self.unavailable.load(Ordering::Acquire)
    }

    async fn begin(&self) -> Result<(), Error> {
        self.frames.lock().await.clear();
        self.begin_started.notify_one();
        Ok(())
    }
    async fn frame(&self, pcm: Vec<f32>) -> Result<Vec<String>, Error> {
        let block = self.block_after_first && !self.frames.lock().await.is_empty();
        if self.delay || block {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        let mut frames = self.frames.lock().await;
        frames.push(pcm);
        if self.huge {
            return Ok(if frames.len() == 1 {
                vec!["a".repeat(64_000)]
            } else {
                vec![]
            });
        }
        if self.wide {
            return Ok(vec!["test".repeat(256)]);
        }
        if self.flood {
            return Ok(vec!["test".into()]);
        }
        Ok(match frames.len() {
            1 => vec!["test".into()],
            n if n == DRAIN_FRAMES + 1 => vec!["drain".into()],
            _ => vec![],
        })
    }
    async fn events(&self, pcm: Vec<f32>) -> Result<Vec<kyutai_stt_server::ports::Event>, Error> {
        Ok(self
            .frame(pcm)
            .await?
            .into_iter()
            .map(|text| kyutai_stt_server::ports::Event::Word {
                text,
                tokens: vec![7],
                start_time: 0.0,
            })
            .collect())
    }
    async fn release(&self, cancel: bool) -> Result<(), Error> {
        if cancel {
            self.cancellations.fetch_add(1, Ordering::SeqCst);
        }
        if cancel && (self.delay || self.block_after_first) {
            self.cancel_started.notify_one();
            self.finish_cancel.notified().await;
        }
        self.releases.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct Harness {
    client: SpeechClient<tonic::transport::Channel>,
    app: Application,
    engine: Arc<Fake>,
    server: tokio::task::JoinHandle<()>,
}

impl Harness {
    async fn new(delay: bool) -> Self {
        Self::with_engine(Arc::new(Fake {
            delay,
            ..Default::default()
        }))
        .await
    }

    async fn with_engine(engine: Arc<Fake>) -> Self {
        Self::with_diarization(engine, None).await
    }

    async fn with_diarization(
        engine: Arc<Fake>,
        diarization: Option<kyutai_stt_server::config::DiarizationConfig>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Application::new(
            Config {
                listen: address,
                model_id: "kyutai-stt-2.6b-en".into(),
                model_dir: "/nonexistent-test-model-dir".into(),
                device: Default::default(),
                max_audio_seconds: 1,
                request_timeout_seconds: 2,
                startup_timeout_seconds: 2,
                diarization,
            },
            engine.clone(),
        );
        let service = SpeechServer::new(Grpc { app: app.clone() });
        let (health, health_service) = tonic_health::server::health_reporter();
        health.set_serving::<SpeechServer<Grpc>>().await;
        let runtime_app = app.clone();
        let server = tokio::spawn(async move {
            kyutai_stt_server::runtime::serve(
                listener,
                runtime_app,
                tonic::service::Routes::new(health_service).add_service(service),
            )
            .await
            .unwrap();
        });
        let client = SpeechClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        Self {
            client,
            app,
            engine,
            server,
        }
    }
    async fn close(self) {
        self.app.shutdown.cancel();
        self.engine.finish_cancel.notify_one();
        self.app.tasks.close();
        self.app.tasks.wait().await;
        self.server.await.unwrap();
    }
}

fn config() -> stt::RecognitionConfig {
    stt::RecognitionConfig {
        model: "kyutai-stt-2.6b-en".into(),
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

fn initial() -> stt::StreamingRecognizeRequest {
    stt::StreamingRecognizeRequest {
        streaming_request: Some(
            stt::streaming_recognize_request::StreamingRequest::StreamingConfig(
                stt::StreamingRecognitionConfig {
                    config: Some(config()),
                    streaming_features: Some(stt::StreamingRecognitionFeatures {
                        interim_results: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

fn diarized_initial(features: stt::RecognitionFeatures) -> stt::StreamingRecognizeRequest {
    let mut request = initial();
    if let Some(stt::streaming_recognize_request::StreamingRequest::StreamingConfig(config)) =
        request.streaming_request.as_mut()
    {
        config.config.as_mut().unwrap().features = Some(features);
    }
    request
}

#[tokio::test]
async fn diarization_is_streaming_opt_in_and_rejects_unsupported_features() {
    let storage = support::Storage::new(
        "printf '%s\\n' '{\"start\":0,\"end\":0.08,\"speaker\":\"S1\"}' > \"$6\"\n",
    );
    let features = stt::RecognitionFeatures {
        diarization_config: Some(stt::SpeakerDiarizationConfig::default()),
        ..Default::default()
    };
    let mut disabled = Harness::new(false).await;
    assert_eq!(
        disabled
            .client
            .streaming_recognize(tokio_stream::iter(vec![diarized_initial(features.clone())]))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    disabled.close().await;
    let mut h = Harness::with_diarization(Arc::new(Fake::default()), Some(storage.config())).await;
    for unsupported in [
        stt::RecognitionFeatures {
            diarization_config: Some(stt::SpeakerDiarizationConfig {
                min_speaker_count: 1,
                max_speaker_count: 0,
            }),
            ..Default::default()
        },
        stt::RecognitionFeatures {
            enable_word_time_offsets: true,
            ..features.clone()
        },
        stt::RecognitionFeatures {
            enable_word_confidence: true,
            ..features.clone()
        },
    ] {
        assert_eq!(
            h.client
                .streaming_recognize(tokio_stream::iter(vec![diarized_initial(unsupported)]))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    let mut unary_request = unary();
    unary_request.config.as_mut().unwrap().features = Some(features.clone());
    assert_eq!(
        h.client.recognize(unary_request).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut response = h
        .client
        .streaming_recognize(tokio_stream::iter(vec![
            diarized_initial(features),
            audio(vec![0; 3840]),
        ]))
        .await
        .unwrap()
        .into_inner();
    let mut finals = 0;
    while let Some(response) = response.message().await.unwrap() {
        for result in response.results {
            if result.is_final {
                finals += 1;
                assert_eq!(result.alternatives[0].transcript, "test drain");
                assert_eq!(result.alternatives[0].words.len(), 2);
                for word in &result.alternatives[0].words {
                    assert_eq!(word.speaker_label, "S1");
                    assert!(word.start_offset.is_none());
                    assert!(word.end_offset.is_none());
                }
            }
        }
    }
    assert_eq!(finals, 1);
    h.close().await;
    assert!(storage.empty());
}

fn audio(bytes: Vec<u8>) -> stt::StreamingRecognizeRequest {
    stt::StreamingRecognizeRequest {
        streaming_request: Some(stt::streaming_recognize_request::StreamingRequest::Audio(
            bytes,
        )),
        ..Default::default()
    }
}

fn wire_frame(message: impl prost::Message) -> Vec<u8> {
    let payload = message.encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend(payload);
    frame
}

fn raw_request(h: &Harness, method: &str, timeout: &str) -> tonic::codegen::http::Request<()> {
    tonic::codegen::http::Request::builder()
        .method("POST")
        .uri(format!(
            "http://{}/google.cloud.speech.v2.Speech/{method}",
            h.app.config.listen
        ))
        .header("content-type", "application/grpc")
        .header("grpc-timeout", timeout)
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

async fn wait_busy(h: &Harness) {
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if h.app.admit().is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn raw_terminal_validation_malformed_unimplemented_and_unavailable() {
    let h = Harness::new(false).await;
    let socket = tokio::net::TcpStream::connect(h.app.config.listen)
        .await
        .unwrap();
    let (mut raw, connection) = h2::client::handshake(socket).await.unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    for (payload, expected) in [
        (
            wire_frame(stt::RecognizeRequest::default()),
            Code::InvalidArgument,
        ),
        (vec![0, 0, 0, 0, 1, 255], Code::Internal),
    ] {
        let (response, mut upload) = raw
            .send_request(raw_request(&h, "Recognize", "1S"), false)
            .unwrap();
        upload.send_data(payload.into(), true).unwrap();
        assert_eq!(raw_status(response).await, expected);
    }
    let (response, _) = raw
        .send_request(raw_request(&h, "Unknown", "1S"), true)
        .unwrap();
    assert_eq!(raw_status(response).await, Code::Unimplemented);
    h.engine.unavailable.store(true, Ordering::Release);
    let (response, _) = raw
        .send_request(raw_request(&h, "Recognize", "1S"), true)
        .unwrap();
    assert_eq!(raw_status(response).await, Code::Unavailable);
    driver.abort();
    h.close().await;
}

#[tokio::test]
async fn raw_h2_unary_headers_admit_before_decode_and_withheld_end_stream_expires() {
    let mut h = Harness::new(false).await;
    let socket = tokio::net::TcpStream::connect(h.app.config.listen)
        .await
        .unwrap();
    let (mut raw, connection) = h2::client::handshake(socket).await.unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let payload = wire_frame(stt::RecognizeRequest {
        config: Some(config()),
        audio_source: Some(stt::recognize_request::AudioSource::Content(vec![
            0;
            48_000
        ])),
        ..Default::default()
    });
    let (first, mut input) = raw
        .send_request(raw_request(&h, "Recognize", "500m"), false)
        .unwrap();
    input.send_data(payload.clone().into(), false).unwrap();
    wait_busy(&h).await;
    assert_eq!(
        h.client
            .get_recognizer(stt::GetRecognizerRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    let channel =
        tonic::transport::Endpoint::from_shared(format!("http://{}", h.app.config.listen))
            .unwrap()
            .connect()
            .await
            .unwrap();
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
    assert_eq!(
        health
            .check(tonic_health::pb::HealthCheckRequest {
                service: "google.cloud.speech.v2.Speech".into()
            })
            .await
            .unwrap()
            .into_inner()
            .status,
        tonic_health::pb::health_check_response::ServingStatus::Serving as i32
    );
    for _ in 0..3 {
        let (response, mut extra) = raw
            .send_request(raw_request(&h, "Recognize", "500m"), false)
            .unwrap();
        extra.send_data(payload.clone().into(), false).unwrap();
        assert_eq!(raw_status(response).await, Code::ResourceExhausted);
    }
    assert_eq!(
        h.client
            .recognize(stt::RecognizeRequest {
                config: Some(config()),
                audio_source: Some(stt::recognize_request::AudioSource::Content(vec![0; 2])),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    assert!(
        h.engine.frames.lock().await.is_empty(),
        "no inference before unary END_STREAM"
    );
    assert_eq!(raw_status(first).await, Code::DeadlineExceeded);
    drop(
        h.app
            .admit()
            .expect("header deadline releases unused inference lease"),
    );
    drop(input);
    driver.abort();
    h.close().await;
}

#[tokio::test]
async fn raw_h2_incomplete_protobuf_upload_returns_deadline_exceeded_not_cancelled() {
    let h = Harness::new(false).await;
    let socket = tokio::net::TcpStream::connect(h.app.config.listen)
        .await
        .unwrap();
    let (mut raw, connection) = h2::client::handshake(socket).await.unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let (response, mut input) = raw
        .send_request(raw_request(&h, "Recognize", "100m"), false)
        .unwrap();
    input
        .send_data(bytes::Bytes::from_static(&[0, 0]), false)
        .unwrap();
    assert_eq!(raw_status(response).await, Code::DeadlineExceeded);
    assert!(h.engine.frames.lock().await.is_empty());
    drop(
        h.app
            .admit()
            .expect("incomplete upload no longer occupies admission"),
    );
    drop(input);
    driver.abort();
    h.close().await;
}

async fn stalled_response_deadline(wide: bool, blocked_cleanup: bool) {
    let h = Harness::with_engine(Arc::new(Fake {
        wide,
        block_after_first: blocked_cleanup,
        ..Default::default()
    }))
    .await;
    let socket = tokio::net::TcpStream::connect(h.app.config.listen)
        .await
        .unwrap();
    let (mut raw, mut connection) = h2::client::Builder::new()
        .initial_window_size(0)
        .handshake::<_, bytes::Bytes>(socket)
        .await
        .unwrap();
    let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
    let driver = tokio::spawn(async move {
        tokio::select! {
            _ = &mut connection => return,
            _ = resume_rx => connection.set_initial_window_size(1_048_576).unwrap(),
        }
        let _ = connection.await;
    });
    let (response, mut input) = raw
        .send_request(raw_request(&h, "StreamingRecognize", "200m"), false)
        .unwrap();
    input
        .send_data(
            [wire_frame(initial()), wire_frame(audio(vec![0; 3840]))]
                .concat()
                .into(),
            true,
        )
        .unwrap();
    let response = response.await.unwrap();
    assert!(
        h.app.admit().is_err(),
        "HTTP lease persists before response completion"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    if blocked_cleanup {
        tokio::time::timeout(Duration::from_secs(1), h.engine.cancel_started.notified())
            .await
            .unwrap();
        assert!(
            h.app.admit().is_err(),
            "worker cleanup still owns the inference lease after the HTTP deadline"
        );
        h.engine.finish_cancel.notify_one();
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while h.engine.releases.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        h.engine.cancellations.load(Ordering::SeqCst),
        usize::from(wide || blocked_cleanup)
    );
    if wide {
        assert!(
            h.engine.frames.lock().await.len() < 64,
            "backpressure stops inference before the transcript cap"
        );
    }
    drop(
        h.app
            .admit()
            .expect("deadline cleanup releases admission while client window stays zero"),
    );
    resume_tx.send(()).unwrap();
    let mut body = response.into_body();
    let (count, trailers) = tokio::time::timeout(Duration::from_secs(3), async {
        let mut count = 0;
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            count += data.len();
            body.flow_control().release_capacity(data.len()).unwrap();
        }
        (
            count,
            body.trailers()
                .await
                .unwrap()
                .expect("terminal deadline survives full data queue"),
        )
    })
    .await
    .unwrap();
    if wide {
        assert!(
            count > 65_536,
            "response queue saturation requires substantial buffered output: {count}"
        );
    }
    assert_eq!(
        tonic::Status::from_header_map(&trailers).unwrap().code(),
        Code::DeadlineExceeded
    );
    assert!(body.trailers().await.unwrap().is_none());
    drop(input);
    driver.abort();
    h.close().await;
}

#[tokio::test]
async fn raw_h2_queued_final_response_expires_independently_of_response_window() {
    stalled_response_deadline(false, false).await;
}

#[tokio::test]
async fn raw_h2_full_http_queue_retains_deadline_and_cleans_up_before_window_resume() {
    stalled_response_deadline(true, false).await;
}

#[tokio::test]
async fn raw_h2_deadline_keeps_admission_until_worker_cleanup_without_client_progress() {
    stalled_response_deadline(false, true).await;
}

#[tokio::test]
async fn raw_h2_default_window_two_64k_responses_keep_deadline_until_all_data_has_capacity() {
    let h = Harness::with_engine(Arc::new(Fake {
        huge: true,
        ..Default::default()
    }))
    .await;
    let socket = tokio::net::TcpStream::connect(h.app.config.listen)
        .await
        .unwrap();
    let (mut raw, connection) = h2::client::handshake(socket).await.unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut request = raw_request(&h, "StreamingRecognize", "2S");
    request.headers_mut().remove("grpc-timeout");
    let (response, mut input) = raw.send_request(request, false).unwrap();
    input
        .send_data(
            [wire_frame(initial()), wire_frame(audio(vec![0, 0]))]
                .concat()
                .into(),
            true,
        )
        .unwrap();
    let response = response.await.unwrap();
    tokio::time::sleep(Duration::from_millis(2300)).await;
    drop(
        h.app
            .admit()
            .expect("HTTP deadline releases the completed inference lease without client progress"),
    );
    let mut body = response.into_body();
    let (bytes, trailers) = tokio::time::timeout(Duration::from_secs(3), async {
        let mut bytes = 0;
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            bytes += data.len();
            body.flow_control().release_capacity(data.len()).unwrap();
        }
        (bytes, body.trailers().await.unwrap().unwrap())
    })
    .await
    .unwrap();
    assert_eq!(
        bytes, 128_036,
        "same two-response payload as the original default-window reproduction"
    );
    assert_eq!(
        tonic::Status::from_header_map(&trailers).unwrap().code(),
        Code::DeadlineExceeded
    );
    assert!(body.trailers().await.unwrap().is_none());
    drop(input);
    driver.abort();
    h.close().await;
}

fn unary() -> stt::RecognizeRequest {
    stt::RecognizeRequest {
        config: Some(config()),
        audio_source: Some(stt::recognize_request::AudioSource::Content(vec![0, 0])),
        ..Default::default()
    }
}

#[tokio::test]
async fn real_wire_unary_and_halfclose_preserve_final_drain_without_model_download() {
    let mut h = Harness::new(false).await;
    let response = h.client.recognize(unary()).await.unwrap().into_inner();
    assert_eq!(response.results[0].alternatives[0].transcript, "test drain");
    assert_eq!(response.results[0].alternatives[0].confidence, 0.);
    assert!(response.results[0].result_end_offset.is_none());
    let mut request = Request::new(tokio_stream::iter(vec![
        initial(),
        audio(vec![0xff]),
        audio(vec![0x7f, 0x00]),
        audio(vec![0x80]),
    ]));
    request.metadata_mut().insert(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    let response = h.client.streaming_recognize(request).await.unwrap();
    // No subscriber is installed here; untrusted request context is never echoed.
    assert!(!response.metadata().contains_key("tracestate"));
    let mut stream = response.into_inner();
    let mut results = vec![];
    while let Some(message) = stream.message().await.unwrap() {
        results.extend(message.results);
    }
    assert!(results[..results.len() - 1].iter().all(|r| !r.is_final));
    assert_eq!(
        results.last().unwrap().alternatives[0].transcript,
        "test drain"
    );
    assert!(results.last().unwrap().is_final);
    let frames = h.engine.frames.lock().await;
    assert_eq!(frames.len(), 1 + DRAIN_FRAMES);
    assert_eq!(frames[0][0], 32767. / 32768.);
    assert_eq!(frames[0][1], -1.);
    assert!(frames.iter().all(|f| f.len() == FRAME_SAMPLES));
    drop(frames);
    h.close().await;
}

#[tokio::test]
async fn real_wire_rejects_options_routes_uri_and_unsupported_methods() {
    let mut h = Harness::new(false).await;
    let mut request = unary();
    request.config.as_mut().unwrap().model.clear();
    assert_eq!(
        h.client.recognize(request).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut request = unary();
    request.config.as_mut().unwrap().model = "other".into();
    assert_eq!(
        h.client.recognize(request).await.unwrap_err().code(),
        Code::NotFound
    );
    let mut request = unary();
    request.audio_source = Some(stt::recognize_request::AudioSource::Uri(
        "https://invalid.example/audio".into(),
    ));
    assert_eq!(
        h.client.recognize(request).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    for (rate, channels, encoding) in [(16000, 1, 1), (24000, 2, 1), (24000, 1, 0)] {
        let mut request = unary();
        request.config.as_mut().unwrap().decoding_config = Some(
            stt::recognition_config::DecodingConfig::ExplicitDecodingConfig(
                stt::ExplicitDecodingConfig {
                    encoding,
                    sample_rate_hertz: rate,
                    audio_channel_count: channels,
                },
            ),
        );
        assert_eq!(
            h.client.recognize(request).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let mut request = unary();
    request.config.as_mut().unwrap().features = Some(stt::RecognitionFeatures {
        enable_word_time_offsets: true,
        ..Default::default()
    });
    assert_eq!(
        h.client.recognize(request).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut request = unary();
    request.audio_source = Some(stt::recognize_request::AudioSource::Content(vec![
        0;
        48_002
    ]));
    assert_eq!(
        h.client.recognize(request).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        h.client
            .get_config(stt::GetConfigRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert!(h.engine.frames.lock().await.is_empty());
    h.close().await;
}

#[tokio::test]
async fn real_wire_enforces_config_order_odd_final_samples_and_message_limit() {
    let mut h = Harness::new(false).await;
    assert_eq!(
        h.client
            .streaming_recognize(tokio_stream::iter(vec![audio(vec![0, 0])]))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    for messages in [
        vec![initial(), initial()],
        vec![initial(), audio(vec![1])],
        vec![initial(), audio(vec![0; 15_361])],
        vec![initial()],
    ] {
        let mut stream = h
            .client
            .streaming_recognize(tokio_stream::iter(messages))
            .await
            .unwrap()
            .into_inner();
        assert!(stream.message().await.is_err());
        h.app.tasks.close();
        h.app.tasks.wait().await;
    }
    h.close().await;
}

#[tokio::test]
async fn deadline_retains_admission_until_actual_worker_cleanup() {
    let h = Harness::new(true).await;
    let permit = h.app.admit().unwrap();
    let mut output = h.app.start(
        Box::pin(futures_util::stream::once(async { Ok(vec![0; 3840]) })),
        Duration::from_millis(20),
        false,
        permit,
    );
    assert_eq!(
        output.recv().await.unwrap().unwrap_err().code(),
        ErrorKind::DeadlineExceeded
    );
    h.engine.cancel_started.notified().await;
    assert_eq!(
        h.app.admit().unwrap_err().code(),
        ErrorKind::ResourceExhausted
    );
    assert_eq!(h.engine.releases.load(Ordering::SeqCst), 0);
    h.engine.finish_cancel.notify_one();
    h.app.tasks.close();
    h.app.tasks.wait().await;
    assert!(h.app.admit().is_ok());
    h.close().await;
}

#[tokio::test]
async fn response_cancellation_stops_worker_before_readmission() {
    let h = Harness::new(true).await;
    let permit = h.app.admit().unwrap();
    let output = h.app.start(
        Box::pin(futures_util::stream::pending()),
        Duration::from_secs(30),
        false,
        permit,
    );
    h.engine.begin_started.notified().await;
    drop(output);
    h.engine.cancel_started.notified().await;
    assert_eq!(
        h.app.admit().unwrap_err().code(),
        ErrorKind::ResourceExhausted
    );
    h.engine.finish_cancel.notify_one();
    h.app.tasks.close();
    h.app.tasks.wait().await;
    assert!(h.app.admit().is_ok());
    h.close().await;
}

#[test]
fn arbitrary_pcm_byte_boundaries_preserve_every_sample() {
    let bytes: Vec<u8> = (0..FRAME_SAMPLES * 3 + 7)
        .flat_map(|i| (i as i16).to_le_bytes())
        .collect();
    let mut framer = Framer::default();
    let mut samples = vec![];
    for chunk in bytes.chunks(7) {
        for frame in framer.push(chunk) {
            samples.extend(frame);
        }
    }
    samples.extend(framer.finish().unwrap().unwrap());
    for (index, expected) in bytes.chunks_exact(2).enumerate() {
        assert_eq!(
            samples[index],
            i16::from_le_bytes([expected[0], expected[1]]) as f32 / 32768.
        );
    }
    assert!(samples[bytes.len() / 2..].iter().all(|v| *v == 0.));
}

#[tokio::test]
async fn response_backpressure_preserves_terminal_deadline_error() {
    let engine = Arc::new(Fake {
        flood: true,
        ..Default::default()
    });
    let config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        model_id: "kyutai-stt-2.6b-en".into(),
        model_dir: "/nonexistent-test-model-dir".into(),
        device: Default::default(),
        max_audio_seconds: 1,
        request_timeout_seconds: 1,
        startup_timeout_seconds: 1,
        diarization: None,
    };
    let app = Application::new(config, engine);
    let permit = app.admit().unwrap();
    let mut output = app.start(
        Box::pin(futures_util::stream::once(async { Ok(vec![0; 48_000]) })),
        Duration::from_millis(20),
        true,
        permit,
    );
    app.tasks.close();
    app.tasks.wait().await;
    let mut partials = 0;
    loop {
        match output.recv().await.unwrap() {
            Ok((_, false)) => partials += 1,
            Err(status) => {
                assert_eq!(status.code(), ErrorKind::DeadlineExceeded);
                break;
            }
            Ok((_, true)) => panic!("a backpressured expired response cannot succeed"),
        }
    }
    assert_eq!(partials, 7);
}

#[tokio::test]
async fn real_wire_admission_and_client_timeout() {
    let mut h = Harness::new(true).await;
    let first = h
        .client
        .streaming_recognize(tokio_stream::iter(vec![initial(), audio(vec![0, 0])]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        h.client.recognize(unary()).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    drop(first);
    h.engine.cancel_started.notified().await;
    h.engine.finish_cancel.notify_one();
    h.app.tasks.close();
    h.app.tasks.wait().await;
    let mut request = Request::new(unary());
    request.set_timeout(Duration::from_millis(20));
    let error = h.client.recognize(request).await.unwrap_err();
    assert!(matches!(
        error.code(),
        Code::DeadlineExceeded | Code::Cancelled
    ));
    h.engine.cancel_started.notified().await;
    h.close().await;
}

#[tokio::test]
async fn held_open_wire_stream_emits_interim_before_halfclose() {
    let mut h = Harness::new(false).await;
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tx.send(initial()).await.unwrap();
    tx.send(audio(vec![0; 3840])).await.unwrap();
    let mut output = h
        .client
        .streaming_recognize(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let first = tokio::time::timeout(Duration::from_secs(1), output.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!first.results[0].is_final);
    assert_eq!(first.results[0].alternatives[0].transcript, "test");
    assert_eq!(h.engine.frames.lock().await.len(), 1);
    drop(tx);
    let mut final_seen = false;
    while let Some(message) = output.message().await.unwrap() {
        final_seen |= message.results.iter().any(|result| result.is_final);
    }
    assert!(final_seen);
    assert_eq!(h.engine.frames.lock().await.len(), 1 + DRAIN_FRAMES);
    h.close().await;
}
