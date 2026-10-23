use kyutai_stt_server::{
    adapters::grpc::Grpc,
    application::Application,
    config::Config,
    ports::{DRAIN_FRAMES, Error, Inference},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify},
};
use tonic::{Code, Request};
use whispers_proto::stt::{self, speech_client::SpeechClient, speech_server::SpeechServer};

#[derive(Default)]
struct Fake {
    frames: Mutex<usize>,
    fail: bool,
    delay: bool,
    block_after_first: bool,
    block_release: bool,
    cancel_started: Notify,
    finish_cancel: Notify,
    releases: AtomicUsize,
}
#[async_trait::async_trait]
impl Inference for Fake {
    async fn begin(&self) -> Result<(), Error> {
        if self.fail {
            return Err(Error::internal("PRIVATE_BACKEND_ERROR_SENTINEL"));
        }
        *self.frames.lock().await = 0;
        Ok(())
    }
    async fn frame(&self, _pcm: Vec<f32>) -> Result<Vec<String>, Error> {
        if self.delay || (self.block_after_first && *self.frames.lock().await > 0) {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        let mut frames = self.frames.lock().await;
        *frames += 1;
        Ok(if *frames == 1 {
            vec!["PRIVATE_TRANSCRIPT_SENTINEL".into()]
        } else {
            vec![]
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
        if self.block_release || (cancel && (self.delay || self.block_after_first)) {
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
        let runtime_app = app.clone();
        let server = tokio::spawn(async move {
            kyutai_stt_server::runtime::serve(
                listener,
                runtime_app,
                tonic::service::Routes::new(service),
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
fn unary() -> stt::RecognizeRequest {
    stt::RecognizeRequest {
        config: Some(config()),
        audio_source: Some(stt::recognize_request::AudioSource::Content(vec![0; 3840])),
        ..Default::default()
    }
}
fn initial() -> stt::StreamingRecognizeRequest {
    diarized_initial(stt::RecognitionFeatures::default())
}
fn diarized_initial(features: stt::RecognitionFeatures) -> stt::StreamingRecognizeRequest {
    let mut config = config();
    config.features = Some(features);
    stt::StreamingRecognizeRequest {
        streaming_request: Some(
            stt::streaming_recognize_request::StreamingRequest::StreamingConfig(
                stt::StreamingRecognitionConfig {
                    config: Some(config),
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
            assert!(response.body().is_end_stream(), "grpc-status on nonterminal HEADERS");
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
async fn stalled_response_deadline() {
    let h = Harness::with_engine(Arc::new(Fake {
        block_after_first: true,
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
            false,
        )
        .unwrap();
    let response = response.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), h.engine.cancel_started.notified())
        .await
        .unwrap();
    assert!(h.app.admit().is_err());
    h.engine.finish_cancel.notify_one();
    h.app.tasks.close();
    h.app.tasks.wait().await;
    let mut body = response.into_body();
    resume_tx.send(()).unwrap();
    while let Some(bytes) = body.data().await {
        let bytes = bytes.unwrap();
        body.flow_control().release_capacity(bytes.len()).unwrap();
    }
    let trailers = body.trailers().await.unwrap().unwrap();
    assert_eq!(
        tonic::Status::from_header_map(&trailers).unwrap().code(),
        Code::DeadlineExceeded
    );
    drop(raw);
    driver.abort();
    h.close().await;
}
