//! Deterministic wire fixtures, never inference. TTS bytes are deliberately not audio.
#![allow(dead_code)]

use futures_util::Stream;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Code, Request, Response, Status, metadata::MetadataMap};
use whispers_proto::{stt, tts};

pub const STT_MODEL: &str = "test-stt";
pub const TTS_MODEL: &str = "test-tts";
pub const BACKEND_ID: &str = "deterministic-fixture";
/// Exact audio bytes or text trigger an UNAVAILABLE status with binary details.
pub const FAIL: &[u8] = b"fixture:fail";
/// Exact audio bytes or text wait indefinitely until the caller cancels.
pub const WAIT: &[u8] = b"fixture:wait";
pub const ERROR_DETAILS: &[u8] = b"fixture-status-details";
pub const FINAL_TRANSCRIPT: &str = "fixture:final";
pub const FINAL_AUDIO: &[u8] = b"NOT-AUDIO:final";

#[derive(Clone, Debug, Default)]
pub struct Observation {
    pub traceparent: Option<String>,
    pub grpc_timeout: Option<String>,
    pub baggage: Option<String>,
    pub authorization: Option<String>,
}

#[derive(Clone, Default)]
pub struct Stats {
    pub active: Arc<AtomicUsize>,
    pub cancelled: Arc<AtomicUsize>,
    pub completed: Arc<AtomicUsize>,
    pub observations: Arc<Mutex<Vec<Observation>>>,
}

struct Guard {
    stats: Stats,
    done: bool,
}
impl Guard {
    fn new<T>(stats: &Stats, request: &Request<T>) -> Self {
        let value = |key| {
            request
                .metadata()
                .get(key)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        stats.observations.lock().unwrap().push(Observation {
            traceparent: value("traceparent"),
            grpc_timeout: value("grpc-timeout"),
            baggage: value("baggage"),
            authorization: value("authorization"),
        });
        stats.active.fetch_add(1, Ordering::SeqCst);
        Self {
            stats: stats.clone(),
            done: false,
        }
    }
    fn finish(&mut self) {
        self.done = true;
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        self.stats.active.fetch_sub(1, Ordering::SeqCst);
        let counter = if self.done {
            &self.stats.completed
        } else {
            &self.stats.cancelled
        };
        counter.fetch_add(1, Ordering::SeqCst);
    }
}

fn metadata() -> MetadataMap {
    let mut metadata = MetadataMap::new();
    metadata.insert("x-backend-id", BACKEND_ID.parse().unwrap());
    metadata
}
fn response<T>(body: T) -> Response<T> {
    let mut response = Response::new(body);
    *response.metadata_mut() = metadata();
    response
}
fn failure() -> Status {
    Status::with_details_and_metadata(
        Code::Unavailable,
        "deliberate fixture failure",
        ERROR_DETAILS.into(),
        metadata(),
    )
}
async fn check(bytes: &[u8]) -> Result<(), Status> {
    if bytes == FAIL {
        return Err(failure());
    }
    if bytes == WAIT {
        std::future::pending::<()>().await;
    }
    Ok(())
}

pub fn transcript(bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("fixture:{hex}")
}
pub fn synthetic_audio(bytes: &[u8]) -> Vec<u8> {
    [b"NOT-AUDIO:".as_slice(), bytes].concat()
}
pub type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

fn stream<I, O, D, E>(
    mut input: tonic::Streaming<I>,
    mut decode: D,
    encode: E,
    final_output: O,
    mut guard: Guard,
) -> Output<O>
where
    I: Send + 'static,
    O: Send + 'static,
    D: FnMut(I, bool) -> Result<Option<Vec<u8>>, Status> + Send + 'static,
    E: Fn(Vec<u8>) -> O + Send + Sync + 'static,
{
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        let work = async {
            let mut first = true;
            while let Some(message) = input.message().await? {
                let bytes = decode(message, first)?;
                first = false;
                if let Some(bytes) = bytes {
                    check(&bytes).await?;
                    if tx.send(Ok(encode(bytes))).await.is_err() {
                        return Ok::<_, Status>(false);
                    }
                }
            }
            if first {
                return Err(Status::invalid_argument("missing first config"));
            }
            if tx.send(Ok(final_output)).await.is_err() {
                return Ok(false);
            }
            // Tonic encodes an OK terminal status as successful wire trailers.
            Ok(tx
                .send(Err(Status::with_metadata(Code::Ok, "", metadata())))
                .await
                .is_ok())
        };
        tokio::select! {
            _ = tx.closed() => {},
            result = work => match result {
                Ok(true) => guard.finish(),
                Ok(false) => {},
                Err(status) => { if tx.send(Err(status)).await.is_ok() { guard.finish(); } },
            }
        }
    });
    Box::pin(ReceiverStream::new(rx))
}

#[derive(Clone, Default)]
pub struct Fixture {
    pub stats: Stats,
}

#[tonic::async_trait]
impl stt::speech_server::Speech for Fixture {
    async fn recognize(
        &self,
        request: Request<stt::RecognizeRequest>,
    ) -> Result<Response<stt::RecognizeResponse>, Status> {
        let mut guard = Guard::new(&self.stats, &request);
        let bytes = match request.into_inner().audio_source {
            Some(stt::recognize_request::AudioSource::Content(bytes)) => bytes,
            _ => return Err(Status::invalid_argument("fixture requires inline content")),
        };
        let result = check(&bytes).await;
        guard.finish();
        result?;
        Ok(response(stt::RecognizeResponse {
            results: vec![stt::SpeechRecognitionResult {
                alternatives: vec![stt::SpeechRecognitionAlternative {
                    transcript: transcript(&bytes),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }))
    }
    type StreamingRecognizeStream = Output<stt::StreamingRecognizeResponse>;
    async fn streaming_recognize(
        &self,
        request: Request<tonic::Streaming<stt::StreamingRecognizeRequest>>,
    ) -> Result<Response<Self::StreamingRecognizeStream>, Status> {
        let guard = Guard::new(&self.stats, &request);
        let encode = |text: String, is_final| stt::StreamingRecognizeResponse {
            results: vec![stt::StreamingRecognitionResult {
                alternatives: vec![stt::SpeechRecognitionAlternative {
                    transcript: text,
                    ..Default::default()
                }],
                is_final,
                ..Default::default()
            }],
            ..Default::default()
        };
        Ok(response(stream(
            request.into_inner(),
            |message, first| {
                use stt::streaming_recognize_request::StreamingRequest::*;
                match (first, message.streaming_request) {
                    (true, Some(StreamingConfig(_))) => Ok(None),
                    (false, Some(Audio(bytes))) => Ok(Some(bytes)),
                    _ => Err(Status::invalid_argument(
                        "expected first config then audio only",
                    )),
                }
            },
            move |bytes| encode(transcript(&bytes), false),
            encode(FINAL_TRANSCRIPT.into(), true),
            guard,
        )))
    }
    async fn create_recognizer(
        &self,
        _: Request<stt::CreateRecognizerRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn list_recognizers(
        &self,
        _: Request<stt::ListRecognizersRequest>,
    ) -> Result<Response<stt::ListRecognizersResponse>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn get_recognizer(
        &self,
        _: Request<stt::GetRecognizerRequest>,
    ) -> Result<Response<stt::Recognizer>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn update_recognizer(
        &self,
        _: Request<stt::UpdateRecognizerRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn delete_recognizer(
        &self,
        _: Request<stt::DeleteRecognizerRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn undelete_recognizer(
        &self,
        _: Request<stt::UndeleteRecognizerRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn batch_recognize(
        &self,
        _: Request<stt::BatchRecognizeRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn get_config(
        &self,
        _: Request<stt::GetConfigRequest>,
    ) -> Result<Response<stt::Config>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn update_config(
        &self,
        _: Request<stt::UpdateConfigRequest>,
    ) -> Result<Response<stt::Config>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn create_custom_class(
        &self,
        _: Request<stt::CreateCustomClassRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn list_custom_classes(
        &self,
        _: Request<stt::ListCustomClassesRequest>,
    ) -> Result<Response<stt::ListCustomClassesResponse>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn get_custom_class(
        &self,
        _: Request<stt::GetCustomClassRequest>,
    ) -> Result<Response<stt::CustomClass>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn update_custom_class(
        &self,
        _: Request<stt::UpdateCustomClassRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn delete_custom_class(
        &self,
        _: Request<stt::DeleteCustomClassRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn undelete_custom_class(
        &self,
        _: Request<stt::UndeleteCustomClassRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn create_phrase_set(
        &self,
        _: Request<stt::CreatePhraseSetRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn list_phrase_sets(
        &self,
        _: Request<stt::ListPhraseSetsRequest>,
    ) -> Result<Response<stt::ListPhraseSetsResponse>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn get_phrase_set(
        &self,
        _: Request<stt::GetPhraseSetRequest>,
    ) -> Result<Response<stt::PhraseSet>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn update_phrase_set(
        &self,
        _: Request<stt::UpdatePhraseSetRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn delete_phrase_set(
        &self,
        _: Request<stt::DeletePhraseSetRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn undelete_phrase_set(
        &self,
        _: Request<stt::UndeletePhraseSetRequest>,
    ) -> Result<Response<whispers_proto::google::longrunning::Operation>, Status> {
        Err(Status::unimplemented("fixture"))
    }
}

#[tonic::async_trait]
impl tts::text_to_speech_server::TextToSpeech for Fixture {
    async fn list_voices(
        &self,
        _: Request<tts::ListVoicesRequest>,
    ) -> Result<Response<tts::ListVoicesResponse>, Status> {
        Err(Status::unimplemented("fixture"))
    }
    async fn synthesize_speech(
        &self,
        request: Request<tts::SynthesizeSpeechRequest>,
    ) -> Result<Response<tts::SynthesizeSpeechResponse>, Status> {
        let mut guard = Guard::new(&self.stats, &request);
        let bytes = match request.into_inner().input.and_then(|i| i.input_source) {
            Some(tts::synthesis_input::InputSource::Text(text)) => text.into_bytes(),
            _ => return Err(Status::invalid_argument("fixture requires text")),
        };
        let result = check(&bytes).await;
        guard.finish();
        result?;
        Ok(response(tts::SynthesizeSpeechResponse {
            audio_content: synthetic_audio(&bytes),
        }))
    }
    type StreamingSynthesizeStream = Output<tts::StreamingSynthesizeResponse>;
    async fn streaming_synthesize(
        &self,
        request: Request<tonic::Streaming<tts::StreamingSynthesizeRequest>>,
    ) -> Result<Response<Self::StreamingSynthesizeStream>, Status> {
        let guard = Guard::new(&self.stats, &request);
        Ok(response(stream(
            request.into_inner(),
            |message, first| {
                use tts::streaming_synthesize_request::StreamingRequest::*;
                match (first, message.streaming_request) {
                    (true, Some(StreamingConfig(_))) => Ok(None),
                    (false, Some(Input(input))) => match input.input_source {
                        Some(tts::streaming_synthesis_input::InputSource::Text(text)) => {
                            Ok(Some(text.into_bytes()))
                        }
                        _ => Err(Status::invalid_argument("fixture requires text")),
                    },
                    _ => Err(Status::invalid_argument(
                        "expected first config then text only",
                    )),
                }
            },
            |bytes| tts::StreamingSynthesizeResponse {
                audio_content: synthetic_audio(&bytes),
            },
            tts::StreamingSynthesizeResponse {
                audio_content: FINAL_AUDIO.to_vec(),
            },
            guard,
        )))
    }
}

#[derive(Clone, Copy)]
pub enum Kind {
    Stt,
    Tts,
}
pub async fn serve(
    listener: TcpListener,
    kind: Kind,
    stats: Stats,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), tonic::transport::Error> {
    use tonic_health::ServingStatus;
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", ServingStatus::Serving)
        .await;
    let fixture = Fixture { stats };
    let incoming = TcpListenerStream::new(listener);
    match kind {
        Kind::Stt => {
            reporter
                .set_serving::<stt::speech_server::SpeechServer<Fixture>>()
                .await;
            tonic::transport::Server::builder()
                .add_service(health)
                .add_service(stt::speech_server::SpeechServer::new(fixture))
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await
        }
        Kind::Tts => {
            reporter
                .set_serving::<tts::text_to_speech_server::TextToSpeechServer<Fixture>>()
                .await;
            tonic::transport::Server::builder()
                .add_service(health)
                .add_service(tts::text_to_speech_server::TextToSpeechServer::new(fixture))
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await
        }
    }
}

pub struct RunningFixture {
    pub endpoint: String,
    pub stats: Stats,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
}
impl RunningFixture {
    pub async fn start(kind: Kind) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let stats = Stats::default();
        let (tx, rx) = oneshot::channel();
        let task = tokio::spawn(serve(listener, kind, stats.clone(), async {
            let _ = rx.await;
        }));
        Ok(Self {
            endpoint,
            stats,
            shutdown: Some(tx),
            task: Some(task),
        })
    }
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            task.await.unwrap().unwrap();
        }
    }
}
impl Drop for RunningFixture {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;
const SMOKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

pub async fn smoke_stt(endpoint: &str) -> TestResult {
    use stt::streaming_recognize_request::StreamingRequest;
    let mut client = stt::speech_client::SpeechClient::connect(endpoint.to_owned()).await?;
    let config = stt::RecognitionConfig {
        model: STT_MODEL.into(),
        ..Default::default()
    };
    let result = client
        .recognize(stt::RecognizeRequest {
            config: Some(config.clone()),
            audio_source: Some(stt::recognize_request::AudioSource::Content(
                b"one".to_vec(),
            )),
            ..Default::default()
        })
        .await?;
    assert_eq!(result.metadata().get("x-backend-id").unwrap(), BACKEND_ID);
    assert_eq!(
        result.into_inner().results[0].alternatives[0].transcript,
        transcript(b"one")
    );
    let (tx, rx) = mpsc::channel(8);
    tx.send(stt::StreamingRecognizeRequest {
        streaming_request: Some(StreamingRequest::StreamingConfig(
            stt::StreamingRecognitionConfig {
                config: Some(config),
                ..Default::default()
            },
        )),
        ..Default::default()
    })
    .await?;
    tx.send(stt::StreamingRecognizeRequest {
        streaming_request: Some(StreamingRequest::Audio(b"one".to_vec())),
        ..Default::default()
    })
    .await?;
    let response = tokio::time::timeout(
        SMOKE_TIMEOUT,
        client.streaming_recognize(ReceiverStream::new(rx)),
    )
    .await??;
    assert_eq!(response.metadata().get("x-backend-id").unwrap(), BACKEND_ID);
    let mut output = response.into_inner();
    // The sender is still open: this proves genuine full-duplex behavior.
    let first = tokio::time::timeout(SMOKE_TIMEOUT, output.message())
        .await??
        .ok_or("missing first STT output")?;
    assert_eq!(
        first.results[0].alternatives[0].transcript,
        transcript(b"one")
    );
    assert!(!first.results[0].is_final);
    tx.send(stt::StreamingRecognizeRequest {
        streaming_request: Some(StreamingRequest::Audio(b"two".to_vec())),
        ..Default::default()
    })
    .await?;
    drop(tx);
    let second = output.message().await?.ok_or("missing second STT output")?;
    assert_eq!(
        second.results[0].alternatives[0].transcript,
        transcript(b"two")
    );
    let final_output = output.message().await?.ok_or("missing final STT output")?;
    assert_eq!(
        final_output.results[0].alternatives[0].transcript,
        FINAL_TRANSCRIPT
    );
    assert!(final_output.results[0].is_final);
    assert!(output.message().await?.is_none());
    assert_eq!(
        output
            .trailers()
            .await?
            .ok_or("missing STT trailers")?
            .get("x-backend-id")
            .unwrap(),
        BACKEND_ID
    );
    Ok(())
}

pub async fn smoke_tts(endpoint: &str) -> TestResult {
    use tts::streaming_synthesize_request::StreamingRequest;
    let mut client =
        tts::text_to_speech_client::TextToSpeechClient::connect(endpoint.to_owned()).await?;
    let voice = tts::VoiceSelectionParams {
        model_name: TTS_MODEL.into(),
        ..Default::default()
    };
    let result = client
        .synthesize_speech(tts::SynthesizeSpeechRequest {
            voice: Some(voice.clone()),
            input: Some(tts::SynthesisInput {
                input_source: Some(tts::synthesis_input::InputSource::Text("one".into())),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await?;
    assert_eq!(result.metadata().get("x-backend-id").unwrap(), BACKEND_ID);
    assert_eq!(result.into_inner().audio_content, synthetic_audio(b"one"));
    let (tx, rx) = mpsc::channel(8);
    tx.send(tts::StreamingSynthesizeRequest {
        streaming_request: Some(StreamingRequest::StreamingConfig(
            tts::StreamingSynthesizeConfig {
                voice: Some(voice),
                ..Default::default()
            },
        )),
    })
    .await?;
    let chunk = |text: &str| tts::StreamingSynthesizeRequest {
        streaming_request: Some(StreamingRequest::Input(tts::StreamingSynthesisInput {
            input_source: Some(tts::streaming_synthesis_input::InputSource::Text(
                text.into(),
            )),
            ..Default::default()
        })),
    };
    tx.send(chunk("one")).await?;
    let response = tokio::time::timeout(
        SMOKE_TIMEOUT,
        client.streaming_synthesize(ReceiverStream::new(rx)),
    )
    .await??;
    assert_eq!(response.metadata().get("x-backend-id").unwrap(), BACKEND_ID);
    let mut output = response.into_inner();
    let first = tokio::time::timeout(SMOKE_TIMEOUT, output.message())
        .await??
        .ok_or("missing first TTS output")?;
    assert_eq!(first.audio_content, synthetic_audio(b"one"));
    tx.send(chunk("two")).await?;
    drop(tx);
    assert_eq!(
        output
            .message()
            .await?
            .ok_or("missing second TTS output")?
            .audio_content,
        synthetic_audio(b"two")
    );
    assert_eq!(
        output
            .message()
            .await?
            .ok_or("missing final TTS output")?
            .audio_content,
        FINAL_AUDIO
    );
    assert!(output.message().await?.is_none());
    assert_eq!(
        output
            .trailers()
            .await?
            .ok_or("missing TTS trailers")?
            .get("x-backend-id")
            .unwrap(),
        BACKEND_ID
    );
    Ok(())
}

pub async fn smoke(endpoint: &str) -> TestResult {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        smoke_stt(endpoint).await?;
        smoke_tts(endpoint).await
    })
    .await?
}
