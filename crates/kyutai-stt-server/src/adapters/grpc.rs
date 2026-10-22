use std::pin::Pin;

use futures_util::{Stream, StreamExt};
use tonic::{Request, Response, Status, metadata::MetadataMap};
use whispers_proto::{
    google::longrunning::Operation,
    stt::{self, speech_server::Speech},
};

use crate::application::Application;
use crate::ports::{Error, ErrorKind};

impl From<Error> for Status {
    fn from(error: Error) -> Self {
        let code = match error.kind {
            ErrorKind::InvalidArgument => tonic::Code::InvalidArgument,
            ErrorKind::ResourceExhausted => tonic::Code::ResourceExhausted,
            ErrorKind::Unavailable => tonic::Code::Unavailable,
            ErrorKind::Internal => tonic::Code::Internal,
            ErrorKind::Cancelled => tonic::Code::Cancelled,
            ErrorKind::DeadlineExceeded => tonic::Code::DeadlineExceeded,
        };
        Status::new(code, error.message)
    }
}

impl From<Status> for Error {
    fn from(status: Status) -> Self {
        match status.code() {
            tonic::Code::DeadlineExceeded => {
                Error::deadline_exceeded("audio transport deadline exceeded")
            }
            tonic::Code::ResourceExhausted => {
                Error::resource_exhausted("audio transport limit exceeded")
            }
            _ => Error::cancelled("audio transport closed"),
        }
    }
}

#[derive(Clone)]
pub struct Grpc {
    pub app: Application,
}

pub fn validate_config(
    config: Option<&stt::RecognitionConfig>,
    model_id: &str,
) -> Result<(), Status> {
    let config = config.ok_or_else(|| Status::invalid_argument("recognition config required"))?;
    if config.model.is_empty() {
        return Err(Status::invalid_argument("config.model required"));
    }
    if config.model != model_id {
        return Err(Status::not_found("unknown model"));
    }
    if !config.language_codes.is_empty()
        && config.language_codes != ["en-US"]
        && config.language_codes != ["en"]
    {
        return Err(Status::invalid_argument("only English supported"));
    }
    if config
        .features
        .as_ref()
        .is_some_and(|f| f != &stt::RecognitionFeatures::default())
        || config.adaptation.is_some()
        || config.transcript_normalization.is_some()
        || config.translation_config.is_some()
        || config.denoiser_config.is_some()
    {
        return Err(Status::invalid_argument("recognition options unsupported"));
    }
    match config.decoding_config {
        Some(stt::recognition_config::DecodingConfig::ExplicitDecodingConfig(decoding))
            if decoding.encoding
                == stt::explicit_decoding_config::AudioEncoding::Linear16 as i32
                && decoding.sample_rate_hertz == 24_000
                && decoding.audio_channel_count == 1 =>
        {
            Ok(())
        }
        _ => Err(Status::invalid_argument(
            "requires explicit LINEAR16 mono 24000 Hz",
        )),
    }
}

fn continuity<T>(response: &mut Response<T>, metadata: &MetadataMap) {
    for key in ["traceparent", "tracestate"] {
        if let Some(value) = metadata
            .get(key)
            .filter(|v| v.as_encoded_bytes().len() <= 512)
        {
            response.metadata_mut().insert(key, value.clone());
        }
    }
}

#[tonic::async_trait]
impl Speech for Grpc {
    async fn recognize(
        &self,
        request: Request<stt::RecognizeRequest>,
    ) -> Result<Response<stt::RecognizeResponse>, Status> {
        let admission = request
            .extensions()
            .get::<crate::runtime::Admission>()
            .cloned()
            .ok_or_else(|| Status::internal("HTTP admission missing"))?;
        let metadata = request.metadata().clone();
        let request = request.into_inner();
        validate_config(request.config.as_ref(), &self.app.config.model_id)?;
        if request.config_mask.is_some() {
            return Err(Status::invalid_argument("config_mask unsupported"));
        }
        let Some(stt::recognize_request::AudioSource::Content(audio)) = request.audio_source else {
            return Err(Status::invalid_argument(
                "inline audio content required; URI fetch unsupported",
            ));
        };
        if audio.is_empty() || !audio.len().is_multiple_of(2) {
            return Err(Status::invalid_argument(
                "nonempty complete LINEAR16 samples required",
            ));
        }
        if audio.len() > self.app.config.max_audio_bytes() {
            return Err(Status::resource_exhausted("audio duration limit exceeded"));
        }
        let mut output = self.app.start(
            Box::pin(futures_util::stream::once(async { Ok(audio) })),
            admission
                .end
                .saturating_duration_since(tokio::time::Instant::now()),
            false,
            admission.permit,
        );
        let (text, _) = output
            .recv()
            .await
            .ok_or_else(|| Status::internal("inference response absent"))??;
        let mut response = Response::new(stt::RecognizeResponse {
            results: vec![stt::SpeechRecognitionResult {
                alternatives: vec![stt::SpeechRecognitionAlternative {
                    transcript: text,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        });
        continuity(&mut response, &metadata);
        Ok(response)
    }

    type StreamingRecognizeStream =
        Pin<Box<dyn Stream<Item = Result<stt::StreamingRecognizeResponse, Status>> + Send>>;

    async fn streaming_recognize(
        &self,
        request: Request<tonic::Streaming<stt::StreamingRecognizeRequest>>,
    ) -> Result<Response<Self::StreamingRecognizeStream>, Status> {
        let admission = request
            .extensions()
            .get::<crate::runtime::Admission>()
            .cloned()
            .ok_or_else(|| Status::internal("HTTP admission missing"))?;
        let metadata = request.metadata().clone();
        let mut input = request.into_inner();
        let first = tokio::select! {
            result = tokio::time::timeout_at(admission.end, input.message()) => result.map_err(|_| Status::deadline_exceeded("initial config deadline exceeded"))??,
            _ = self.app.shutdown.cancelled() => return Err(Status::unavailable("server shutting down")),
        }.ok_or_else(|| Status::invalid_argument("first config required"))?;
        let Some(stt::streaming_recognize_request::StreamingRequest::StreamingConfig(config)) =
            first.streaming_request
        else {
            return Err(Status::invalid_argument(
                "first request must contain config, not audio",
            ));
        };
        let mut recognition = config.config.clone();
        let diarization = recognition
            .as_mut()
            .and_then(|c| c.features.as_mut())
            .and_then(|f| f.diarization_config.take());
        if let Some(d) = &diarization {
            if d.min_speaker_count != 0 || d.max_speaker_count != 0 {
                return Err(Status::invalid_argument(
                    "speaker count constraints unsupported",
                ));
            }
            if self.app.config.diarization.is_none() {
                return Err(Status::invalid_argument("diarization disabled"));
            }
        }
        validate_config(recognition.as_ref(), &self.app.config.model_id)?;
        if config.config_mask.is_some() {
            return Err(Status::invalid_argument("config_mask unsupported"));
        }
        let features = config.streaming_features.unwrap_or_default();
        if features.enable_voice_activity_events
            || features.voice_activity_timeout.is_some()
            || features.endpointing_sensitivity != 0
        {
            return Err(Status::invalid_argument("streaming option unsupported"));
        }
        let input = input.map(|message| -> Result<Vec<u8>, Error> {
            let message = message?;
            if !message.recognizer.is_empty() {
                return Err(Error::invalid_argument(
                    "recognizer only permitted in first request",
                ));
            }
            match message.streaming_request {
                Some(stt::streaming_recognize_request::StreamingRequest::Audio(audio))
                    if audio.len() <= 15_360 =>
                {
                    Ok(audio)
                }
                Some(stt::streaming_recognize_request::StreamingRequest::Audio(_)) => Err(
                    Error::resource_exhausted("streaming audio message exceeds 15 KiB"),
                ),
                _ => Err(Error::invalid_argument(
                    "only audio permitted after first config",
                )),
            }
        });
        let timeout = admission
            .end
            .saturating_duration_since(tokio::time::Instant::now());
        let stream: Pin<
            Box<dyn Stream<Item = Result<stt::StreamingRecognizeResponse, Status>> + Send>,
        > = if diarization.is_some() {
            let output = self.app.start_diarization(
                Box::pin(input),
                timeout,
                features.interim_results,
                admission.permit,
            );
            Box::pin(
                tokio_stream::wrappers::ReceiverStream::new(output)
                    .map(|result| result.map(|r| r.response()).map_err(Status::from)),
            )
        } else {
            let output = self.app.start(
                Box::pin(input),
                admission
                    .end
                    .saturating_duration_since(tokio::time::Instant::now()),
                features.interim_results,
                admission.permit,
            );
            let stream = tokio_stream::wrappers::ReceiverStream::new(output).map(|result| {
                result.map_err(Status::from).map(|(text, is_final)| {
                    stt::StreamingRecognizeResponse {
                        results: vec![stt::StreamingRecognitionResult {
                            alternatives: vec![stt::SpeechRecognitionAlternative {
                                transcript: text,
                                ..Default::default()
                            }],
                            is_final,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }
                })
            });
            Box::pin(stream)
        };
        let mut response = Response::new(stream);
        continuity(&mut response, &metadata);
        Ok(response)
    }

    async fn create_recognizer(
        &self,
        _: Request<stt::CreateRecognizerRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("CreateRecognizer unsupported"))
    }
    async fn list_recognizers(
        &self,
        _: Request<stt::ListRecognizersRequest>,
    ) -> Result<Response<stt::ListRecognizersResponse>, Status> {
        Err(Status::unimplemented("ListRecognizers unsupported"))
    }
    async fn get_recognizer(
        &self,
        _: Request<stt::GetRecognizerRequest>,
    ) -> Result<Response<stt::Recognizer>, Status> {
        Err(Status::unimplemented("GetRecognizer unsupported"))
    }
    async fn update_recognizer(
        &self,
        _: Request<stt::UpdateRecognizerRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("UpdateRecognizer unsupported"))
    }
    async fn delete_recognizer(
        &self,
        _: Request<stt::DeleteRecognizerRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("DeleteRecognizer unsupported"))
    }
    async fn undelete_recognizer(
        &self,
        _: Request<stt::UndeleteRecognizerRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("UndeleteRecognizer unsupported"))
    }
    async fn batch_recognize(
        &self,
        _: Request<stt::BatchRecognizeRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("BatchRecognize unsupported"))
    }
    async fn get_config(
        &self,
        _: Request<stt::GetConfigRequest>,
    ) -> Result<Response<stt::Config>, Status> {
        Err(Status::unimplemented("GetConfig unsupported"))
    }
    async fn update_config(
        &self,
        _: Request<stt::UpdateConfigRequest>,
    ) -> Result<Response<stt::Config>, Status> {
        Err(Status::unimplemented("UpdateConfig unsupported"))
    }
    async fn create_custom_class(
        &self,
        _: Request<stt::CreateCustomClassRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("CreateCustomClass unsupported"))
    }
    async fn list_custom_classes(
        &self,
        _: Request<stt::ListCustomClassesRequest>,
    ) -> Result<Response<stt::ListCustomClassesResponse>, Status> {
        Err(Status::unimplemented("ListCustomClasses unsupported"))
    }
    async fn get_custom_class(
        &self,
        _: Request<stt::GetCustomClassRequest>,
    ) -> Result<Response<stt::CustomClass>, Status> {
        Err(Status::unimplemented("GetCustomClass unsupported"))
    }
    async fn update_custom_class(
        &self,
        _: Request<stt::UpdateCustomClassRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("UpdateCustomClass unsupported"))
    }
    async fn delete_custom_class(
        &self,
        _: Request<stt::DeleteCustomClassRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("DeleteCustomClass unsupported"))
    }
    async fn undelete_custom_class(
        &self,
        _: Request<stt::UndeleteCustomClassRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("UndeleteCustomClass unsupported"))
    }
    async fn create_phrase_set(
        &self,
        _: Request<stt::CreatePhraseSetRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("CreatePhraseSet unsupported"))
    }
    async fn list_phrase_sets(
        &self,
        _: Request<stt::ListPhraseSetsRequest>,
    ) -> Result<Response<stt::ListPhraseSetsResponse>, Status> {
        Err(Status::unimplemented("ListPhraseSets unsupported"))
    }
    async fn get_phrase_set(
        &self,
        _: Request<stt::GetPhraseSetRequest>,
    ) -> Result<Response<stt::PhraseSet>, Status> {
        Err(Status::unimplemented("GetPhraseSet unsupported"))
    }
    async fn update_phrase_set(
        &self,
        _: Request<stt::UpdatePhraseSetRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("UpdatePhraseSet unsupported"))
    }
    async fn delete_phrase_set(
        &self,
        _: Request<stt::DeletePhraseSetRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("DeletePhraseSet unsupported"))
    }
    async fn undelete_phrase_set(
        &self,
        _: Request<stt::UndeletePhraseSetRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("UndeletePhraseSet unsupported"))
    }
}
