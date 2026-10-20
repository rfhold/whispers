use std::{pin::Pin, sync::Arc, time::Duration};

use futures_util::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use whispers_proto::tts::{self, *};

use crate::{
    application::{Admission, Application},
    validation,
};

#[derive(Clone)]
pub struct Service(pub Arc<Application>);

pub(crate) fn timeout(
    headers: &tonic::codegen::http::HeaderMap,
    maximum: u64,
) -> Result<Duration, Status> {
    let limit = Duration::from_secs(maximum);
    let Some(value) = headers.get("grpc-timeout") else {
        return Ok(limit);
    };
    let value = value.to_str().map_err(|_| validation::invalid())?;
    if value.len() < 2 || value.len() > 9 {
        return Err(validation::invalid());
    }
    let (number, unit) = value.split_at(value.len() - 1);
    let number: u64 = number.parse().map_err(|_| validation::invalid())?;
    let duration = match unit {
        "H" => Duration::from_secs(number * 3600),
        "M" => Duration::from_secs(number * 60),
        "S" => Duration::from_secs(number),
        "m" => Duration::from_millis(number),
        "u" => Duration::from_micros(number),
        "n" => Duration::from_nanos(number),
        _ => return Err(validation::invalid()),
    };
    Ok(duration.min(limit))
}

fn admission<T>(request: &Request<T>) -> Result<Arc<Admission>, Status> {
    request
        .extensions()
        .get::<Arc<Admission>>()
        .cloned()
        .ok_or_else(|| Status::internal("header admission missing"))
}

fn context<T>(request: &Request<T>) {
    if let Some(value) = request
        .metadata()
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
    {
        let parts: Vec<_> = value.split('-').collect();
        if parts.len() == 4
            && parts[0] == "00"
            && parts[1].len() == 32
            && parts[2].len() == 16
            && parts[3].len() == 2
            && parts.iter().all(|p| {
                p.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            && parts[1].bytes().any(|b| b != b'0')
            && parts[2].bytes().any(|b| b != b'0')
        {
            eprintln!("{{\"event\":\"request_context\",\"traceparent\":\"{value}\"}}");
        }
    }
}

#[tonic::async_trait]
impl tts::text_to_speech_server::TextToSpeech for Service {
    async fn list_voices(
        &self,
        _: Request<ListVoicesRequest>,
    ) -> Result<Response<ListVoicesResponse>, Status> {
        Err(Status::unimplemented("voice discovery not supported"))
    }

    async fn synthesize_speech(
        &self,
        request: Request<SynthesizeSpeechRequest>,
    ) -> Result<Response<SynthesizeSpeechResponse>, Status> {
        let admission = admission(&request)?;
        context(&request);
        let request = request.into_inner();
        validation::voice(request.voice.as_ref(), &self.0.config.default_voice)?;
        validation::audio(request.audio_config.as_ref())?;
        if request.advanced_voice_options.is_some() {
            return Err(validation::invalid());
        }
        let input = request.input.ok_or_else(validation::invalid)?;
        if input.prompt.is_some() || input.custom_pronunciations.is_some() {
            return Err(validation::invalid());
        }
        let Some(synthesis_input::InputSource::Text(text)) = input.input_source else {
            return Err(validation::invalid());
        };
        validation::text(&text)?;
        if text.trim().is_empty() || text.len() > self.0.config.max_text_bytes {
            return Err(validation::invalid());
        }
        let mut audio = self
            .0
            .launch(futures_util::stream::iter([Ok(text)]), admission);
        let mut pcm = Vec::new();
        while let Some(frame) = audio.next().await {
            pcm.extend(frame?);
        }
        Ok(Response::new(SynthesizeSpeechResponse {
            audio_content: validation::wav(pcm),
        }))
    }

    type StreamingSynthesizeStream =
        Pin<Box<dyn Stream<Item = Result<StreamingSynthesizeResponse, Status>> + Send>>;

    async fn streaming_synthesize(
        &self,
        request: Request<Streaming<StreamingSynthesizeRequest>>,
    ) -> Result<Response<Self::StreamingSynthesizeStream>, Status> {
        let admission = admission(&request)?;
        context(&request);
        let mut stream = request.into_inner();
        let first = tokio::time::timeout_at(admission.end, stream.message())
            .await
            .map_err(|_| Status::deadline_exceeded("initial configuration deadline"))??
            .ok_or_else(validation::invalid)?;
        let Some(streaming_synthesize_request::StreamingRequest::StreamingConfig(config)) =
            first.streaming_request
        else {
            return Err(validation::invalid());
        };
        validation::streaming(&config, &self.0.config.default_voice)?;
        let input = stream.map(|value| {
            let value = value?;
            let Some(streaming_synthesize_request::StreamingRequest::Input(input)) =
                value.streaming_request
            else {
                return Err(validation::invalid());
            };
            if input.prompt.is_some() {
                return Err(validation::invalid());
            }
            let Some(streaming_synthesis_input::InputSource::Text(text)) = input.input_source
            else {
                return Err(validation::invalid());
            };
            Ok(text)
        });
        let audio = self.0.launch(input, admission);
        let responses = audio
            .map(|frame| frame.map(|audio_content| StreamingSynthesizeResponse { audio_content }));
        Ok(Response::new(Box::pin(responses)))
    }
}
