use crate::{
    config::Config,
    ports::{Backend, Input},
};
use std::{collections::BTreeMap, time::Duration};
use tonic::{
    Request, Response, Status, Streaming,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
use whispers_proto::{stt, tts};

pub struct GrpcBackend {
    channels: BTreeMap<String, Channel>,
    max: usize,
}

impl GrpcBackend {
    pub fn new(config: &Config) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let mut channels = BTreeMap::new();
        for target in config.routes.stt.values().chain(config.routes.tts.values()) {
            if channels.contains_key(target) {
                continue;
            }
            let mut endpoint = Endpoint::from_shared(target.clone())?
                .connect_timeout(Duration::from_millis(config.limits.connect_timeout_ms));
            if target.starts_with("https:") {
                endpoint = endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?;
            }
            channels.insert(target.clone(), endpoint.connect_lazy());
        }
        Ok(Self {
            channels,
            max: config.limits.max_message_bytes,
        })
    }
    fn stt(&self, target: &str) -> stt::speech_client::SpeechClient<Channel> {
        stt::speech_client::SpeechClient::new(self.channels[target].clone())
            .max_decoding_message_size(self.max)
            .max_encoding_message_size(self.max)
    }
    fn tts(&self, target: &str) -> tts::text_to_speech_client::TextToSpeechClient<Channel> {
        tts::text_to_speech_client::TextToSpeechClient::new(self.channels[target].clone())
            .max_decoding_message_size(self.max)
            .max_encoding_message_size(self.max)
    }
}

#[tonic::async_trait]
impl Backend for GrpcBackend {
    async fn recognize(
        &self,
        target: &str,
        request: Request<stt::RecognizeRequest>,
    ) -> Result<Response<stt::RecognizeResponse>, Status> {
        self.stt(target).recognize(request).await
    }
    async fn synthesize(
        &self,
        target: &str,
        request: Request<tts::SynthesizeSpeechRequest>,
    ) -> Result<Response<tts::SynthesizeSpeechResponse>, Status> {
        self.tts(target).synthesize_speech(request).await
    }
    async fn recognize_stream(
        &self,
        target: &str,
        request: Request<Input<stt::StreamingRecognizeRequest>>,
    ) -> Result<Response<Streaming<stt::StreamingRecognizeResponse>>, Status> {
        self.stt(target).streaming_recognize(request).await
    }
    async fn synthesize_stream(
        &self,
        target: &str,
        request: Request<Input<tts::StreamingSynthesizeRequest>>,
    ) -> Result<Response<Streaming<tts::StreamingSynthesizeResponse>>, Status> {
        self.tts(target).streaming_synthesize(request).await
    }
}
