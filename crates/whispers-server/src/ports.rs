use futures_util::Stream;
use std::pin::Pin;
use tonic::{Request, Response, Status, Streaming};
use whispers_proto::{stt, tts};

pub type Input<T> = tokio_stream::wrappers::ReceiverStream<T>;
pub type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
pub trait Backend: Send + Sync + 'static {
    async fn recognize(
        &self,
        target: &str,
        request: Request<stt::RecognizeRequest>,
    ) -> Result<Response<stt::RecognizeResponse>, Status>;
    async fn synthesize(
        &self,
        target: &str,
        request: Request<tts::SynthesizeSpeechRequest>,
    ) -> Result<Response<tts::SynthesizeSpeechResponse>, Status>;
    async fn recognize_stream(
        &self,
        target: &str,
        request: Request<Input<stt::StreamingRecognizeRequest>>,
    ) -> Result<Response<Streaming<stt::StreamingRecognizeResponse>>, Status>;
    async fn synthesize_stream(
        &self,
        target: &str,
        request: Request<Input<tts::StreamingSynthesizeRequest>>,
    ) -> Result<Response<Streaming<tts::StreamingSynthesizeResponse>>, Status>;
}
