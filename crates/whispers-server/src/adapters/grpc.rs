use crate::{application::Router, ports::Output};
use tonic::{Request, Response, Status, Streaming};
use whispers_proto::{google::longrunning::Operation, stt, tts};

#[derive(Clone)]
pub struct GrpcRouter(pub Router);

macro_rules! speech_impl {
    ($( $method:ident($input:ident) -> $output:ty; )*) => {
        #[tonic::async_trait]
        impl stt::speech_server::Speech for GrpcRouter {
            type StreamingRecognizeStream = Output<stt::StreamingRecognizeResponse>;
            async fn recognize(&self, request: Request<stt::RecognizeRequest>) -> Result<Response<stt::RecognizeResponse>, Status> {
                self.0.recognize(request).await
            }
            async fn streaming_recognize(&self, request: Request<Streaming<stt::StreamingRecognizeRequest>>) -> Result<Response<Self::StreamingRecognizeStream>, Status> {
                self.0.recognize_stream(request).await
            }
            $(async fn $method(&self, _: Request<stt::$input>) -> Result<Response<$output>, Status> {
                Err(Status::unimplemented("RPC not supported by router"))
            })*
        }
    }
}
speech_impl! {
    create_recognizer(CreateRecognizerRequest) -> Operation;
    list_recognizers(ListRecognizersRequest) -> stt::ListRecognizersResponse;
    get_recognizer(GetRecognizerRequest) -> stt::Recognizer;
    update_recognizer(UpdateRecognizerRequest) -> Operation;
    delete_recognizer(DeleteRecognizerRequest) -> Operation;
    undelete_recognizer(UndeleteRecognizerRequest) -> Operation;
    batch_recognize(BatchRecognizeRequest) -> Operation;
    get_config(GetConfigRequest) -> stt::Config;
    update_config(UpdateConfigRequest) -> stt::Config;
    create_custom_class(CreateCustomClassRequest) -> Operation;
    list_custom_classes(ListCustomClassesRequest) -> stt::ListCustomClassesResponse;
    get_custom_class(GetCustomClassRequest) -> stt::CustomClass;
    update_custom_class(UpdateCustomClassRequest) -> Operation;
    delete_custom_class(DeleteCustomClassRequest) -> Operation;
    undelete_custom_class(UndeleteCustomClassRequest) -> Operation;
    create_phrase_set(CreatePhraseSetRequest) -> Operation;
    list_phrase_sets(ListPhraseSetsRequest) -> stt::ListPhraseSetsResponse;
    get_phrase_set(GetPhraseSetRequest) -> stt::PhraseSet;
    update_phrase_set(UpdatePhraseSetRequest) -> Operation;
    delete_phrase_set(DeletePhraseSetRequest) -> Operation;
    undelete_phrase_set(UndeletePhraseSetRequest) -> Operation;
}

#[tonic::async_trait]
impl tts::text_to_speech_server::TextToSpeech for GrpcRouter {
    type StreamingSynthesizeStream = Output<tts::StreamingSynthesizeResponse>;
    async fn list_voices(
        &self,
        _: Request<tts::ListVoicesRequest>,
    ) -> Result<Response<tts::ListVoicesResponse>, Status> {
        Err(Status::unimplemented("RPC not supported by router"))
    }
    async fn synthesize_speech(
        &self,
        request: Request<tts::SynthesizeSpeechRequest>,
    ) -> Result<Response<tts::SynthesizeSpeechResponse>, Status> {
        self.0.synthesize(request).await
    }
    async fn streaming_synthesize(
        &self,
        request: Request<Streaming<tts::StreamingSynthesizeRequest>>,
    ) -> Result<Response<Self::StreamingSynthesizeStream>, Status> {
        self.0.synthesize_stream(request).await
    }
}
