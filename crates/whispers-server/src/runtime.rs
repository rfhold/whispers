use crate::{
    adapters::{grpc::GrpcRouter, upstream::GrpcBackend},
    application::Router,
    config::Config,
};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;
use tower::ServiceExt;
use tracing::instrument::WithSubscriber;
use whispers_proto::{FILE_DESCRIPTOR_SET, stt, tts};
use whispers_transport::{CancelOnDrop, Event, Executor, Input, Observer};

struct Lease(crate::application::Admission);
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.release();
    }
}

async fn dispatch(
    mut request: tonic::codegen::http::Request<Input>,
    services: Routes,
    router: Router,
    executor: Executor,
) -> tonic::codegen::http::Response<tonic::body::Body> {
    let method = match request.uri().path() {
        "/google.cloud.speech.v2.Speech/Recognize" => "Recognize",
        "/google.cloud.speech.v2.Speech/StreamingRecognize" => "StreamingRecognize",
        "/google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech" => "SynthesizeSpeech",
        "/google.cloud.texttospeech.v1.TextToSpeech/StreamingSynthesize" => "StreamingSynthesize",
        _ => {
            return services
                .oneshot(request.map(tonic::body::Body::new))
                .await
                .unwrap();
        }
    };
    let metadata = tonic::metadata::MetadataMap::from_headers(request.headers().clone());
    let admission = match router.admit(method, &metadata) {
        Ok(admission) => admission,
        Err(status) => return status.into_http(),
    };
    request.extensions_mut().insert(admission.clone());
    let observed = admission.clone();
    let observer = Observer::new(move |event| match event {
        Event::Terminal(headers) => {
            if let Some(status) = tonic::Status::from_header_map(&headers) {
                observed.finish(status.code());
            }
        }
        Event::Deadline => observed.finish(tonic::Code::DeadlineExceeded),
        Event::Cancelled => observed.finish(tonic::Code::Cancelled),
        Event::Shutdown => {
            observed.stage("shutdown");
            observed.finish(tonic::Code::Cancelled);
        }
    });
    whispers_transport::call(
        &executor,
        async move {
            services
                .oneshot(request.map(tonic::body::Body::new))
                .await
                .unwrap()
        },
        admission.end,
        router.config.limits.stream_buffer_capacity,
        CancellationToken::new(),
        Lease(admission),
        observer,
    )
    .await
}

pub async fn serve(
    listener: TcpListener,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    config.validate()?;
    let max = config.limits.max_message_bytes;
    let grace = Duration::from_millis(config.limits.shutdown_timeout_ms);
    let backend = Arc::new(GrpcBackend::new(&config)?);
    let application = Router::new(config, backend);
    let router = GrpcRouter(application.clone());
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    let reflection = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;
    let services = Routes::new(health)
        .add_service(reflection)
        .add_service(
            stt::speech_server::SpeechServer::new(router.clone())
                .max_decoding_message_size(max)
                .max_encoding_message_size(max),
        )
        .add_service(
            tts::text_to_speech_server::TextToSpeechServer::new(router)
                .max_decoding_message_size(max)
                .max_encoding_message_size(max),
        );
    let mut connections = tokio::task::JoinSet::new();
    let executor = Executor::default();
    let _cancel_on_drop = CancelOnDrop(executor.cancel.clone());
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => {
                let (socket, _) = accepted?;
                let services = services.clone();
                let router = application.clone();
                let dispatch_executor = executor.clone();
                connections.spawn(whispers_transport::connection(socket, executor.clone(), stop_rx.clone(), None, grace, move |request, sender| {
                    let services = services.clone();
                    let router = router.clone();
                    let executor = dispatch_executor.clone();
                    async move {
                        whispers_transport::exchange(sender, dispatch(request, services, router, executor), None).await;
                    }
                }).with_current_subscriber());
            }
            _ = connections.join_next(), if !connections.is_empty() => {},
        }
    }
    reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    let _ = stop_tx.send(true);
    if !whispers_transport::drain(&mut connections, grace).await {
        executor.cancel.cancel();
        executor.finish().await;
        return Err("graceful shutdown timed out".into());
    }
    executor.finish().await;
    Ok(())
}

pub async fn health(endpoint: String) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::time::timeout(Duration::from_secs(3), async {
        let channel = tonic::transport::Endpoint::from_shared(endpoint)?
            .connect()
            .await?;
        let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
        let response = client
            .check(tonic_health::pb::HealthCheckRequest {
                service: String::new(),
            })
            .await?;
        if response.into_inner().status
            != tonic_health::pb::health_check_response::ServingStatus::Serving as i32
        {
            return Err("router unhealthy".into());
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
}
