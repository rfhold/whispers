//! Header admission and whole-response deadlines, including HTTP/2 backpressure.
use crate::{application::Application, transport};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tonic::{
    body::Body,
    codegen::http::{Request, Response},
    service::Routes,
};
use tower::ServiceExt;
use whispers_transport::{CancelOnDrop, Event, Executor, Input, Observer};

async fn dispatch(
    mut request: Request<Input>,
    services: Routes,
    app: Arc<Application>,
    executor: Executor,
) -> Response<Body> {
    if !matches!(
        request.uri().path(),
        "/google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech"
            | "/google.cloud.texttospeech.v1.TextToSpeech/StreamingSynthesize"
    ) {
        return services.oneshot(request.map(Body::new)).await.unwrap();
    }
    let method = if request.uri().path().ends_with("/SynthesizeSpeech") {
        "SynthesizeSpeech"
    } else {
        "StreamingSynthesize"
    };
    let metadata = tonic::metadata::MetadataMap::from_headers(request.headers().clone());
    let rpc = crate::telemetry::Rpc::new(&metadata, method);
    request.extensions_mut().insert(rpc.clone());
    let observed = rpc.clone();
    let mut response = dispatch_observed(request, services, app, executor, rpc).await;
    response
        .extensions_mut()
        .insert(Observer::new(move |event| {
            if let Event::Terminal(headers) = event
                && let Some(status) = tonic::Status::from_header_map(&headers)
            {
                observed.terminal(status.code());
            }
        }));
    response
}

async fn dispatch_observed(
    mut request: Request<Input>,
    services: Routes,
    app: Arc<Application>,
    executor: Executor,
    rpc: Arc<crate::telemetry::Rpc>,
) -> Response<Body> {
    let duration = match transport::timeout(request.headers(), app.config.session_timeout_seconds) {
        Ok(value) => value,
        Err(status) => {
            rpc.status(&status, "admission");
            return status.into_http();
        }
    };
    let admission = match app.admit(duration) {
        Ok(value) => value,
        Err(status) => {
            rpc.status(&status, "admission");
            return status.into_http();
        }
    };
    rpc.stage("config");
    request.extensions_mut().insert(admission.clone());
    let cancel = admission.cancel.clone();
    let observer = Observer::new(move |event| match event {
        Event::Terminal(headers) => {
            if let Some(status) = tonic::Status::from_header_map(&headers) {
                rpc.terminal(status.code());
            }
        }
        Event::Deadline => {
            cancel.cancel();
            rpc.deadline();
        }
        Event::Cancelled => {
            rpc.interrupted("cancelled", "downstream");
            cancel.cancel();
        }
        Event::Shutdown => {
            rpc.interrupted("failure", "shutdown");
            cancel.cancel();
        }
    });
    whispers_transport::call(
        &executor,
        async move { services.oneshot(request.map(Body::new)).await.unwrap() },
        admission.end,
        2,
        app.shutdown.clone(),
        admission,
        observer,
    )
    .await
}

pub async fn serve(
    listener: TcpListener,
    services: Routes,
    app: Arc<Application>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let monitor = app.monitor();
    let executor = Executor::default();
    let _cancel_on_drop = CancelOnDrop(executor.cancel.clone());
    let mut connections = tokio::task::JoinSet::new();
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => {
                let (socket, _) = accepted?;
                let services = services.clone();
                let app = app.clone();
                let dispatch_executor = executor.clone();
                connections.spawn(whispers_transport::connection(socket, executor.clone(), stop_rx.clone(), Some(16), Duration::from_secs(5), move |request, sender| {
                    let services = services.clone();
                    let app = app.clone();
                    let executor = dispatch_executor.clone();
                    async move { whispers_transport::exchange(sender, dispatch(request, services, app, executor), None).await; }
                }));
            },
            _ = connections.join_next(), if !connections.is_empty() => {},
        }
    }
    app.shutdown.cancel();
    app.health
        .clone()
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    executor.cancel.cancel();
    whispers_transport::drain(&mut connections, Duration::from_secs(5)).await;
    executor.finish().await;
    app.worker.lock().await.stop().await;
    monitor.stop().await;
    Ok(())
}
