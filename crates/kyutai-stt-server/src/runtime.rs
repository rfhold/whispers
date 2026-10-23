use crate::{application::Application, telemetry::Rpc};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::OwnedSemaphorePermit, time::Instant};
use tokio_util::sync::CancellationToken;
use tonic::{metadata::MetadataMap, service::Routes};
use tower::ServiceExt;
use tracing::Instrument;
use whispers_transport::{CancelOnDrop, Event, Executor, Input, Observer};

#[derive(Clone)]
pub(crate) struct Admission {
    pub permit: Arc<OwnedSemaphorePermit>,
    pub end: Instant,
    pub rpc: Rpc,
}

pub(crate) fn timeout(metadata: &MetadataMap, limit: u64) -> Result<Duration, tonic::Status> {
    let configured = Duration::from_secs(limit);
    let Some(value) = metadata.get("grpc-timeout") else {
        return Ok(configured);
    };
    let value = value
        .to_str()
        .map_err(|_| tonic::Status::invalid_argument("invalid grpc-timeout"))?;
    if value.len() < 2 || value.len() > 9 {
        return Err(tonic::Status::invalid_argument("invalid grpc-timeout"));
    }
    let digits = &value.as_bytes()[..value.len() - 1];
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(tonic::Status::invalid_argument("invalid grpc-timeout"));
    }
    let number: u64 = value[..value.len() - 1]
        .parse()
        .map_err(|_| tonic::Status::invalid_argument("invalid grpc-timeout"))?;
    let duration = match value.as_bytes()[value.len() - 1] {
        b'H' => Duration::from_secs(number * 3600),
        b'M' => Duration::from_secs(number * 60),
        b'S' => Duration::from_secs(number),
        b'm' => Duration::from_millis(number),
        b'u' => Duration::from_micros(number),
        b'n' => Duration::from_nanos(number),
        _ => return Err(tonic::Status::invalid_argument("invalid grpc-timeout")),
    };
    Ok(configured.min(duration))
}

struct Transport(Option<Rpc>);
impl Drop for Transport {
    fn drop(&mut self) {
        if let Some(rpc) = &self.0 {
            rpc.cancelled();
        }
    }
}

async fn dispatch(
    mut request: tonic::codegen::http::Request<Input>,
    services: Routes,
    app: Application,
    executor: Executor,
) -> tonic::codegen::http::Response<tonic::body::Body> {
    if !matches!(
        request.uri().path(),
        "/google.cloud.speech.v2.Speech/Recognize"
            | "/google.cloud.speech.v2.Speech/StreamingRecognize"
    ) {
        return services
            .oneshot(request.map(tonic::body::Body::new))
            .await
            .unwrap();
    }
    let arrived = Instant::now();
    let rpc = request
        .extensions()
        .get::<Rpc>()
        .expect("transport telemetry")
        .clone();
    let metadata = MetadataMap::from_headers(request.headers().clone());
    let duration = match timeout(&metadata, app.config.request_timeout_seconds) {
        Ok(duration) => duration,
        Err(status) => {
            rpc.status(status.code() as i32, "config");
            return status.into_http();
        }
    };
    let permit = match app.admit() {
        Ok(permit) => permit,
        Err(status) => {
            let status = tonic::Status::from(status);
            rpc.status(
                status.code() as i32,
                if app.shutdown.is_cancelled() {
                    "shutdown"
                } else {
                    "admission"
                },
            );
            return status.into_http();
        }
    };
    let admission = Admission {
        permit,
        end: arrived + duration,
        rpc: rpc.clone(),
    };
    request.extensions_mut().insert(admission.clone());
    let span = rpc.span();
    let observer = Observer::new(move |event| match event {
        Event::Terminal(headers) => rpc.headers(&headers),
        Event::Deadline => rpc.status(4, "downstream"),
        Event::Cancelled | Event::Shutdown => rpc.cancelled(),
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
        8,
        CancellationToken::new(),
        admission.permit,
        observer,
    )
    .instrument(span)
    .await
}

pub async fn serve(
    listener: TcpListener,
    app: Application,
    services: Routes,
) -> anyhow::Result<()> {
    let executor = Executor::default();
    let _cancel_on_drop = CancelOnDrop(executor.cancel.clone());
    let mut connections = tokio::task::JoinSet::new();
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    loop {
        tokio::select! {
            _ = app.shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let (socket, _) = accepted?;
                let services = services.clone();
                let app = app.clone();
                let dispatch_executor = executor.clone();
                connections.spawn(whispers_transport::connection(socket, executor.clone(), stop_rx.clone(), Some(128), Duration::from_secs(5), move |mut request, sender| {
                    let services = services.clone();
                    let app = app.clone();
                    let executor = dispatch_executor.clone();
                    let rpc = matches!(request.uri().path(), "/google.cloud.speech.v2.Speech/Recognize" | "/google.cloud.speech.v2.Speech/StreamingRecognize").then(|| Rpc::new(&MetadataMap::from_headers(request.headers().clone()), request.uri().path().ends_with("StreamingRecognize")));
                    let span = rpc.as_ref().map(Rpc::span).unwrap_or_else(tracing::Span::none);
                    async move {
                        let _transport = Transport(rpc.clone());
                        if let Some(rpc) = &rpc { request.extensions_mut().insert(rpc.clone()); }
                        let observer = rpc.map(|rpc| Observer::new(move |event| if let Event::Terminal(headers) = event { rpc.headers(&headers); }));
                        whispers_transport::exchange(sender, dispatch(request, services, app, executor), observer).await;
                    }.instrument(span)
                }));
            },
            _ = connections.join_next(), if !connections.is_empty() => {},
        }
    }
    executor.cancel.cancel();
    whispers_transport::drain(&mut connections, Duration::from_secs(5)).await;
    executor.finish().await;
    Ok(())
}
