use crate::{
    adapters::{grpc::GrpcRouter, upstream::GrpcBackend},
    application::Router,
    config::Config,
};
use http_body::Body as _;
use http_body_util::BodyExt;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::service::Routes;
use tower::ServiceExt;
use whispers_proto::{FILE_DESCRIPTOR_SET, stt, tts};

#[derive(Clone)]
struct Executor {
    cancel: CancellationToken,
    tasks: TaskTracker,
}

impl Executor {
    fn execute(&self, future: impl Future<Output = ()> + Send + 'static) {
        let cancel = self.cancel.clone();
        self.tasks.spawn(async move {
            tokio::select! { _ = cancel.cancelled() => {}, _ = future => {} }
        });
    }
}

struct CancelOnDrop(CancellationToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct HttpOutput {
    receiver:
        tokio::sync::mpsc::Receiver<Option<Result<http_body::Frame<bytes::Bytes>, tonic::Status>>>,
    completed: Arc<std::sync::atomic::AtomicBool>,
    deadline_trailers: Arc<std::sync::Mutex<Option<tonic::codegen::http::HeaderMap>>>,
    ended: bool,
    _cancel: CancelOnDrop,
}

impl futures_util::Stream for HttpOutput {
    type Item = Result<http_body::Frame<bytes::Bytes>, tonic::Status>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.ended {
            return std::task::Poll::Ready(None);
        }
        let frame = match self.receiver.poll_recv(cx) {
            std::task::Poll::Ready(frame) => frame.flatten(),
            std::task::Poll::Pending => return std::task::Poll::Pending,
        };
        if frame
            .as_ref()
            .is_some_and(|frame| frame.as_ref().is_ok_and(|frame| frame.is_data()))
        {
            return std::task::Poll::Ready(frame);
        }
        let trailers = self.deadline_trailers.lock().unwrap().take();
        self.ended = true;
        self.completed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self._cancel.0.cancel();
        std::task::Poll::Ready(
            trailers
                .map(|trailers| Ok(http_body::Frame::trailers(trailers)))
                .or(frame),
        )
    }
}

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
) -> Result<tonic::codegen::http::Response<tonic::body::Body>, std::convert::Infallible> {
    let method = match request.uri().path() {
        "/google.cloud.speech.v2.Speech/Recognize" => "Recognize",
        "/google.cloud.speech.v2.Speech/StreamingRecognize" => "StreamingRecognize",
        "/google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech" => "SynthesizeSpeech",
        "/google.cloud.texttospeech.v1.TextToSpeech/StreamingSynthesize" => "StreamingSynthesize",
        _ => return services.oneshot(request.map(tonic::body::Body::new)).await,
    };
    let metadata = tonic::metadata::MetadataMap::from_headers(request.headers().clone());
    let admission = match router.admit(method, &metadata) {
        Ok(admission) => admission,
        Err(status) => return Ok(status.into_http()),
    };
    request.extensions_mut().insert(admission.clone());
    let client_cancel = CancellationToken::new();
    let cancel_on_drop = CancelOnDrop(client_cancel.clone());
    let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let output_completed = completed.clone();
    let deadline_trailers = Arc::new(std::sync::Mutex::new(None));
    let output_deadline_trailers = deadline_trailers.clone();
    let (head_tx, head_rx) = tokio::sync::oneshot::channel();
    let (body_tx, body_rx) =
        tokio::sync::mpsc::channel(router.config.limits.stream_buffer_capacity);
    let end = admission.end;
    executor.execute(async move {
        let _lease = Lease(admission.clone());
        let mut head_tx = Some(head_tx);
        let work = async {
            let response = services.oneshot(request.map(tonic::body::Body::new)).await.unwrap();
            let (parts, mut body) = response.into_parts();
            if let Some(status) = tonic::Status::from_header_map(&parts.headers) { admission.finish(status.code()); }
            if head_tx.take().unwrap().send(parts).is_err() { return; }
            while let Some(frame) = body.frame().await {
                if let Err(status) = &frame { admission.finish(status.code()); }
                if let Ok(frame) = &frame
                    && let Some(trailers) = frame.trailers_ref()
                    && let Some(status) = tonic::Status::from_header_map(trailers) {
                    admission.finish(status.code());
                }
                if body_tx.send(Some(frame)).await.is_err() { return; }
            }
            let _ = body_tx.send(None).await;
            // Keep admission until the consumer takes the terminal frame or EOF.
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            () = client_cancel.cancelled() => {
                if !completed.load(std::sync::atomic::Ordering::SeqCst) { admission.finish(tonic::Code::Cancelled); }
            },
            () = tokio::time::sleep_until(end) => {
                admission.finish(tonic::Code::DeadlineExceeded);
                let status = tonic::Status::deadline_exceeded("call deadline exceeded");
                if let Some(head_tx) = head_tx.take() {
                    let _ = head_tx.send(status.into_http::<tonic::body::Body>().into_parts().0);
                } else {
                    let mut trailers = tonic::codegen::http::HeaderMap::new();
                    let _ = status.add_header(&mut trailers);
                    // Sender closure wakes the body; terminal status never needs data-queue capacity.
                    *deadline_trailers.lock().unwrap() = Some(trailers);
                }
            }
            () = work => {},
        }
    });
    let parts = match head_rx.await {
        Ok(parts) => parts,
        Err(_) => return Ok(tonic::Status::cancelled("call cancelled").into_http()),
    };
    let output = HttpOutput {
        receiver: body_rx,
        completed: output_completed,
        deadline_trailers: output_deadline_trailers,
        ended: false,
        _cancel: cancel_on_drop,
    };
    Ok(tonic::codegen::http::Response::from_parts(
        parts,
        tonic::body::Body::new(http_body_util::StreamBody::new(output)),
    ))
}

struct Input {
    stream: h2::RecvStream,
    data_done: bool,
    ended: bool,
}

impl http_body::Body for Input {
    type Data = bytes::Bytes;
    type Error = h2::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if self.ended {
            return std::task::Poll::Ready(None);
        }
        if !self.data_done {
            match std::task::ready!(self.stream.poll_data(cx)) {
                Some(Ok(data)) => {
                    if let Err(error) = self.stream.flow_control().release_capacity(data.len()) {
                        return std::task::Poll::Ready(Some(Err(error)));
                    }
                    return std::task::Poll::Ready(Some(Ok(http_body::Frame::data(data))));
                }
                Some(Err(error)) => return std::task::Poll::Ready(Some(Err(error))),
                None => self.data_done = true,
            }
        }
        let trailers = std::task::ready!(self.stream.poll_trailers(cx));
        self.ended = true;
        std::task::Poll::Ready(match trailers {
            Ok(trailers) => trailers.map(|trailers| Ok(http_body::Frame::trailers(trailers))),
            Err(error) => Some(Err(error)),
        })
    }

    fn is_end_stream(&self) -> bool {
        self.ended
    }
}

async fn send_response(
    response: tonic::codegen::http::Response<tonic::body::Body>,
    mut sender: h2::server::SendResponse<bytes::Bytes>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (parts, mut body) = response.into_parts();
    let ended = body.is_end_stream();
    let mut stream =
        sender.send_response(tonic::codegen::http::Response::from_parts(parts, ()), ended)?;
    if ended {
        return Ok(());
    }
    loop {
        let frame = tokio::select! {
            biased;
            _ = std::future::poll_fn(|cx| stream.poll_reset(cx)) => return Ok(()),
            frame = body.frame() => frame,
        };
        let Some(frame) = frame else {
            stream.send_data(bytes::Bytes::new(), true)?;
            return Ok(());
        };
        match frame?.into_data() {
            Ok(mut data) => {
                // Assign stream/connection capacity before exposing terminal body frames.
                while !data.is_empty() {
                    stream.reserve_capacity(data.len());
                    let capacity = std::future::poll_fn(|cx| stream.poll_capacity(cx))
                        .await
                        .ok_or("response stream closed")??;
                    let count = capacity.min(data.len());
                    if count == 0 {
                        continue;
                    }
                    stream.send_data(data.split_to(count), false)?;
                }
            }
            Err(frame) => {
                if let Ok(trailers) = frame.into_trailers() {
                    stream.reserve_capacity(0);
                    stream.send_trailers(trailers)?;
                    return Ok(());
                }
            }
        }
    }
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
    // Own deadlines rather than tonic transport's header-only CANCELLED timeout.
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
    let executor = Executor {
        cancel: CancellationToken::new(),
        tasks: TaskTracker::new(),
    };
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
                let mut stop = stop_rx.clone();
                let executor = executor.clone();
                connections.spawn(async move {
                    let connection = tokio::select! {
                        _ = executor.cancel.cancelled() => return,
                        _ = stop.changed() => return,
                        connection = h2::server::Builder::new().max_header_list_size(16_384)
                            .handshake::<_, bytes::Bytes>(socket) => connection,
                    };
                    let Ok(mut connection) = connection else { return };
                    loop {
                        tokio::select! {
                            _ = stop.changed() => {
                                connection.graceful_shutdown();
                                while connection.accept().await.is_some() {}
                                return;
                            }
                            accepted = connection.accept() => {
                                let Some(Ok((request, mut sender))) = accepted else { return };
                                let services = services.clone();
                                let router = router.clone();
                                let dispatch_executor = executor.clone();
                                executor.execute(async move {
                                    let request = request.map(|stream| Input { stream, data_done: false, ended: false });
                                    let response = tokio::select! {
                                        biased;
                                        _ = std::future::poll_fn(|cx| sender.poll_reset(cx)) => return,
                                        response = dispatch(request, services, router, dispatch_executor) => response.unwrap(),
                                    };
                                    let _ = send_response(response, sender).await;
                                });
                            }
                        }
                    }
                });
            }
            _ = connections.join_next(), if !connections.is_empty() => {},
        }
    }
    reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    let _ = stop_tx.send(true);
    let drained = tokio::time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        executor.cancel.cancel();
        connections.abort_all();
        while connections.join_next().await.is_some() {}
        executor.tasks.close();
        executor.tasks.wait().await;
        return Err("graceful shutdown timed out".into());
    }
    executor.tasks.close();
    executor.tasks.wait().await;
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
