use std::{future::Future, sync::Arc, time::Duration};

use http_body::Body as _;
use http_body_util::BodyExt;
use tokio::{net::TcpListener, sync::OwnedSemaphorePermit, time::Instant};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::{metadata::MetadataMap, service::Routes};
use tower::ServiceExt;

use crate::application::Application;

#[derive(Clone)]
pub(crate) struct Admission {
    pub permit: Arc<OwnedSemaphorePermit>,
    pub end: Instant,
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
    terminal: Arc<std::sync::Mutex<Option<tonic::codegen::http::HeaderMap>>>,
    ended: bool,
    cancel: CancelOnDrop,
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
        let terminal = self.terminal.lock().unwrap().take();
        self.ended = true;
        // send_response reaches terminal frames only after prior DATA has assigned H2 capacity.
        self.cancel.0.cancel();
        std::task::Poll::Ready(
            terminal
                .map(|headers| Ok(http_body::Frame::trailers(headers)))
                .or(frame),
        )
    }
}

async fn dispatch(
    mut request: tonic::codegen::http::Request<Input>,
    services: Routes,
    app: Application,
    executor: Executor,
) -> Result<tonic::codegen::http::Response<tonic::body::Body>, std::convert::Infallible> {
    if !matches!(
        request.uri().path(),
        "/google.cloud.speech.v2.Speech/Recognize"
            | "/google.cloud.speech.v2.Speech/StreamingRecognize"
    ) {
        return services.oneshot(request.map(tonic::body::Body::new)).await;
    }
    let arrived = Instant::now();
    let metadata = MetadataMap::from_headers(request.headers().clone());
    let duration = match timeout(&metadata, app.config.request_timeout_seconds) {
        Ok(duration) => duration,
        Err(status) => return Ok(status.into_http()),
    };
    let permit = match app.admit() {
        Ok(permit) => permit,
        Err(status) => return Ok(tonic::Status::from(status).into_http()),
    };
    let admission = Admission {
        permit,
        end: arrived + duration,
    };
    request.extensions_mut().insert(admission.clone());
    let cancel = CancellationToken::new();
    let output_cancel = CancelOnDrop(cancel.clone());
    let terminal = Arc::new(std::sync::Mutex::new(None));
    let output_terminal = terminal.clone();
    let (head_tx, head_rx) = tokio::sync::oneshot::channel();
    let (body_tx, body_rx) = tokio::sync::mpsc::channel(8);
    executor.execute(async move {
        // The HTTP lease and the inference lease jointly retain admission through cleanup.
        let _permit = admission.permit;
        let mut head_tx = Some(head_tx);
        let work = async {
            let response = services
                .oneshot(request.map(tonic::body::Body::new))
                .await
                .unwrap();
            let (parts, mut body) = response.into_parts();
            if head_tx.take().unwrap().send(parts).is_err() {
                return;
            }
            while let Some(frame) = body.frame().await {
                if body_tx.send(Some(frame)).await.is_err() {
                    return;
                }
            }
            let _ = body_tx.send(None).await;
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {},
            _ = tokio::time::sleep_until(admission.end) => {
                let status = tonic::Status::deadline_exceeded("call deadline exceeded");
                if let Some(head_tx) = head_tx.take() {
                    let _ = head_tx.send(status.into_http::<tonic::body::Body>().into_parts().0);
                } else {
                    let mut headers = tonic::codegen::http::HeaderMap::new();
                    let _ = status.add_header(&mut headers);
                    // A separate terminal slot survives a full data queue and wakes on sender drop.
                    *terminal.lock().unwrap() = Some(headers);
                }
            },
            _ = work => {},
        }
    });
    let parts = match head_rx.await {
        Ok(parts) => parts,
        Err(_) => return Ok(tonic::Status::cancelled("call cancelled").into_http()),
    };
    let output = HttpOutput {
        receiver: body_rx,
        terminal: output_terminal,
        ended: false,
        cancel: output_cancel,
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
) -> anyhow::Result<()> {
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
        let frame = frame?;
        match frame.into_data() {
            Ok(mut data) => {
                // Never let h2 buffer DATA beyond assigned stream/connection window capacity.
                while !data.is_empty() {
                    stream.reserve_capacity(data.len());
                    let capacity = std::future::poll_fn(|cx| stream.poll_capacity(cx))
                        .await
                        .ok_or_else(|| anyhow::anyhow!("response stream closed"))??;
                    let count = capacity.min(data.len());
                    if count == 0 {
                        continue;
                    }
                    stream.send_data(data.split_to(count), false)?;
                }
                // Only now may the body expose trailers and complete its deadline lease.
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
    app: Application,
    services: Routes,
) -> anyhow::Result<()> {
    let executor = Executor {
        cancel: CancellationToken::new(),
        tasks: TaskTracker::new(),
    };
    let _cancel_on_drop = CancelOnDrop(executor.cancel.clone());
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = app.shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let (socket, _) = accepted?;
                let services = services.clone();
                let app = app.clone();
                let executor = executor.clone();
                connections.spawn(async move {
                    let connection = tokio::select! {
                        _ = executor.cancel.cancelled() => return,
                        connection = h2::server::Builder::new().max_header_list_size(16_384).max_concurrent_streams(128).handshake::<_, bytes::Bytes>(socket) => connection,
                    };
                    let Ok(mut connection) = connection else { return };
                    loop {
                        tokio::select! {
                            _ = executor.cancel.cancelled() => {
                                connection.graceful_shutdown();
                                let _ = tokio::time::timeout(Duration::from_secs(5), async { while connection.accept().await.is_some() {} }).await;
                                return;
                            },
                            request = connection.accept() => {
                                let Some(Ok((request, mut sender))) = request else { return };
                                let services = services.clone();
                                let app = app.clone();
                                let dispatch_executor = executor.clone();
                                executor.execute(async move {
                                    let request = request.map(|stream| Input { stream, data_done: false, ended: false });
                                    let response = tokio::select! {
                                        biased;
                                        _ = std::future::poll_fn(|cx| sender.poll_reset(cx)) => return,
                                        response = dispatch(request, services, app, dispatch_executor) => response.unwrap(),
                                    };
                                    let _ = send_response(response, sender).await;
                                });
                            },
                        }
                    }
                });
            },
            _ = connections.join_next(), if !connections.is_empty() => {},
        }
    }
    executor.cancel.cancel();
    if tokio::time::timeout(Duration::from_secs(5), async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
    executor.tasks.close();
    executor.tasks.wait().await;
    Ok(())
}
