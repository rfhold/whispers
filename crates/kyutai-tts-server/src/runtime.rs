//! Header admission and whole-response deadlines, including HTTP/2 backpressure.

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use futures_util::Stream;
use http_body::Body as _;
use http_body::Frame;
use http_body_util::BodyExt;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::{
    Status,
    body::Body,
    codegen::http::{HeaderMap, Request, Response},
    service::Routes,
};
use tower::ServiceExt;

use crate::{application::Application, transport};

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

type HttpFrame = Result<Frame<Bytes>, Status>;

struct Output {
    receiver: mpsc::Receiver<Option<HttpFrame>>,
    completed: Arc<AtomicBool>,
    terminal: Arc<Mutex<Option<HeaderMap>>>,
    ended: bool,
    cancel: CancelOnDrop,
}

impl Stream for Output {
    type Item = HttpFrame;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.ended {
            return Poll::Ready(None);
        }
        let frame = match self.receiver.poll_recv(cx) {
            Poll::Ready(frame) => frame.flatten(),
            Poll::Pending => return Poll::Pending,
        };
        if frame
            .as_ref()
            .is_some_and(|frame| frame.as_ref().is_ok_and(|f| f.is_data()))
        {
            return Poll::Ready(frame);
        }
        let terminal = self.terminal.lock().unwrap().take();
        self.ended = true;
        self.completed.store(true, Ordering::Release);
        self.cancel.0.cancel();
        Poll::Ready(
            terminal
                .map(|trailers| Ok(Frame::trailers(trailers)))
                .or(frame),
        )
    }
}

async fn dispatch(
    mut request: Request<Input>,
    services: Routes,
    app: Arc<Application>,
    executor: Executor,
) -> Result<Response<Body>, Infallible> {
    if !matches!(
        request.uri().path(),
        "/google.cloud.texttospeech.v1.TextToSpeech/SynthesizeSpeech"
            | "/google.cloud.texttospeech.v1.TextToSpeech/StreamingSynthesize"
    ) {
        return services.oneshot(request.map(Body::new)).await;
    }
    let duration = match transport::timeout(request.headers(), app.config.session_timeout_seconds) {
        Ok(value) => value,
        Err(status) => return Ok(status.into_http()),
    };
    let admission = match app.admit(duration) {
        Ok(value) => value,
        Err(status) => return Ok(status.into_http()),
    };
    request.extensions_mut().insert(admission.clone());
    let cancel = CancellationToken::new();
    let cancel_on_drop = CancelOnDrop(cancel.clone());
    let completed = Arc::new(AtomicBool::new(false));
    let terminal = Arc::new(Mutex::new(None));
    let output_completed = completed.clone();
    let output_terminal = terminal.clone();
    let (head_tx, head_rx) = oneshot::channel();
    let (body_tx, body_rx) = mpsc::channel(2);
    executor.execute(async move {
        let _admission = admission.clone();
        let mut head_tx = Some(head_tx);
        let work = async {
            let response = services.oneshot(request.map(Body::new)).await.unwrap();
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
            _ = cancel.cancelled() => {
                if !completed.load(Ordering::Acquire) { admission.cancel.cancel(); }
            },
            _ = app.shutdown.cancelled() => { admission.cancel.cancel(); },
            _ = tokio::time::sleep_until(admission.end) => {
                admission.cancel.cancel();
                let status = Status::deadline_exceeded("call deadline exceeded");
                if let Some(tx) = head_tx.take() {
                    let _ = tx.send(status.into_http::<Body>().into_parts().0);
                } else {
                    let mut trailers = HeaderMap::new();
                    let _ = status.add_header(&mut trailers);
                    // A terminal slot survives even when downstream has no flow-control credit.
                    *terminal.lock().unwrap() = Some(trailers);
                }
            },
            _ = work => {},
        }
    });
    let parts = match head_rx.await {
        Ok(parts) => parts,
        Err(_) => return Ok(Status::unavailable("transport closed").into_http()),
    };
    let output = Output {
        receiver: body_rx,
        completed: output_completed,
        terminal: output_terminal,
        ended: false,
        cancel: cancel_on_drop,
    };
    Ok(Response::from_parts(
        parts,
        Body::new(http_body_util::StreamBody::new(output)),
    ))
}

struct Input {
    stream: h2::RecvStream,
    data_done: bool,
    ended: bool,
}

impl http_body::Body for Input {
    type Data = Bytes;
    type Error = h2::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        if !self.data_done {
            match std::task::ready!(self.stream.poll_data(cx)) {
                Some(Ok(data)) => {
                    if let Err(error) = self.stream.flow_control().release_capacity(data.len()) {
                        return Poll::Ready(Some(Err(error)));
                    }
                    return Poll::Ready(Some(Ok(Frame::data(data))));
                }
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => self.data_done = true,
            }
        }
        let trailers = std::task::ready!(self.stream.poll_trailers(cx));
        self.ended = true;
        Poll::Ready(match trailers {
            Ok(trailers) => trailers.map(|trailers| Ok(Frame::trailers(trailers))),
            Err(error) => Some(Err(error)),
        })
    }

    fn is_end_stream(&self) -> bool {
        self.ended
    }
}

async fn send_response(
    response: Response<Body>,
    mut sender: h2::server::SendResponse<Bytes>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (parts, mut body) = response.into_parts();
    let ended = body.is_end_stream();
    let mut stream = sender.send_response(Response::from_parts(parts, ()), ended)?;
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
            stream.send_data(Bytes::new(), true)?;
            return Ok(());
        };
        match frame?.into_data() {
            Ok(mut data) => {
                // Assign stream and connection capacity before each DATA send.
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
                // Do not expose terminal frames while prior DATA lacks capacity.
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
    services: Routes,
    app: Arc<Application>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let monitor = app.monitor();
    let executor = Executor {
        cancel: CancellationToken::new(),
        tasks: TaskTracker::new(),
    };
    let _cancel_on_drop = CancelOnDrop(executor.cancel.clone());
    let mut connections = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => {
                let (socket, _) = accepted?;
                let services = services.clone();
                let app = app.clone();
                let executor = executor.clone();
                connections.spawn(async move {
                    let connection = tokio::select! {
                        _ = executor.cancel.cancelled() => return,
                        connection = h2::server::Builder::new().max_header_list_size(16_384).max_concurrent_streams(16).handshake::<_, Bytes>(socket) => connection,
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
    app.shutdown.cancel();
    app.health
        .clone()
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    executor.cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    executor.tasks.close();
    executor.tasks.wait().await;
    app.worker.lock().await.stop().await;
    monitor.stop().await;
    Ok(())
}
