//! Bounded H2 framing and whole-response ownership for the speech services.
use bytes::Bytes;
use http_body::{Body as _, Frame};
use http_body_util::BodyExt;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::{
    Status,
    body::Body,
    codegen::http::{HeaderMap, Request, Response},
};
use tracing::{Instrument, instrument::WithSubscriber};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
#[derive(Clone)]
pub struct Executor {
    pub cancel: CancellationToken,
    pub tasks: TaskTracker,
}
impl Default for Executor {
    fn default() -> Self {
        Self {
            cancel: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }
    }
}
impl Executor {
    pub fn execute(&self, future: impl Future<Output = ()> + Send + 'static) {
        let cancel = self.cancel.clone();
        self.tasks.spawn(
            async move {
                tokio::select! { _ = cancel.cancelled() => {}, _ = future => {} }
            }
            .in_current_span()
            .with_current_subscriber(),
        );
    }
    pub async fn finish(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }
}
pub struct CancelOnDrop(pub CancellationToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[derive(Clone)]
struct Observed;
pub enum Event {
    Terminal(HeaderMap),
    Deadline,
    Cancelled,
    Shutdown,
}
#[derive(Clone)]
pub struct Observer(Arc<dyn Fn(Event) + Send + Sync>);
impl Observer {
    pub fn new(f: impl Fn(Event) + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }
    fn emit(&self, event: Event) {
        (self.0)(event);
    }
}
struct State {
    completed: AtomicBool,
    terminal: Mutex<Option<HeaderMap>>,
    cancel: CancellationToken,
    observer: Observer,
}
impl State {
    fn commit(&self, headers: Option<&HeaderMap>) {
        if !self.completed.swap(true, Ordering::AcqRel)
            && let Some(headers) = headers
        {
            self.observer.emit(Event::Terminal(headers.clone()));
        }
        self.cancel.cancel();
    }
}
struct Waiting(Option<CancellationToken>);
impl Drop for Waiting {
    fn drop(&mut self) {
        if let Some(cancel) = &self.0 {
            cancel.cancel();
        }
    }
}
struct CallGuard(Arc<State>);
impl Drop for CallGuard {
    fn drop(&mut self) {
        if !self.0.completed.swap(true, Ordering::AcqRel) {
            self.0.observer.emit(Event::Cancelled);
        }
    }
}
type HttpFrame = Result<Frame<Bytes>, Status>;
struct Output {
    receiver: mpsc::Receiver<Option<HttpFrame>>,
    state: Arc<State>,
    fallback: Option<HeaderMap>,
    ended: bool,
}
impl Drop for Output {
    fn drop(&mut self) {
        self.state.cancel.cancel();
    }
}
impl http_body::Body for Output {
    type Data = Bytes;
    type Error = Status;
    fn is_end_stream(&self) -> bool {
        self.ended
    }
    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<HttpFrame>> {
        if self.ended {
            return Poll::Ready(None);
        }
        let frame = match self.receiver.poll_recv(cx) {
            Poll::Ready(frame) => frame.flatten(),
            Poll::Pending => return Poll::Pending,
        };
        if frame
            .as_ref()
            .is_some_and(|f| f.as_ref().is_ok_and(|f| f.is_data()))
        {
            return Poll::Ready(frame);
        }
        let state = self.state.clone();
        let mut terminal = state.terminal.lock().unwrap();
        let frame = terminal.take().map(|h| Ok(Frame::trailers(h))).or(frame);
        let frame = match frame {
            Some(Ok(frame)) => Some(Ok(frame)),
            None if self.fallback.is_some() => {
                Some(Ok(Frame::trailers(self.fallback.take().unwrap())))
            }
            other => {
                let status = match other {
                    Some(Err(status)) => status,
                    _ => Status::internal("response ended without gRPC trailers"),
                };
                let mut headers = HeaderMap::new();
                let _ = status.add_header(&mut headers);
                Some(Ok(Frame::trailers(headers)))
            }
        };
        self.ended = true;
        self.state.commit(
            frame
                .as_ref()
                .and_then(|f| f.as_ref().ok())
                .and_then(Frame::trailers_ref),
        );
        Poll::Ready(frame)
    }
}

/// The lease remains owned until terminal consumption (after DATA credit), cancellation or deadline.
pub async fn call<L: Send + 'static>(
    executor: &Executor,
    response: impl Future<Output = Response<Body>> + Send + 'static,
    end: Instant,
    capacity: usize,
    shutdown: CancellationToken,
    lease: L,
    observer: Observer,
) -> Response<Body> {
    let state = Arc::new(State {
        completed: AtomicBool::new(false),
        terminal: Mutex::new(None),
        cancel: CancellationToken::new(),
        observer,
    });
    let mut waiting = Waiting(Some(state.cancel.clone()));
    let (head_tx, head_rx) = oneshot::channel();
    let (body_tx, body_rx) = mpsc::channel(capacity);
    let task_state = state.clone();
    executor.execute(async move {
        let _lease = lease;
        let _guard = CallGuard(task_state.clone());
        let mut head_tx = Some(head_tx);
        let work = async {
            let response = response.await;
            let (parts, mut body) = response.into_parts();
            let terminal = terminal_head(&parts.headers, &body);
            if head_tx.take().unwrap().send((parts, terminal)).is_err() {
                return;
            }
            if !terminal {
                while let Some(frame) = body.frame().await {
                    if body_tx.send(Some(frame)).await.is_err() {
                        return;
                    }
                }
                let _ = body_tx.send(None).await;
            }
            std::future::pending::<()>().await;
        };
        let terminal = tokio::select! {
            biased;
            _ = task_state.cancel.cancelled() => None,
            _ = shutdown.cancelled() => Some((Event::Shutdown, Status::cancelled("service shutting down"))),
            _ = tokio::time::sleep_until(end) => Some((Event::Deadline, Status::deadline_exceeded("call deadline exceeded"))),
            _ = work => None,
        };
        if let Some((event, status)) = terminal {
            let mut terminal = task_state.terminal.lock().unwrap();
            if !task_state.completed.swap(true, Ordering::AcqRel) {
                task_state.observer.emit(event);
                if let Some(tx) = head_tx.take() {
                    let _ = tx.send((status.into_http::<Body>().into_parts().0, true));
                } else {
                    let mut headers = HeaderMap::new();
                    let _ = status.add_header(&mut headers);
                    *terminal = Some(headers);
                }
            }
        }
    });
    let Ok((mut parts, terminal)) = head_rx.await else {
        return Status::cancelled("call cancelled").into_http();
    };
    parts.extensions.insert(Observed);
    waiting.0 = None;
    if terminal {
        // Serialize terminal ownership with deadline override before dropping the carrier.
        let mut terminal = state.terminal.lock().unwrap();
        if let Some(headers) = terminal.take() {
            let _ = streamed_status(&mut parts.headers);
            parts.headers.extend(headers);
        }
        state.commit(Some(&parts.headers));
        Response::from_parts(parts, Body::empty())
    } else {
        let fallback = streamed_status(&mut parts.headers);
        Response::from_parts(
            parts,
            Body::new(Output {
                receiver: body_rx,
                state,
                fallback,
                ended: false,
            }),
        )
    }
}

fn terminal_head(headers: &HeaderMap, body: &Body) -> bool {
    headers.contains_key("grpc-status") && body.is_end_stream()
}

fn streamed_status(headers: &mut HeaderMap) -> Option<HeaderMap> {
    if !headers.contains_key("grpc-status") {
        return None;
    }
    let mut terminal = HeaderMap::new();
    for name in ["grpc-status", "grpc-message", "grpc-status-details-bin"] {
        if let Some(value) = headers.remove(name) {
            terminal.insert(name, value);
        }
    }
    Some(terminal)
}

pub struct Input {
    stream: h2::RecvStream,
    data_done: bool,
    ended: bool,
}
impl Input {
    fn new(stream: h2::RecvStream) -> Self {
        Self {
            stream,
            data_done: false,
            ended: false,
        }
    }
}
impl http_body::Body for Input {
    type Data = Bytes;
    type Error = h2::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, h2::Error>>> {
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
            Ok(trailers) => trailers.map(|h| Ok(Frame::trailers(h))),
            Err(error) => Some(Err(error)),
        })
    }
    fn is_end_stream(&self) -> bool {
        self.ended
    }
}

pub async fn exchange(
    mut sender: h2::server::SendResponse<Bytes>,
    dispatch: impl Future<Output = Response<Body>>,
    observer: Option<Observer>,
) {
    let response = tokio::select! { biased; _ = std::future::poll_fn(|cx| sender.poll_reset(cx)) => return, response = dispatch => response };
    let _ = send_response(response, sender, observer).await;
}

pub async fn send_response(
    response: Response<Body>,
    mut sender: h2::server::SendResponse<Bytes>,
    observer: Option<Observer>,
) -> Result<(), Error> {
    let (mut parts, mut body) = response.into_parts();
    let ended = terminal_head(&parts.headers, &body);
    let observer = if parts.extensions.get::<Observed>().is_some() {
        None
    } else {
        observer.or_else(|| parts.extensions.get::<Observer>().cloned())
    };
    let mut fallback = if ended {
        HeaderMap::new()
    } else {
        streamed_status(&mut parts.headers).unwrap_or_default()
    };
    let headers = parts.headers.clone();
    let mut stream = sender.send_response(Response::from_parts(parts, ()), ended)?;
    if ended {
        if let Some(observer) = &observer {
            observer.emit(Event::Terminal(headers));
        }
        return Ok(());
    }
    loop {
        let frame = tokio::select! { biased; _ = std::future::poll_fn(|cx| stream.poll_reset(cx)) => return Ok(()), frame = body.frame() => frame };
        let frame = match frame {
            Some(Ok(frame)) => frame,
            other => {
                if let Some(Err(status)) = other {
                    let _ = status.add_header(&mut fallback);
                }
                if !fallback.contains_key("grpc-status") {
                    let _ = Status::internal("response ended without gRPC trailers")
                        .add_header(&mut fallback);
                }
                Frame::trailers(std::mem::take(&mut fallback))
            }
        };
        match frame.into_data() {
            Ok(mut data) => {
                while !data.is_empty() {
                    stream.reserve_capacity(data.len());
                    let capacity = std::future::poll_fn(|cx| stream.poll_capacity(cx))
                        .await
                        .ok_or("response stream closed")??;
                    let count = capacity.min(data.len());
                    if count != 0 {
                        stream.send_data(data.split_to(count), false)?;
                    }
                }
            }
            Err(frame) => {
                if let Ok(trailers) = frame.into_trailers() {
                    stream.reserve_capacity(0);
                    stream.send_trailers(trailers.clone())?;
                    if let Some(observer) = &observer {
                        observer.emit(Event::Terminal(trailers));
                    }
                    return Ok(());
                }
            }
        }
    }
}

pub async fn connection<F, Fut>(
    socket: TcpStream,
    executor: Executor,
    mut stop: watch::Receiver<bool>,
    max_streams: Option<u32>,
    grace: Duration,
    handler: F,
) where
    F: Fn(Request<Input>, h2::server::SendResponse<Bytes>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let mut builder = h2::server::Builder::new();
    builder.max_header_list_size(16_384);
    if let Some(max) = max_streams {
        builder.max_concurrent_streams(max);
    }
    let connection = tokio::select! {
        _ = executor.cancel.cancelled() => return,
        _ = stop.changed() => return,
        connection = builder.handshake::<_, Bytes>(socket) => connection,
    };
    let Ok(mut connection) = connection else {
        return;
    };
    loop {
        tokio::select! {
            _ = executor.cancel.cancelled() => {
                connection.graceful_shutdown();
                let _ = tokio::time::timeout(grace, async { while connection.accept().await.is_some() {} }).await;
                return;
            },
            _ = stop.changed() => {
                connection.graceful_shutdown();
                let _ = tokio::time::timeout(grace, async { while connection.accept().await.is_some() {} }).await;
                return;
            },
            accepted = connection.accept() => {
                let Some(Ok((request, sender))) = accepted else { return; };
                executor.execute(handler(request.map(Input::new), sender));
            }
        }
    }
}

pub async fn drain(connections: &mut tokio::task::JoinSet<()>, grace: Duration) -> bool {
    let drained = tokio::time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_ok();
    if !drained {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
    drained
}
