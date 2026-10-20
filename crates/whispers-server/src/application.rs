use crate::{
    config::Config,
    observability,
    ports::{Backend, Input, Output},
};
use opentelemetry::{KeyValue, global};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinHandle,
    time::{Instant as Deadline, sleep_until},
};
use tonic::{Code, Request, Response, Status, Streaming, metadata::MetadataMap};
use tracing::{Instrument, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use whispers_proto::{stt, tts};

#[derive(Clone)]
pub struct Router {
    pub config: Arc<Config>,
    backend: Arc<dyn Backend>,
    permits: Arc<Semaphore>,
}

pub fn approved_metadata(source: &MetadataMap) -> MetadataMap {
    let mut result = MetadataMap::new();
    for key in ["x-request-id", "x-backend-id"] {
        if let Some(value) = source.get(key) {
            result.insert(key, value.clone());
        }
    }
    result
}

fn approved_status(status: Status) -> Status {
    Status::with_details_and_metadata(
        status.code(),
        status.message(),
        status.details().to_vec().into(),
        approved_metadata(status.metadata()),
    )
}

pub fn deadline(metadata: &MetadataMap, default_ms: u64) -> Result<Deadline, Status> {
    let duration = if let Some(value) = metadata.get("grpc-timeout") {
        let value = value
            .to_str()
            .map_err(|_| Status::invalid_argument("malformed grpc-timeout"))?;
        if !(2..=9).contains(&value.len())
            || !value.as_bytes()[..value.len() - 1]
                .iter()
                .all(u8::is_ascii_digit)
        {
            return Err(Status::invalid_argument("malformed grpc-timeout"));
        }
        let n: u64 = value[..value.len() - 1]
            .parse()
            .map_err(|_| Status::invalid_argument("malformed grpc-timeout"))?;
        match value.as_bytes()[value.len() - 1] {
            b'H' => Duration::from_secs(n * 3600),
            b'M' => Duration::from_secs(n * 60),
            b'S' => Duration::from_secs(n),
            b'm' => Duration::from_millis(n),
            b'u' => Duration::from_micros(n),
            b'n' => Duration::from_nanos(n),
            _ => return Err(Status::invalid_argument("malformed grpc-timeout")),
        }
    } else {
        Duration::from_millis(default_ms)
    };
    Deadline::now()
        .checked_add(duration)
        .ok_or_else(|| Status::invalid_argument("deadline overflow"))
}

async fn bounded<T>(
    deadline: Deadline,
    future: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let result = tokio::select! {
        biased;
        () = sleep_until(deadline) => return Err(Status::deadline_exceeded("call deadline exceeded")),
        result = future => result,
    };
    // Tonic maps its upstream transport timer to CANCELLED, not DEADLINE_EXCEEDED.
    match result {
        Err(status) if status.code() == Code::Cancelled && Deadline::now() >= deadline => {
            Err(Status::deadline_exceeded("call deadline exceeded"))
        }
        result => result,
    }
}

struct CallState {
    started: Instant,
    labels: Vec<KeyValue>,
    status: Code,
    first: bool,
    span: Span,
    upstream: Option<Span>,
    _permit: Option<OwnedSemaphorePermit>,
    relay: Option<JoinHandle<()>>,
}

impl CallState {
    fn new(method: &'static str, metadata: &MetadataMap) -> Self {
        let span = tracing::info_span!(
            "rpc",
            otel.kind = "server",
            rpc.method = method,
            route = tracing::field::Empty,
            otel.status_code = tracing::field::Empty
        );
        if let Some(parent) = observability::parent_context(metadata) {
            let _ = span.set_parent(parent);
        }
        let labels = vec![KeyValue::new("rpc.method", method)];
        global::meter("whispers")
            .u64_counter("rpc.requests")
            .build()
            .add(1, &labels);
        global::meter("whispers")
            .i64_up_down_counter("rpc.active")
            .build()
            .add(1, &labels);
        Self {
            started: Instant::now(),
            labels,
            status: Code::Cancelled,
            first: false,
            span,
            upstream: None,
            _permit: None,
            relay: None,
        }
    }
    fn route(&mut self, route: &str) {
        self.span.record("route", route);
        self.labels.push(KeyValue::new("route", route.to_owned()));
        self.upstream =
            Some(tracing::info_span!(parent: &self.span, "upstream", otel.kind = "client"));
    }
    fn first(&mut self) {
        if !self.first {
            self.first = true;
            global::meter("whispers")
                .f64_histogram("rpc.time_to_first_output")
                .build()
                .record(self.started.elapsed().as_secs_f64(), &self.labels);
        }
    }
    fn finish(&mut self, code: Code) {
        self.status = code;
    }
}

impl Drop for CallState {
    fn drop(&mut self) {
        if let Some(task) = self.relay.take() {
            task.abort();
        }
        // Active uses the same labels as its increment, before route selection.
        global::meter("whispers")
            .i64_up_down_counter("rpc.active")
            .build()
            .add(-1, &self.labels[..1]);
        self.labels
            .push(KeyValue::new("rpc.status", self.status.to_string()));
        global::meter("whispers")
            .u64_counter("rpc.completed")
            .build()
            .add(1, &self.labels);
        global::meter("whispers")
            .f64_histogram("rpc.duration")
            .build()
            .record(self.started.elapsed().as_secs_f64(), &self.labels);
        self.span.record(
            "otel.status_code",
            if self.status == Code::Ok {
                "OK"
            } else {
                "ERROR"
            },
        );
        tracing::info!(parent: &self.span, status = %self.status, "rpc completed");
    }
}

fn route<'a>(routes: &'a BTreeMap<String, String>, selector: &str) -> Result<&'a str, Status> {
    if !crate::config::valid_selector(selector) {
        return Err(Status::invalid_argument("malformed model selector"));
    }
    routes
        .get(selector)
        .map(String::as_str)
        .ok_or_else(|| Status::not_found("unknown model selector"))
}

#[derive(Clone)]
pub(crate) struct Admission {
    state: Arc<Mutex<Option<CallState>>>,
    pub(crate) end: Deadline,
}

impl Admission {
    fn span(&self) -> Span {
        self.state
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.span.clone())
            .unwrap_or_else(Span::none)
    }
    fn upstream(&self) -> Span {
        self.state
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|s| s.upstream.clone())
            .unwrap_or_else(Span::none)
    }
    fn route(&self, route: &str) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.route(route);
        }
    }
    fn first(&self) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.first();
        }
    }
    pub(crate) fn finish(&self, code: Code) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.finish(code);
        }
    }
    pub(crate) fn release(&self) {
        self.state.lock().unwrap().take();
    }
    fn relay(&self, task: JoinHandle<()>) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.relay = Some(task);
        } else {
            task.abort();
        }
    }
}

trait Frame: Send + 'static {
    fn selector(&self) -> Result<&str, Status>;
    fn validate_next(&self) -> Result<(), Status>;
}

impl Frame for stt::StreamingRecognizeRequest {
    fn selector(&self) -> Result<&str, Status> {
        match &self.streaming_request {
            Some(stt::streaming_recognize_request::StreamingRequest::StreamingConfig(config)) => {
                config
                    .config
                    .as_ref()
                    .map(|c| c.model.as_str())
                    .ok_or_else(|| Status::invalid_argument("recognition config required"))
            }
            _ => Err(Status::invalid_argument("first frame must contain config")),
        }
    }
    fn validate_next(&self) -> Result<(), Status> {
        match &self.streaming_request {
            Some(stt::streaming_recognize_request::StreamingRequest::Audio(_)) => Ok(()),
            _ => Err(Status::invalid_argument(
                "subsequent frames must contain audio",
            )),
        }
    }
}
impl Frame for tts::StreamingSynthesizeRequest {
    fn selector(&self) -> Result<&str, Status> {
        match &self.streaming_request {
            Some(tts::streaming_synthesize_request::StreamingRequest::StreamingConfig(config)) => {
                config
                    .voice
                    .as_ref()
                    .map(|v| v.model_name.as_str())
                    .ok_or_else(|| Status::invalid_argument("voice config required"))
            }
            _ => Err(Status::invalid_argument("first frame must contain config")),
        }
    }
    fn validate_next(&self) -> Result<(), Status> {
        match &self.streaming_request {
            Some(tts::streaming_synthesize_request::StreamingRequest::Input(_)) => Ok(()),
            _ => Err(Status::invalid_argument(
                "subsequent frames must contain input",
            )),
        }
    }
}

async fn input_error(receiver: &mut mpsc::Receiver<Status>) -> Status {
    match receiver.recv().await {
        Some(status) => status,
        None => std::future::pending().await,
    }
}

impl Router {
    pub fn new(config: Config, backend: Arc<dyn Backend>) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(config.limits.max_concurrent_calls)),
            config: Arc::new(config),
            backend,
        }
    }
    pub(crate) fn admit(
        &self,
        method: &'static str,
        metadata: &MetadataMap,
    ) -> Result<Admission, Status> {
        let mut call = CallState::new(method, metadata);
        let result: Result<Deadline, Status> =
            (|| {
                let deadline = deadline(metadata, self.config.limits.default_timeout_ms)?;
                call._permit =
                    Some(self.permits.clone().try_acquire_owned().map_err(|_| {
                        Status::resource_exhausted("concurrent call limit reached")
                    })?);
                Ok(deadline)
            })();
        match result {
            Ok(end) => Ok(Admission {
                state: Arc::new(Mutex::new(Some(call))),
                end,
            }),
            Err(status) => {
                call.finish(status.code());
                Err(status)
            }
        }
    }
    fn enter<T>(
        &self,
        method: &'static str,
        request: &Request<T>,
    ) -> Result<(Admission, Deadline), Status> {
        let admission = match request.extensions().get::<Admission>() {
            Some(admission) => admission.clone(),
            None => self.admit(method, request.metadata())?,
        };
        let end = admission.end;
        Ok((admission, end))
    }
    fn request<T>(&self, data: T, metadata: &MetadataMap, end: Deadline) -> Request<T> {
        let mut request = Request::new(data);
        *request.metadata_mut() = approved_metadata(metadata);
        observability::inject_context(request.metadata_mut());
        request.set_timeout(end.saturating_duration_since(Deadline::now()));
        request
    }
    pub async fn recognize(
        &self,
        request: Request<stt::RecognizeRequest>,
    ) -> Result<Response<stt::RecognizeResponse>, Status> {
        let (mut call, end) = self.enter("Recognize", &request)?;
        let result = async {
            let selector = request
                .get_ref()
                .config
                .as_ref()
                .map(|c| c.model.as_str())
                .unwrap_or_default();
            let target = route(&self.config.routes.stt, selector)?;
            call.route(selector);
            let span = call.upstream();
            async {
                let (metadata, _, data) = request.into_parts();
                bounded(
                    end,
                    self.backend
                        .recognize(target, self.request(data, &metadata, end)),
                )
                .await
            }
            .instrument(span)
            .await
        }
        .await;
        self.unary_result(&mut call, result)
    }
    pub async fn synthesize(
        &self,
        request: Request<tts::SynthesizeSpeechRequest>,
    ) -> Result<Response<tts::SynthesizeSpeechResponse>, Status> {
        let (mut call, end) = self.enter("SynthesizeSpeech", &request)?;
        let result = async {
            let selector = request
                .get_ref()
                .voice
                .as_ref()
                .map(|v| v.model_name.as_str())
                .unwrap_or_default();
            let target = route(&self.config.routes.tts, selector)?;
            call.route(selector);
            let span = call.upstream();
            async {
                let (metadata, _, data) = request.into_parts();
                bounded(
                    end,
                    self.backend
                        .synthesize(target, self.request(data, &metadata, end)),
                )
                .await
            }
            .instrument(span)
            .await
        }
        .await;
        self.unary_result(&mut call, result)
    }
    fn unary_result<T>(
        &self,
        call: &mut Admission,
        result: Result<Response<T>, Status>,
    ) -> Result<Response<T>, Status> {
        match result {
            Ok(mut response) => {
                call.first();
                call.finish(Code::Ok);
                *response.metadata_mut() = approved_metadata(response.metadata());
                Ok(response)
            }
            Err(status) => {
                call.finish(status.code());
                Err(approved_status(status))
            }
        }
    }
    pub async fn recognize_stream(
        &self,
        request: Request<Streaming<stt::StreamingRecognizeRequest>>,
    ) -> Result<Response<Output<stt::StreamingRecognizeResponse>>, Status> {
        self.stream(
            "StreamingRecognize",
            request,
            &self.config.routes.stt,
            |target, request| async move { self.backend.recognize_stream(&target, request).await },
        )
        .await
    }
    pub async fn synthesize_stream(
        &self,
        request: Request<Streaming<tts::StreamingSynthesizeRequest>>,
    ) -> Result<Response<Output<tts::StreamingSynthesizeResponse>>, Status> {
        self.stream(
            "StreamingSynthesize",
            request,
            &self.config.routes.tts,
            |target, request| async move { self.backend.synthesize_stream(&target, request).await },
        )
        .await
    }
    async fn stream<I, O, F, Fut>(
        &self,
        method: &'static str,
        request: Request<Streaming<I>>,
        routes: &BTreeMap<String, String>,
        invoke: F,
    ) -> Result<Response<Output<O>>, Status>
    where
        I: Frame,
        O: Send + 'static,
        F: FnOnce(String, Request<Input<I>>) -> Fut,
        Fut: Future<Output = Result<Response<Streaming<O>>, Status>> + Send,
    {
        let (call, end) = self.enter(method, &request)?;
        let result = async {
            let (metadata, _, mut inbound) = request.into_parts();
            let first = bounded(end, inbound.message())
                .instrument(call.span())
                .await?
                .ok_or_else(|| Status::invalid_argument("first config required"))?;
            let selector = first.selector()?;
            let target = route(routes, selector)?.to_owned();
            call.route(selector);
            let span = call.upstream();
            let (sender, receiver) = mpsc::channel(self.config.limits.stream_buffer_capacity);
            let (errors, mut error_rx) = mpsc::channel(1);
            call.relay(tokio::spawn(
                async move {
                    if sender.send(first).await.is_err() {
                        return;
                    }
                    loop {
                        let next = bounded(end, inbound.message()).await;
                        match next {
                            Ok(Some(frame)) => {
                                if let Err(status) = frame.validate_next() {
                                    let _ = errors.send(status).await;
                                    return;
                                }
                                if sender.send(frame).await.is_err() {
                                    return;
                                }
                            }
                            Ok(None) => return,
                            Err(status) => {
                                let _ = errors.send(status).await;
                                return;
                            }
                        }
                    }
                }
                .instrument(span.clone()),
            ));
            let upstream = async {
                let input: Input<I> = tokio_stream::wrappers::ReceiverStream::new(receiver);
                let request = self.request(input, &metadata, end);
                tokio::select! {
                    biased;
                    status = input_error(&mut error_rx) => Err(status),
                    response = bounded(end, invoke(target, request)) => response,
                }
            }
            .instrument(span)
            .await?;
            Ok::<_, Status>((upstream, error_rx))
        }
        .await;
        let (upstream, mut error_rx) = match result {
            Ok(result) => result,
            Err(status) => {
                call.finish(status.code());
                return Err(approved_status(status));
            }
        };
        let (metadata, mut output, _) = upstream.into_parts();
        let stream = async_stream::stream! {
            // Ownership retains the permit and aborts the input relay on every exit/drop.
            let call = call;
            loop {
                let next = tokio::select! {
                    biased;
                    status = input_error(&mut error_rx) => Err(status),
                    result = bounded(end, output.message()).instrument(call.upstream()) => result,
                };
                match next {
                    Ok(Some(message)) => { call.first(); yield Ok(message); }
                    Ok(None) => {
                        match bounded(end, output.trailers()).await {
                            Ok(trailers) => {
                                call.finish(Code::Ok);
                                if let Some(trailers) = trailers {
                                    let trailers = approved_metadata(&trailers);
                                    if !trailers.is_empty() { yield Err(Status::with_metadata(Code::Ok, "", trailers)); }
                                }
                            }
                            Err(status) => { call.finish(status.code()); yield Err(approved_status(status)); }
                        }
                        break;
                    }
                    Err(status) => { call.finish(status.code()); yield Err(approved_status(status)); break; }
                }
            }
        };
        let mut response = Response::new(Box::pin(stream) as Output<O>);
        *response.metadata_mut() = approved_metadata(&metadata);
        Ok(response)
    }
}
