use crate::{
    config::Config,
    observability,
    ports::{Backend, Input, Output},
    telemetry,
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
use tracing::{Instrument, Span, instrument::WithSubscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use whispers_proto::{stt, tts};

#[derive(Clone)]
pub struct Router {
    pub config: Arc<Config>,
    backend: Arc<dyn Backend>,
    permits: Arc<Semaphore>,
    stt_scheduler: Arc<crate::scheduler::Scheduler>,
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

#[derive(Default)]
struct Counts {
    input_frames: std::sync::atomic::AtomicU64,
    input_bytes: std::sync::atomic::AtomicU64,
    output_frames: std::sync::atomic::AtomicU64,
    output_bytes: std::sync::atomic::AtomicU64,
}
impl Counts {
    fn input(&self, bytes: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        self.input_frames.fetch_add(1, Relaxed);
        self.input_bytes.fetch_add(bytes as u64, Relaxed);
    }
    fn output(&self, bytes: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        self.output_frames.fetch_add(1, Relaxed);
        self.output_bytes.fetch_add(bytes as u64, Relaxed);
    }
}

struct CallState {
    started: Instant,
    labels: Vec<KeyValue>,
    status: Code,
    first: bool,
    span: Span,
    upstream: Option<telemetry::Upstream>,
    upstream_done: Option<Instant>,
    counts: Arc<Counts>,
    stage: &'static str,
    _permit: Option<OwnedSemaphorePermit>,
    relay: Option<JoinHandle<()>>,
    stt_slot: Option<crate::scheduler::Slot>,
}

impl CallState {
    fn new(method: &'static str, metadata: &MetadataMap) -> Self {
        let span = tracing::info_span!(
            "whispers.rpc",
            otel.kind = "server",
            rpc.method = method,
            route = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            outcome = tracing::field::Empty,
            failure_stage = tracing::field::Empty,
            grpc_status = tracing::field::Empty,
            input_frames = tracing::field::Empty,
            input_bytes = tracing::field::Empty,
            output_frames = tracing::field::Empty,
            output_bytes = tracing::field::Empty
        );
        let _ = span.set_parent(observability::parent_context(metadata).unwrap_or_default());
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
            upstream_done: None,
            counts: Arc::default(),
            stage: "admission",
            _permit: None,
            relay: None,
            stt_slot: None,
        }
    }
    fn route(&mut self, route: &str) {
        self.span.record("route", route);
        self.labels.push(KeyValue::new("route", route.to_owned()));
    }
    fn first(&mut self) {
        if !self.first {
            self.first = true;
            telemetry::event(&self.span, "first_output");
            global::meter("whispers")
                .f64_histogram("rpc.time_to_first_output")
                .build()
                .record(self.started.elapsed().as_secs_f64(), &self.labels);
        }
    }
    fn finish(&mut self, code: Code) {
        self.status = code;
    }
    fn upstream_done(&mut self, code: Code) {
        self.end_upstream(Some(code), "incomplete");
    }
    fn abandon_upstream(&mut self, code: Code) {
        self.end_upstream(
            None,
            match code {
                Code::Cancelled => "cancelled",
                Code::DeadlineExceeded => "deadline",
                _ => "incomplete",
            },
        );
    }
    fn end_upstream(&mut self, code: Option<Code>, fallback: &'static str) {
        if let Some(mut upstream) = self.upstream.take() {
            upstream.finish(code, fallback);
            drop(upstream);
            self.upstream_done = Some(Instant::now());
            telemetry::event(&self.span, "upstream_complete");
        }
    }
}

impl Drop for CallState {
    fn drop(&mut self) {
        self.abandon_upstream(self.status);
        use std::sync::atomic::Ordering::Relaxed;
        self.span
            .record("input_frames", self.counts.input_frames.load(Relaxed));
        self.span
            .record("input_bytes", self.counts.input_bytes.load(Relaxed));
        self.span
            .record("output_frames", self.counts.output_frames.load(Relaxed));
        self.span
            .record("output_bytes", self.counts.output_bytes.load(Relaxed));
        if let Some(task) = self.relay.take() {
            task.abort();
        }
        // Active uses the same labels as its increment, before route selection.
        global::meter("whispers")
            .i64_up_down_counter("rpc.active")
            .build()
            .add(-1, &self.labels[..1]);
        self.labels = telemetry::terminal_labels(&self.labels, Some(self.status), "incomplete");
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
        if let Some(started) = self.upstream_done {
            telemetry::duration("rpc.downstream.drain", started, &self.labels);
        }
        self.span.record("outcome", telemetry::outcome(self.status));
        self.span.record(
            "failure_stage",
            if self.status == Code::Ok {
                ""
            } else {
                self.stage
            },
        );
        self.span.record("grpc_status", self.status as i64);
        telemetry::event(&self.span, "completion");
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
            .and_then(|s| s.upstream.as_ref().map(|u| u.span.clone()))
            .unwrap_or_else(Span::none)
    }
    fn counts(&self) -> Arc<Counts> {
        self.state
            .lock()
            .unwrap()
            .as_ref()
            .expect("live admission")
            .counts
            .clone()
    }
    pub(crate) fn stage(&self, stage: &'static str) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.stage = stage;
        }
    }
    fn event(&self, name: &'static str) {
        telemetry::event(&self.span(), name);
    }
    fn queue(&self) -> telemetry::Queue {
        let state = self.state.lock().unwrap();
        let s = state.as_ref().expect("live admission");
        telemetry::Queue::new(&s.span, &s.labels, self.end)
    }
    fn dispatch(&self) -> Span {
        let mut state = self.state.lock().unwrap();
        let s = state.as_mut().expect("live admission");
        s.stage = "upstream";
        s.upstream = Some(telemetry::Upstream::new(&s.span, &s.labels));
        s.upstream.as_ref().unwrap().span.clone()
    }
    fn upstream_done(&self, code: Code) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.upstream_done(code);
        }
    }
    fn abandon_upstream(&self, code: Code) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.abandon_upstream(code);
        }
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
    fn stt_slot(&self, slot: crate::scheduler::Slot) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.stt_slot = Some(slot);
        }
    }
    fn relay(&self, task: JoinHandle<()>) {
        if let Some(s) = self.state.lock().unwrap().as_mut() {
            s.relay = Some(task);
        } else {
            task.abort();
        }
    }
}

trait Frame: prost::Message + Send + 'static {
    fn selector(&self) -> Result<&str, Status>;
    fn validate_next(&self) -> Result<(), Status>;
    fn audio_rate(&self) -> Option<u64> {
        None
    }
    fn audio_bytes(&self) -> usize {
        0
    }
}

impl Frame for stt::StreamingRecognizeRequest {
    fn audio_rate(&self) -> Option<u64> {
        match &self.streaming_request {
            Some(stt::streaming_recognize_request::StreamingRequest::StreamingConfig(config)) => {
                config
                    .config
                    .as_ref()
                    .and_then(crate::scheduler::bytes_per_second)
            }
            _ => None,
        }
    }
    fn audio_bytes(&self) -> usize {
        match &self.streaming_request {
            Some(stt::streaming_recognize_request::StreamingRequest::Audio(bytes)) => bytes.len(),
            _ => 0,
        }
    }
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
            stt_scheduler: Arc::default(),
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
        call.stage("config");
        call.counts()
            .input(prost::Message::encoded_len(request.get_ref()));
        call.event("first_input");
        call.event("input_eof");
        let result = async {
            let selector = request
                .get_ref()
                .config
                .as_ref()
                .map(|c| c.model.as_str())
                .unwrap_or_default();
            let target = route(&self.config.routes.stt, selector)?;
            call.route(selector);
            let rate = request
                .get_ref()
                .config
                .as_ref()
                .and_then(crate::scheduler::bytes_per_second);
            let estimate = match &request.get_ref().audio_source {
                Some(stt::recognize_request::AudioSource::Content(bytes)) => {
                    crate::scheduler::duration_ms(bytes.len() as u64, rate)
                }
                _ => None,
            };
            call.stage("queue");
            let ticket = self.stt_scheduler.enqueue(target, estimate);
            let mut queue = call.queue();
            call.stt_slot(bounded(end, async { Ok(ticket.acquire().await) }).await?);
            queue.acquired();
            drop(queue);
            if Deadline::now() >= end {
                return Err(Status::deadline_exceeded("call deadline exceeded"));
            }
            let span = call.dispatch();
            async {
                let (metadata, _, data) = request.into_parts();
                bounded(end, async {
                    let result = self
                        .backend
                        .recognize(target, self.request(data, &metadata, end))
                        .await;
                    call.upstream_done(
                        result
                            .as_ref()
                            .map(|_| Code::Ok)
                            .unwrap_or_else(|s| s.code()),
                    );
                    result
                })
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
        call.stage("config");
        call.counts()
            .input(prost::Message::encoded_len(request.get_ref()));
        call.event("first_input");
        call.event("input_eof");
        let result = async {
            let selector = request
                .get_ref()
                .voice
                .as_ref()
                .map(|v| v.model_name.as_str())
                .unwrap_or_default();
            let target = route(&self.config.routes.tts, selector)?;
            call.route(selector);
            if Deadline::now() >= end {
                return Err(Status::deadline_exceeded("call deadline exceeded"));
            }
            let span = call.dispatch();
            async {
                let (metadata, _, data) = request.into_parts();
                bounded(end, async {
                    let result = self
                        .backend
                        .synthesize(target, self.request(data, &metadata, end))
                        .await;
                    call.upstream_done(
                        result
                            .as_ref()
                            .map(|_| Code::Ok)
                            .unwrap_or_else(|s| s.code()),
                    );
                    result
                })
                .await
            }
            .instrument(span)
            .await
        }
        .await;
        self.unary_result(&mut call, result)
    }
    fn unary_result<T: prost::Message>(
        &self,
        call: &mut Admission,
        result: Result<Response<T>, Status>,
    ) -> Result<Response<T>, Status> {
        if let Err(status) = &result {
            call.abandon_upstream(status.code());
        }
        match result {
            Ok(mut response) => {
                call.counts().output(response.get_ref().encoded_len());
                call.first();
                call.stage("downstream");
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
        O: prost::Message + Send + 'static,
        F: FnOnce(String, Request<Input<I>>) -> Fut,
        Fut: Future<Output = Result<Response<Streaming<O>>, Status>> + Send,
    {
        let (call, end) = self.enter(method, &request)?;
        call.stage("config");
        let result = async {
            let (metadata, _, mut inbound) = request.into_parts();
            let first = bounded(end, inbound.message())
                .instrument(call.span())
                .await?
                .ok_or_else(|| Status::invalid_argument("first config required"))?;
            let counts = call.counts();
            counts.input(first.encoded_len());
            call.event("first_input");
            let selector = first.selector()?;
            let target = route(routes, selector)?.to_owned();
            call.route(selector);
            let span = call.span();
            let rate = first.audio_rate();
            let ticket = (method == "StreamingRecognize")
                .then(|| Arc::new(self.stt_scheduler.enqueue(&target, None)));
            let relay_ticket = ticket.clone();
            let (sender, receiver) = mpsc::channel(self.config.limits.stream_buffer_capacity);
            let (errors, mut error_rx) = mpsc::channel(1);
            call.relay(tokio::spawn(
                async move {
                    if sender.send(first).await.is_err() {
                        return;
                    }
                    let mut observed_bytes = 0u64;
                    loop {
                        let next = bounded(end, inbound.message()).await;
                        match next {
                            Ok(Some(frame)) => {
                                counts.input(frame.encoded_len());
                                if let Err(status) = frame.validate_next() {
                                    let _ = errors.send(status).await;
                                    return;
                                }
                                observed_bytes =
                                    observed_bytes.saturating_add(frame.audio_bytes() as u64);
                                if let Some(ticket) = &relay_ticket {
                                    ticket.update(crate::scheduler::duration_ms(
                                        observed_bytes,
                                        rate.filter(|_| observed_bytes > 0),
                                    ));
                                }
                                if sender.send(frame).await.is_err() {
                                    return;
                                }
                            }
                            Ok(None) => {
                                telemetry::event(&tracing::Span::current(), "input_eof");
                                return;
                            }
                            Err(status) => {
                                let _ = errors.send(status).await;
                                return;
                            }
                        }
                    }
                }
                .instrument(span.clone())
                .with_current_subscriber(),
            ));
            let upstream = async {
                if let Some(ticket) = &ticket {
                    call.stage("queue");
                    let mut queue = call.queue();
                    let slot = tokio::select! {
                        biased;
                        status = input_error(&mut error_rx) => { queue.finish(status.code()); call.stage("input"); return Err(status); },
                        result = bounded(end, async { Ok(ticket.acquire().await) }) => result?,
                    };
                    call.stt_slot(slot);
                    queue.acquired();
                }
                if Deadline::now() >= end {
                    return Err(Status::deadline_exceeded("call deadline exceeded"));
                }
                let span = call.dispatch();
                let input: Input<I> = tokio_stream::wrappers::ReceiverStream::new(receiver);
                async {
                    let request = self.request(input, &metadata, end);
                    tokio::select! {
                        biased;
                        status = input_error(&mut error_rx) => { call.stage("input"); Err(status) },
                        response = bounded(end, async {
                            let response = invoke(target, request).await;
                            if let Err(status) = &response { call.upstream_done(status.code()); }
                            response
                        }) => response,
                    }
                }
                .instrument(span)
                .await
            }
            .instrument(span)
            .await?;
            Ok::<_, Status>((upstream, error_rx))
        }
        .await;
        let (upstream, mut error_rx) = match result {
            Ok(result) => result,
            Err(status) => {
                call.abandon_upstream(status.code());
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
                    status = input_error(&mut error_rx) => { call.stage("input"); Err(status) },
                    result = bounded(end, async {
                        let result = output.message().await;
                        match &result {
                            Ok(None) => call.upstream_done(Code::Ok),
                            Err(status) => call.upstream_done(status.code()),
                            Ok(Some(_)) => {},
                        }
                        result
                    }).instrument(call.upstream()) => result,
                };
                match next {
                    Ok(Some(message)) => { call.counts().output(message.encoded_len()); call.first(); yield Ok(message); }
                    Ok(None) => {
                        match bounded(end, output.trailers()).await {
                            Ok(trailers) => {
                                call.stage("downstream");
                                call.finish(Code::Ok);
                                if let Some(trailers) = trailers {
                                    let trailers = approved_metadata(&trailers);
                                    if !trailers.is_empty() { yield Err(Status::with_metadata(Code::Ok, "", trailers)); }
                                }
                            }
                            Err(status) => { call.abandon_upstream(status.code()); call.finish(status.code()); yield Err(approved_status(status)); }
                        }
                        break;
                    }
                    Err(status) => { call.abandon_upstream(status.code()); call.finish(status.code()); yield Err(approved_status(status)); break; }
                }
            }
        };
        let mut response = Response::new(Box::pin(stream) as Output<O>);
        *response.metadata_mut() = approved_metadata(&metadata);
        Ok(response)
    }
}

#[cfg(test)]
mod telemetry_tests {
    use super::*;
    use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing_subscriber::prelude::*;

    #[test]
    fn header_admission_roots_override_an_entered_ambient_parent() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("roots")));
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let ambient = tracing::info_span!("ambient");
        let ambient_trace = ambient.context().span().span_context().trace_id();
        let _entered = ambient.enter();
        for variant in 0..3 {
            let mut metadata = MetadataMap::new();
            if variant == 1 {
                metadata.insert("traceparent", "malformed".parse().unwrap());
            }
            if variant == 2 {
                for _ in 0..2 {
                    metadata.append(
                        "traceparent",
                        "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"
                            .parse()
                            .unwrap(),
                    );
                }
            }
            drop(CallState::new("Recognize", &metadata));
        }
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 3);
        for span in &spans {
            assert_eq!(span.name, "whispers.rpc");
            assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
            assert_ne!(span.span_context.trace_id(), ambient_trace);
        }
        assert_ne!(
            spans[0].span_context.trace_id(),
            spans[1].span_context.trace_id()
        );
        assert_ne!(
            spans[1].span_context.span_id(),
            spans[2].span_context.span_id()
        );
    }
}
