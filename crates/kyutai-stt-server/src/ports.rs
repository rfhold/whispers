#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    InvalidArgument,
    ResourceExhausted,
    Unavailable,
    Internal,
    Cancelled,
    DeadlineExceeded,
}

#[derive(Clone, Debug)]
pub struct Error {
    pub kind: ErrorKind,
    pub message: &'static str,
}

impl Error {
    pub fn code(&self) -> ErrorKind {
        self.kind
    }
    pub fn invalid_argument(message: &'static str) -> Self {
        Self {
            kind: ErrorKind::InvalidArgument,
            message,
        }
    }
    pub fn resource_exhausted(message: &'static str) -> Self {
        Self {
            kind: ErrorKind::ResourceExhausted,
            message,
        }
    }
    pub fn unavailable(message: &'static str) -> Self {
        Self {
            kind: ErrorKind::Unavailable,
            message,
        }
    }
    pub fn internal(message: &'static str) -> Self {
        Self {
            kind: ErrorKind::Internal,
            message,
        }
    }
    pub fn cancelled(message: &'static str) -> Self {
        Self {
            kind: ErrorKind::Cancelled,
            message,
        }
    }
    pub fn deadline_exceeded(message: &'static str) -> Self {
        Self {
            kind: ErrorKind::DeadlineExceeded,
            message,
        }
    }
}

pub const FRAME_SAMPLES: usize = 1920;
pub const FRAME_BYTES: usize = FRAME_SAMPLES * 2;
pub const DRAIN_FRAMES: usize = 66;

#[derive(Clone, Debug)]
pub enum Event {
    Word {
        text: String,
        tokens: Vec<u32>,
        start_time: f64,
    },
    EndWord {
        stop_time: f64,
    },
}

#[async_trait::async_trait]
pub trait Inference: Send + Sync {
    fn http_capacity(&self) -> usize {
        1
    }
    fn available(&self) -> bool {
        true
    }
    async fn begin(&self) -> Result<(), Error>;
    async fn frame(&self, pcm: Vec<f32>) -> Result<Vec<String>, Error>;
    async fn events(&self, _pcm: Vec<f32>) -> Result<Vec<Event>, Error> {
        Err(Error::internal("timed recognition events unsupported"))
    }
    async fn release(&self, cancel: bool) -> Result<(), Error>;
}
