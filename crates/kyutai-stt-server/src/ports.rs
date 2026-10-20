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

#[async_trait::async_trait]
pub trait Inference: Send + Sync {
    async fn begin(&self) -> Result<(), Error>;
    async fn frame(&self, pcm: Vec<f32>) -> Result<Vec<String>, Error>;
    async fn release(&self, cancel: bool);
}
