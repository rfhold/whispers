pub use whispers_observability::{ObservabilityGuard, inject_context, parent_context};

pub fn init() -> Result<ObservabilityGuard, Box<dyn std::error::Error + Send + Sync>> {
    whispers_observability::init("whispers", env!("CARGO_PKG_VERSION"), &["whispers_server"])
}
