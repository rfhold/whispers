use serde::Deserialize;

pub fn valid_selector(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
}
use std::{collections::BTreeMap, net::SocketAddr};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub bind: SocketAddr,
    pub routes: Routes,
    pub limits: Limits,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Routes {
    pub stt: BTreeMap<String, String>,
    pub tts: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub max_message_bytes: usize,
    pub max_concurrent_calls: usize,
    pub stream_buffer_capacity: usize,
    pub connect_timeout_ms: u64,
    pub default_timeout_ms: u64,
    pub shutdown_timeout_ms: u64,
}

impl Config {
    pub fn from_yaml(input: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config: Self = serde_yaml::from_str(input)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let l = &self.limits;
        if !(1..=64 * 1024 * 1024).contains(&l.max_message_bytes)
            || !(1..=65536).contains(&l.max_concurrent_calls)
            || !(1..=1024).contains(&l.stream_buffer_capacity)
            || [
                l.connect_timeout_ms,
                l.default_timeout_ms,
                l.shutdown_timeout_ms,
            ]
            .iter()
            .any(|v| !(1..=86_400_000).contains(v))
        {
            return Err("invalid resource limits".into());
        }
        for (id, endpoint) in self.routes.stt.iter().chain(&self.routes.tts) {
            if !valid_selector(id) {
                return Err("invalid route identifier".into());
            }
            let url = url::Url::parse(endpoint)?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.path() != "/"
            {
                return Err("invalid backend endpoint".into());
            }
        }
        Ok(())
    }
}
