use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use whispers_proto::stt;

const MAX_WAIT: Duration = Duration::from_secs(30);
const UNKNOWN_MS: u64 = 60_000;

#[derive(Default)]
pub(crate) struct Scheduler {
    endpoints: Mutex<BTreeMap<String, Arc<Endpoint>>>,
}

#[derive(Default)]
struct Endpoint {
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    active: bool,
    next: u64,
    waiting: BTreeMap<u64, Entry>,
}

struct Entry {
    since: Instant,
    duration_ms: Option<u64>,
}

impl State {
    fn next(&self, now: Instant) -> Option<u64> {
        self.waiting
            .iter()
            .min_by_key(|(id, entry)| {
                let aged = now.duration_since(entry.since) >= MAX_WAIT;
                (
                    !aged,
                    if aged {
                        0
                    } else {
                        entry.duration_ms.unwrap_or(UNKNOWN_MS)
                    },
                    **id,
                )
            })
            .map(|(id, _)| *id)
    }
}

impl Scheduler {
    pub(crate) fn enqueue(&self, target: &str, duration_ms: Option<u64>) -> Ticket {
        // URL canonicalization makes route aliases (including default ports) share a slot.
        let target = url::Url::parse(target)
            .expect("validated endpoint")
            .to_string();
        let endpoint = self
            .endpoints
            .lock()
            .unwrap()
            .entry(target)
            .or_default()
            .clone();
        let id = {
            let mut state = endpoint.state.lock().unwrap();
            let id = state.next;
            state.next += 1;
            state.waiting.insert(
                id,
                Entry {
                    since: Instant::now(),
                    duration_ms,
                },
            );
            id
        };
        Ticket { endpoint, id }
    }
}

pub(crate) struct Ticket {
    endpoint: Arc<Endpoint>,
    id: u64,
}

impl Ticket {
    pub(crate) fn update(&self, duration_ms: Option<u64>) {
        {
            let mut state = self.endpoint.state.lock().unwrap();
            let Some(entry) = state.waiting.get_mut(&self.id) else {
                return;
            };
            if entry.duration_ms == duration_ms {
                return;
            }
            entry.duration_ms = duration_ms;
        }
        self.endpoint.changed.notify_waiters();
    }

    pub(crate) async fn acquire(&self) -> Slot {
        loop {
            // Register before inspecting state so release cannot lose a wakeup.
            let changed = self.endpoint.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.endpoint.state.lock().unwrap();
                if !state.active && state.next(Instant::now()) == Some(self.id) {
                    state.waiting.remove(&self.id);
                    state.active = true;
                    return Slot(self.endpoint.clone());
                }
            }
            changed.await;
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.endpoint.state.lock().unwrap().waiting.remove(&self.id);
        self.endpoint.changed.notify_waiters();
    }
}

pub(crate) struct Slot(Arc<Endpoint>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().active = false;
        self.0.changed.notify_waiters();
    }
}

pub(crate) fn bytes_per_second(config: &stt::RecognitionConfig) -> Option<u64> {
    use stt::{explicit_decoding_config::AudioEncoding, recognition_config::DecodingConfig};
    let DecodingConfig::ExplicitDecodingConfig(config) = config.decoding_config.as_ref()? else {
        return None;
    };
    if !(8000..=48000).contains(&config.sample_rate_hertz)
        || !(1..=8).contains(&config.audio_channel_count)
    {
        return None;
    }
    let width = match AudioEncoding::try_from(config.encoding).ok()? {
        AudioEncoding::Linear16 => 2,
        AudioEncoding::Mulaw | AudioEncoding::Alaw => 1,
        _ => return None,
    };
    Some(config.sample_rate_hertz as u64 * config.audio_channel_count as u64 * width)
}

pub(crate) fn duration_ms(bytes: u64, rate: Option<u64>) -> Option<u64> {
    rate.map(|rate| bytes.saturating_mul(1000) / rate)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimates_use_encoding_rate_and_channels_not_frame_count() {
        let mut config = stt::RecognitionConfig {
            decoding_config: Some(
                stt::recognition_config::DecodingConfig::ExplicitDecodingConfig(
                    stt::ExplicitDecodingConfig {
                        encoding: stt::explicit_decoding_config::AudioEncoding::Linear16 as i32,
                        sample_rate_hertz: 24_000,
                        audio_channel_count: 2,
                    },
                ),
            ),
            ..Default::default()
        };
        assert_eq!(duration_ms(96_000, bytes_per_second(&config)), Some(1000));
        if let Some(stt::recognition_config::DecodingConfig::ExplicitDecodingConfig(decoding)) =
            &mut config.decoding_config
        {
            decoding.encoding = stt::explicit_decoding_config::AudioEncoding::Mp3 as i32;
        }
        assert_eq!(bytes_per_second(&config), None);
        assert_eq!(bytes_per_second(&stt::RecognitionConfig::default()), None);
        assert_eq!(duration_ms(u64::MAX, None), None);
    }

    #[tokio::test]
    async fn aged_unknown_runs_before_new_short_audio() {
        let scheduler = Arc::new(Scheduler::default());
        let active = scheduler.enqueue("http://example.com", None);
        let slot = active.acquire().await;
        let unknown = scheduler.enqueue("http://example.com", None);
        unknown
            .endpoint
            .state
            .lock()
            .unwrap()
            .waiting
            .get_mut(&unknown.id)
            .unwrap()
            .since = Instant::now() - MAX_WAIT;
        let short = scheduler.enqueue("http://example.com", Some(1));
        let short = tokio::spawn(async move { short.acquire().await });
        drop(slot);
        let aged_slot = tokio::time::timeout(Duration::from_secs(1), unknown.acquire())
            .await
            .unwrap();
        assert!(!short.is_finished());
        drop(aged_slot);
        drop(
            tokio::time::timeout(Duration::from_secs(1), short)
                .await
                .unwrap()
                .unwrap(),
        );
    }

    #[tokio::test]
    async fn priority_updates_aging_and_removal() {
        let scheduler = Scheduler::default();
        let active = scheduler.enqueue("http://example.com", None);
        let slot = active.acquire().await;
        let long = scheduler.enqueue("http://example.com:80/", Some(100));
        let short = scheduler.enqueue("http://example.com/", Some(20));
        long.update(Some(200));
        assert_eq!(
            long.endpoint.state.lock().unwrap().next(Instant::now()),
            Some(short.id)
        );
        long.endpoint
            .state
            .lock()
            .unwrap()
            .waiting
            .get_mut(&long.id)
            .unwrap()
            .since = Instant::now() - MAX_WAIT;
        assert_eq!(
            long.endpoint.state.lock().unwrap().next(Instant::now()),
            Some(long.id)
        );
        drop(long);
        drop(slot);
        let _slot = short.acquire().await;
        assert!(short.endpoint.state.lock().unwrap().waiting.is_empty());
    }
}
