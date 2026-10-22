use anyhow::{Context, Result, bail, ensure};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{FromSample, SampleFormat, SizedSample, Stream, StreamConfig};
use rtrb::{Consumer, Producer, RingBuffer};
use std::collections::VecDeque;
use std::sync::{
    Arc,
    atomic::{AtomicU8, AtomicU32, AtomicUsize, Ordering},
};
use std::time::Duration;

pub const RATE: usize = 24_000;
pub const FRAME_SAMPLES: usize = 1_920;

// A finite, centered windowed-sinc filter. Integer phase preserves continuity
// across chunks; 32 input samples of lookahead provide anti-alias filtering.
pub struct Resampler {
    input_rate: u64,
    output_rate: u64,
    buffer: VecDeque<f32>,
    base: i64,
    total: u64,
    next: u64,
}

impl Resampler {
    pub fn new(input_rate: usize, output_rate: usize) -> Self {
        assert!(input_rate > 0 && output_rate > 0);
        Self {
            input_rate: input_rate as u64,
            output_rate: output_rate as u64,
            buffer: VecDeque::new(),
            base: 0,
            total: 0,
            next: 0,
        }
    }

    pub fn process(&mut self, input: &[f32], finish: bool) -> Vec<f32> {
        self.buffer.extend(input.iter().copied());
        self.total += input.len() as u64;
        let mut output = Vec::new();
        let cutoff = 0.45 * (self.output_rate as f64 / self.input_rate as f64).min(1.0);
        while self.next * self.input_rate < self.total * self.output_rate {
            let position = self.next as f64 * self.input_rate as f64 / self.output_rate as f64;
            let center = position.floor() as i64;
            if !finish && center + 32 >= self.total as i64 {
                break;
            }
            let mut value = 0.0;
            let mut weight = 0.0;
            for index in center - 31..=center + 32 {
                let distance = index as f64 - position;
                if distance.abs() >= 32.0 {
                    continue;
                }
                let x = 2.0 * cutoff * distance;
                let sinc = if x.abs() < 1e-10 {
                    1.0
                } else {
                    (std::f64::consts::PI * x).sin() / (std::f64::consts::PI * x)
                };
                let coefficient = 2.0
                    * cutoff
                    * sinc
                    * 0.5
                    * (1.0 + (std::f64::consts::PI * distance / 32.0).cos());
                let sample = if index >= self.base && index < self.total as i64 {
                    self.buffer[(index - self.base) as usize] as f64
                } else {
                    0.0
                };
                value += coefficient * sample;
                weight += coefficient;
            }
            output.push((value / weight) as f32);
            self.next += 1;
            let keep = (self.next * self.input_rate / self.output_rate) as i64 - 31;
            while self.base < keep && !self.buffer.is_empty() {
                self.buffer.pop_front();
                self.base += 1;
            }
        }
        output
    }
}

pub fn pcm16(samples: &[f32]) -> Vec<u8> {
    samples
        .iter()
        .flat_map(|sample| {
            let value = (sample.clamp(-1.0, 1.0) * 32768.0)
                .round()
                .clamp(-32768.0, 32767.0) as i16;
            value.to_le_bytes()
        })
        .collect()
}

fn validate(config: &StreamConfig) -> Result<()> {
    ensure!(
        (1..=8).contains(&config.channels),
        "device must have 1–8 channels"
    );
    ensure!(
        (8_000..=192_000).contains(&config.sample_rate.0),
        "device sample rate must be 8–192 kHz"
    );
    Ok(())
}

pub struct Capture {
    stream: Option<Stream>,
    consumer: Consumer<f32>,
    resampler: Resampler,
    state: Arc<AtomicU8>,
    level: Arc<AtomicU32>,
}

impl Capture {
    pub fn open(seconds: u64) -> Result<Self> {
        let device = cpal::default_host()
            .default_input_device()
            .context("no default input device")?;
        let supported = device
            .default_input_config()
            .context("default input configuration")?;
        let format = supported.sample_format();
        let config: StreamConfig = supported.into();
        validate(&config)?;
        let limit = crate::storage::byte_limit(seconds, config.sample_rate.0 as usize)? / 2;
        let (producer, consumer) = RingBuffer::new(config.sample_rate.0 as usize * 2);
        let state = Arc::new(AtomicU8::new(0));
        let level = Arc::new(AtomicU32::new(0));
        let stream = match format {
            SampleFormat::F32 => input::<f32>(
                &device,
                &config,
                producer,
                state.clone(),
                level.clone(),
                limit,
            ),
            SampleFormat::I16 => input::<i16>(
                &device,
                &config,
                producer,
                state.clone(),
                level.clone(),
                limit,
            ),
            SampleFormat::U16 => input::<u16>(
                &device,
                &config,
                producer,
                state.clone(),
                level.clone(),
                limit,
            ),
            _ => bail!("unsupported input format {format}; use f32, i16, or u16 default audio"),
        }?;
        stream
            .play()
            .context("start microphone (check microphone permissions)")?;
        Ok(Self {
            stream: Some(stream),
            consumer,
            resampler: Resampler::new(config.sample_rate.0 as usize, RATE),
            state,
            level,
        })
    }

    pub fn level(&self) -> f32 {
        f32::from_bits(self.level.load(Ordering::Relaxed))
    }
    pub fn capped(&self) -> bool {
        self.state.load(Ordering::Relaxed) == 3
    }

    pub fn drain(&mut self, finish: bool) -> Result<Vec<u8>> {
        if finish {
            self.stream.take();
        }
        match self.state.load(Ordering::Relaxed) {
            1 => bail!("microphone buffer overflow; take is incomplete, press N"),
            2 => bail!("microphone device error; press N"),
            _ => {}
        }
        let available = self.consumer.slots();
        let mut input = Vec::with_capacity(available);
        for _ in 0..available {
            if let Ok(sample) = self.consumer.pop() {
                input.push(sample);
            }
        }
        Ok(pcm16(&self.resampler.process(&input, finish)))
    }
}

fn input<T>(
    device: &cpal::Device,
    config: &StreamConfig,
    mut producer: Producer<f32>,
    state: Arc<AtomicU8>,
    level: Arc<AtomicU32>,
    limit: usize,
) -> Result<Stream>
where
    T: SizedSample,
    f32: FromSample<T>,
{
    let channels = config.channels as usize;
    let mut count = 0;
    let error_state = state.clone();
    Ok(device.build_input_stream(
        config,
        move |data: &[T], _| {
            if state.load(Ordering::Relaxed) != 0 {
                return;
            }
            let mut peak = 0.0f32;
            for frame in data.chunks_exact(channels) {
                if count >= limit {
                    state.store(3, Ordering::Relaxed);
                    break;
                }
                let mono = frame
                    .iter()
                    .map(|sample| sample.to_sample::<f32>())
                    .sum::<f32>()
                    / channels as f32;
                peak = peak.max(mono.abs());
                if producer.push(mono).is_err() {
                    state.store(1, Ordering::Relaxed);
                    break;
                }
                count += 1;
            }
            level.store(peak.to_bits(), Ordering::Relaxed);
        },
        move |_| {
            error_state.store(2, Ordering::Relaxed);
        },
        None,
    )?)
}

pub struct Playback {
    pub stream: Stream,
    pub sink: Sink,
}

pub struct Sink {
    producer: Producer<f32>,
    state: Arc<AtomicU8>,
    consumed: Arc<AtomicUsize>,
    tail_micros: Arc<AtomicUsize>,
    submitted: usize,
    resampler: Resampler,
}

impl Playback {
    pub fn open() -> Result<Self> {
        let device = cpal::default_host()
            .default_output_device()
            .context("no default output device")?;
        let supported = device
            .default_output_config()
            .context("default output configuration")?;
        let format = supported.sample_format();
        let config: StreamConfig = supported.into();
        validate(&config)?;
        let (producer, consumer) = RingBuffer::new(config.sample_rate.0 as usize * 2);
        let state = Arc::new(AtomicU8::new(0));
        let consumed = Arc::new(AtomicUsize::new(0));
        let tail_micros = Arc::new(AtomicUsize::new(0));
        let stream = match format {
            SampleFormat::F32 => output::<f32>(
                &device,
                &config,
                consumer,
                state.clone(),
                consumed.clone(),
                tail_micros.clone(),
            ),
            SampleFormat::I16 => output::<i16>(
                &device,
                &config,
                consumer,
                state.clone(),
                consumed.clone(),
                tail_micros.clone(),
            ),
            SampleFormat::U16 => output::<u16>(
                &device,
                &config,
                consumer,
                state.clone(),
                consumed.clone(),
                tail_micros.clone(),
            ),
            _ => bail!("unsupported output format {format}; use f32, i16, or u16 default audio"),
        }?;
        stream.play().context("start speakers")?;
        Ok(Self {
            stream,
            sink: Sink {
                producer,
                state,
                consumed,
                tail_micros,
                submitted: 0,
                resampler: Resampler::new(RATE, config.sample_rate.0 as usize),
            },
        })
    }
}

fn output<T>(
    device: &cpal::Device,
    config: &StreamConfig,
    mut consumer: Consumer<f32>,
    state: Arc<AtomicU8>,
    consumed: Arc<AtomicUsize>,
    tail_micros: Arc<AtomicUsize>,
) -> Result<Stream>
where
    T: SizedSample + FromSample<f32>,
{
    let channels = config.channels as usize;
    let sample_rate = config.sample_rate.0 as u64;
    Ok(device.build_output_stream(
        config,
        move |data: &mut [T], info| {
            let mut count = 0;
            for frame in data.chunks_exact_mut(channels) {
                let sample = match consumer.pop() {
                    Ok(sample) => {
                        count += 1;
                        sample
                    }
                    Err(_) => 0.0,
                };
                frame.fill(T::from_sample(sample));
            }
            let timestamp = info.timestamp();
            let latency = timestamp
                .playback
                .duration_since(&timestamp.callback)
                .unwrap_or_default();
            let buffer = Duration::from_micros(
                data.len() as u64 / channels as u64 * 1_000_000 / sample_rate,
            );
            tail_micros.store((latency + buffer).as_micros() as usize, Ordering::Relaxed);
            consumed.fetch_add(count, Ordering::Release);
        },
        move |_| {
            state.store(1, Ordering::Relaxed);
        },
        None,
    )?)
}

impl Sink {
    pub async fn write(&mut self, pcm: &[u8], finish: bool) -> Result<()> {
        ensure!(pcm.len().is_multiple_of(2), "odd-length PCM response");
        let samples: Vec<_> = pcm
            .chunks_exact(2)
            .map(|bytes| i16::from_le_bytes([bytes[0], bytes[1]]) as f32 / 32768.0)
            .collect();
        for sample in self.resampler.process(&samples, finish) {
            let mut sample = sample.clamp(-1.0, 1.0);
            loop {
                ensure!(
                    self.state.load(Ordering::Relaxed) == 0,
                    "output device error"
                );
                match self.producer.push(sample) {
                    Ok(()) => {
                        self.submitted += 1;
                        break;
                    }
                    Err(rtrb::PushError::Full(value)) => {
                        sample = value;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn drain(&mut self) -> Result<()> {
        while self.consumed.load(Ordering::Acquire) < self.submitted {
            ensure!(
                self.state.load(Ordering::Relaxed) == 0,
                "output device error"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The callback submits audio before the hardware plays it.
        let tail = Duration::from_micros(self.tail_micros.load(Ordering::Relaxed) as u64);
        tokio::time::sleep(tail + Duration::from_millis(10)).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pcm_endianness_clipping_and_framing() {
        assert_eq!(
            pcm16(&[-2.0, -1.0, 0.0, 1.0, 2.0]),
            [0, 128, 0, 128, 0, 0, 255, 127, 255, 127]
        );
        const {
            assert!(FRAME_SAMPLES * 2 <= 15_360);
        }
        assert_eq!(crate::storage::byte_limit(60, RATE).unwrap(), 2_880_000);
    }

    #[test]
    fn resampling_is_chunk_invariant_and_exact_length() {
        for (from, to) in [
            (48_000, 24_000),
            (44_100, 24_000),
            (24_000, 48_000),
            (24_000, 44_100),
            (192_000, 24_000),
            (8_000, 24_000),
            (24_000, 192_000),
            (24_000, 8_000),
        ] {
            let input: Vec<_> = (0..from / 10).map(|i| (i as f32 * 0.1).sin()).collect();
            let whole = Resampler::new(from, to).process(&input, true);
            let mut split = Resampler::new(from, to);
            let mut output = Vec::new();
            for chunk in input.chunks(37) {
                output.extend(split.process(chunk, false));
            }
            output.extend(split.process(&[], true));
            assert_eq!(whole, output);
            assert_eq!(whole.len(), to / 10);
            assert!(split.buffer.len() <= 64);
        }
    }

    #[test]
    fn downsample_rejects_above_nyquist() {
        let input: Vec<_> = (0..4800)
            .map(|i| (2.0 * std::f32::consts::PI * 18_000.0 * i as f32 / 48_000.0).sin())
            .collect();
        let output = Resampler::new(48_000, RATE).process(&input, true);
        let rms = (output[100..2300].iter().map(|x| x * x).sum::<f32>() / 2200.0).sqrt();
        assert!(rms < 0.01, "alias RMS {rms}");
    }

    #[test]
    fn ring_overflow_is_explicit() {
        let (mut producer, mut consumer) = RingBuffer::new(2);
        producer.push(1.0).unwrap();
        producer.push(2.0).unwrap();
        assert!(producer.push(3.0).is_err());
        assert_eq!(consumer.pop(), Ok(1.0));
        assert_eq!(consumer.pop(), Ok(2.0));
    }
}
