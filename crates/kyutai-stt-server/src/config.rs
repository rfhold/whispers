use std::{net::SocketAddr, path::PathBuf};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(try_from = "String")]
pub enum Device {
    #[default]
    Cpu,
    Cuda(usize),
}

impl std::str::FromStr for Device {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "cpu" {
            return Ok(Self::Cpu);
        }
        if let Some(ordinal) = value.strip_prefix("cuda:") {
            anyhow::ensure!(
                !ordinal.is_empty() && ordinal.bytes().all(|b| b.is_ascii_digit()),
                "device must be cpu or cuda:<nonnegative ordinal>"
            );
            return Ok(Self::Cuda(ordinal.parse()?));
        }
        anyhow::bail!("device must be cpu or cuda:<nonnegative ordinal>")
    }
}

impl TryFrom<String> for Device {
    type Error = anyhow::Error;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl std::fmt::Display for Device {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cpu => f.write_str("cpu"),
            Self::Cuda(ordinal) => write!(f, "cuda:{ordinal}"),
        }
    }
}

impl Device {
    pub fn validate(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self == Self::Cpu || cfg!(feature = "cuda"),
            "CUDA device requested but this binary was built without the cuda feature"
        );
        Ok(())
    }

    pub fn open(self) -> anyhow::Result<candle::Device> {
        self.validate()?;
        match self {
            Self::Cpu => Ok(candle::Device::Cpu),
            Self::Cuda(ordinal) => {
                use anyhow::Context;
                candle::Device::new_cuda(ordinal).context("initialize requested CUDA device")
            }
        }
    }
}

#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub model_id: String,
    pub model_dir: PathBuf,
    #[serde(default)]
    pub device: Device,
    pub max_audio_seconds: u32,
    pub request_timeout_seconds: u64,
    pub startup_timeout_seconds: u64,
    pub diarization: Option<DiarizationConfig>,
}

#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiarizationConfig {
    pub python: PathBuf,
    pub worker_path: PathBuf,
    pub model_dir: PathBuf,
    pub scratch_dir: PathBuf,
    pub device: Device,
    pub max_audio_seconds: u32,
    pub finalization_timeout_seconds: u64,
}

impl DiarizationConfig {
    pub fn max_audio_bytes(&self) -> usize {
        self.max_audio_seconds as usize * 48_000
    }
}

impl Config {
    pub fn read(path: &std::path::Path) -> anyhow::Result<Self> {
        let config: Self = toml::from_str(&std::fs::read_to_string(path)?)?;
        config.device.validate()?;
        anyhow::ensure!(!config.model_id.is_empty(), "model_id must not be empty");
        anyhow::ensure!(
            (1..=300).contains(&config.max_audio_seconds),
            "max_audio_seconds must be 1..300"
        );
        anyhow::ensure!(
            (1..=28_800).contains(&config.request_timeout_seconds),
            "request timeout must be 1..28800 seconds"
        );
        anyhow::ensure!(
            (1..=3600).contains(&config.startup_timeout_seconds),
            "startup timeout must be 1..3600 seconds"
        );
        if let Some(d) = &config.diarization {
            anyhow::ensure!(
                (1..=14_400).contains(&d.max_audio_seconds),
                "diarization audio limit must be 1..14400"
            );
            anyhow::ensure!(
                (1..=14_400).contains(&d.finalization_timeout_seconds),
                "diarization timeout must be 1..14400"
            );
            anyhow::ensure!(d.scratch_dir.is_absolute(), "scratch_dir must be absolute");
            anyhow::ensure!(
                !d.python.as_os_str().is_empty()
                    && !d.worker_path.as_os_str().is_empty()
                    && !d.model_dir.as_os_str().is_empty(),
                "diarization paths required"
            );
        }
        Ok(config)
    }

    pub fn max_audio_bytes(&self) -> usize {
        self.max_audio_seconds as usize * 24_000 * 2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_selection_is_explicit() {
        assert_eq!(Device::default(), Device::Cpu);
        assert!(matches!(Device::Cpu.open().unwrap(), candle::Device::Cpu));
        for device in [Device::Cpu, Device::Cuda(0), Device::Cuda(7)] {
            assert_eq!(device.to_string().parse::<Device>().unwrap(), device);
        }
        for invalid in [
            "cuda",
            "cuda:-1",
            "cuda:+1",
            "cuda:",
            "cuda:1:2",
            "metal",
            "CPU",
            "cuda:9999999999999999999999999999999999999999",
        ] {
            assert!(invalid.parse::<Device>().is_err(), "{invalid}");
        }
        let config: Config =
            toml::from_str(include_str!("../../../config/kyutai-stt-cpu.toml")).unwrap();
        assert_eq!(config.device, Device::Cpu);
        let config: Config =
            toml::from_str(include_str!("../../../config/kyutai-stt-cuda.toml")).unwrap();
        assert_eq!(config.device, Device::Cuda(0));
    }

    #[cfg(not(feature = "cuda"))]
    #[test]
    fn cpu_binary_rejects_cuda_without_loading_model() {
        let error = Config::read(
            &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/kyutai-stt-cuda.toml"),
        )
        .err()
        .unwrap();
        assert!(error.to_string().contains("without the cuda feature"));
        assert!(Device::Cuda(0).open().is_err());
    }
}
