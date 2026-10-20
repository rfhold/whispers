use serde::Deserialize;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: String,
    pub python: String,
    pub worker: String,
    pub model_dir: String,
    #[serde(default = "cpu_device")]
    pub device: String,
    pub default_voice: String,
    pub load_timeout_seconds: u64,
    pub session_timeout_seconds: u64,
    pub max_text_bytes: usize,
    pub max_audio_seconds: usize,
    pub max_steps: usize,
    pub threads: usize,
}

fn cpu_device() -> String {
    "cpu".into()
}

pub fn valid_device(device: &str) -> bool {
    device == "cpu"
        || device.strip_prefix("cuda:").is_some_and(|ordinal| {
            ordinal
                .parse::<u32>()
                .is_ok_and(|n| n.to_string() == ordinal)
        })
}

impl Config {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !valid_device(&self.device) {
            return Err("device must be cpu or cuda:<nonnegative ordinal>");
        }
        if self.default_voice != "expresso-happy"
            || !(1..=3600).contains(&self.load_timeout_seconds)
            || !(1..=600).contains(&self.session_timeout_seconds)
            || !(1..=5000).contains(&self.max_text_bytes)
            || !(1..=120).contains(&self.max_audio_seconds)
            || !(1..=10000).contains(&self.max_steps)
            || !(1..=64).contains(&self.threads)
        {
            return Err("unsupported configuration limits or voice");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn devices_are_explicit_and_canonical() {
        assert_eq!(cpu_device(), "cpu");
        for device in ["cpu", "cuda:0", "cuda:12", "cuda:4294967295"] {
            assert!(valid_device(device));
        }
        for device in [
            "cuda",
            "cuda:-1",
            "cuda:01",
            "cuda:+1",
            "cuda:4294967296",
            "mps",
            "CPU",
        ] {
            assert!(!valid_device(device));
        }
    }

    #[test]
    fn container_devices_preserve_cpu_default() {
        let cpu: Config =
            toml::from_str(include_str!("../../../config/kyutai-tts-cpu.toml")).unwrap();
        let cuda: Config =
            toml::from_str(include_str!("../../../config/kyutai-tts-cuda.toml")).unwrap();
        assert_eq!(cpu.device, "cpu");
        assert_eq!(cuda.device, "cuda:0");
        assert!(cpu.validate().is_ok());
        assert!(cuda.validate().is_ok());
    }
}
