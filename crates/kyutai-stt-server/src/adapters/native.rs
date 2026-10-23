use std::path::Path;

use super::owner::Backend;
use crate::{model, ports::FRAME_SAMPLES};
use anyhow::{Context, Result};
use candle::{DType, Tensor};
use candle_nn::VarBuilder;

pub(super) fn load(dir: &Path, selection: crate::config::Device) -> Result<Box<dyn Backend>> {
    anyhow::ensure!(
        !moshi::lm::VERBOSE.with(|verbose| *verbose),
        "native verbose output is forbidden"
    );
    selection.validate()?;
    model::verify(dir)?;
    let device = selection.open()?;
    let cfg: moshi::lm::Config = toml::from_str(include_str!(
        "../../../../services/kyutai-stt/model/lm.toml"
    ))?;
    // Files are checksum-verified before mapping; serving requires an immutable model mount.
    let vb = unsafe {
        VarBuilder::from_mmaped_safetensors(&[dir.join("model.safetensors")], DType::F32, &device)?
    };
    let lm = moshi::lm::LmModel::new(&cfg, moshi::nn::MaybeQuantizedVarBuilder::Real(vb))?;
    let conditions = lm
        .condition_provider()
        .map(|cp| cp.learnt_padding("delay"))
        .transpose()?;
    let vb = unsafe {
        VarBuilder::from_mmaped_safetensors(
            &[dir.join("mimi-pytorch-e351c8d8@125.safetensors")],
            DType::F32,
            &device,
        )?
    };
    let mut mimi_cfg = moshi::mimi::Config::v0_1(Some(cfg.audio_codebooks));
    mimi_cfg.transformer.max_seq_len = cfg.transformer.max_seq_len * 2;
    let mimi = moshi::mimi::Mimi::new(mimi_cfg, vb)?;
    let tokenizer =
        sentencepiece::SentencePieceProcessor::open(dir.join("tokenizer_en_audio_4000.model"))?;
    let state = moshi::asr::State::new(1, 32, 0.0, mimi, lm)?;
    let mut native = Native {
        state,
        device,
        tokenizer,
        conditions,
    };
    for _ in 0..2 {
        native.step(vec![0.; FRAME_SAMPLES])?;
    }
    native.reset()?;
    Ok(Box::new(native))
}

struct Native {
    state: moshi::asr::State,
    device: candle::Device,
    tokenizer: sentencepiece::SentencePieceProcessor,
    conditions: Option<moshi::conditioner::Condition>,
}

impl super::owner::Backend for Native {
    fn step(&mut self, pcm: Vec<f32>) -> Result<Vec<crate::ports::Event>> {
        anyhow::ensure!(pcm.len() == FRAME_SAMPLES, "invalid native PCM frame");
        let pcm = Tensor::from_vec(pcm, (1, 1, FRAME_SAMPLES), &self.device)?;
        self.state
            .step_pcm(pcm, self.conditions.as_ref(), &().into(), |_, _, _| ())?
            .into_iter()
            .filter_map(|msg| match msg {
                moshi::asr::AsrMsg::Word {
                    tokens, start_time, ..
                } => Some(
                    self.tokenizer
                        .decode_piece_ids(&tokens)
                        .context("decode text tokens")
                        .map(|text| crate::ports::Event::Word {
                            text,
                            tokens,
                            start_time,
                        }),
                ),
                moshi::asr::AsrMsg::EndWord { stop_time, .. } => {
                    Some(Ok(crate::ports::Event::EndWord { stop_time }))
                }
                _ => None,
            })
            .collect()
    }

    fn reset(&mut self) -> Result<()> {
        self.device.synchronize()?;
        self.state.reset()?;
        self.device.synchronize()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn native_privacy_guard_subprocess_probe() {
        let Ok(expected) = std::env::var("WHISPERS_TEST_NATIVE_PRIVACY_EXPECTATION") else {
            return;
        };
        let error = std::thread::spawn(|| {
            super::load(
                std::path::Path::new("/nonexistent-kyutai-stt-privacy-models"),
                crate::config::Device::Cpu,
            )
            .err()
            .expect("startup must reject unavailable models")
            .to_string()
        })
        .join()
        .unwrap();
        match expected.as_str() {
            "privacy" => assert_eq!(error, "native verbose output is forbidden"),
            "validation" => assert!(error.contains("missing model artifact"), "{error}"),
            _ => panic!("invalid privacy test expectation"),
        }
    }

    #[test]
    fn verbose_environment_privacy_guard_precedes_model_access_in_isolated_processes() {
        for value in [
            Some("1"),
            Some("true"),
            Some("false"),
            Some("00"),
            Some(" "),
            None,
            Some(""),
            Some("0"),
        ] {
            let reject = value.is_some_and(|value| !value.is_empty() && value != "0");
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "adapters::native::tests::native_privacy_guard_subprocess_probe",
                    "--nocapture",
                ])
                .env(
                    "WHISPERS_TEST_NATIVE_PRIVACY_EXPECTATION",
                    if reject { "privacy" } else { "validation" },
                )
                .env_remove("MIMI_VERBOSE");
            if let Some(value) = value {
                command.env("MIMI_VERBOSE", value);
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.stderr.is_empty());
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(stdout.contains("1 passed; 0 failed"));
            for forbidden in [
                "logits",
                "audio_ids",
                "text_token",
                "native verbose output",
                "missing model artifact",
            ] {
                assert!(!stdout.contains(forbidden));
            }
        }
    }

    #[test]
    fn upstream_kv_cache_rolls_beyond_model_sequence_length_without_reset() {
        let cfg: moshi::lm::Config = toml::from_str(include_str!(
            "../../../../services/kyutai-stt/model/lm.toml"
        ))
        .unwrap();
        let mut cache = moshi::kv_cache::KvCache::new(2, cfg.transformer.context);
        let value =
            candle::Tensor::zeros((1, 1, 1, 1), candle::DType::F32, &candle::Device::Cpu).unwrap();
        for _ in 0..=cfg.transformer.max_seq_len {
            let (key, _) = cache.append(&value, &value).unwrap();
            assert!(key.dim(2).unwrap() <= cfg.transformer.context);
        }
    }
}
