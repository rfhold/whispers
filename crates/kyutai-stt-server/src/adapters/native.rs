use std::{
    io::{BufRead, Read, Write},
    path::Path,
};

use anyhow::{Context, Result};
use candle::{DType, Tensor};
use candle_nn::VarBuilder;

use crate::{model, ports::FRAME_SAMPLES};

#[derive(serde::Serialize, serde::Deserialize)]
pub enum Command {
    Begin,
    Frame(Vec<f32>),
}

#[derive(serde::Serialize, serde::Deserialize)]
pub enum Reply {
    Ready,
    Words(Vec<String>),
}

pub fn run(dir: &Path, selection: crate::config::Device) -> Result<()> {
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
    let mut state = moshi::asr::State::new(1, 32, 0.0, mimi, lm)?;
    let step = |state: &mut moshi::asr::State, pcm: Vec<f32>| -> Result<Vec<String>> {
        anyhow::ensure!(pcm.len() == FRAME_SAMPLES, "invalid native PCM frame");
        let pcm = Tensor::from_vec(pcm, (1, 1, FRAME_SAMPLES), &device)?;
        state
            .step_pcm(pcm, conditions.as_ref(), &().into(), |_, _, _| ())?
            .into_iter()
            .filter_map(|msg| match msg {
                moshi::asr::AsrMsg::Word { tokens, .. } => Some(
                    tokenizer
                        .decode_piece_ids(&tokens)
                        .context("decode text tokens"),
                ),
                _ => None,
            })
            .collect()
    };
    for _ in 0..2 {
        step(&mut state, vec![0.; FRAME_SAMPLES])?;
    }
    let mut output = std::io::stdout().lock();
    send(&mut output, &Reply::Ready)?;
    let mut input = std::io::stdin().lock();
    loop {
        let mut line = Vec::new();
        let count = input.by_ref().take(131_073).read_until(b'\n', &mut line)?;
        if count == 0 {
            break;
        }
        anyhow::ensure!(
            count <= 131_072 && line.last() == Some(&b'\n'),
            "oversized worker command"
        );
        let reply = match serde_json::from_slice::<Command>(&line)? {
            Command::Begin => {
                state.reset()?;
                Reply::Words(vec![])
            }
            Command::Frame(pcm) => Reply::Words(step(&mut state, pcm)?),
        };
        send(&mut output, &reply)?;
    }
    Ok(())
}

fn send(output: &mut impl Write, reply: &Reply) -> Result<()> {
    serde_json::to_writer(&mut *output, reply)?;
    output.write_all(b"\n")?;
    output.flush()?;
    Ok(())
}
