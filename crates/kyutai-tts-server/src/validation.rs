use tonic::Status;
use whispers_proto::tts::*;

pub const MODEL: &str = "kyutai-tts-1.6b-en-fr";

pub fn invalid() -> Status {
    Status::invalid_argument("unsupported or missing synthesis configuration")
}

pub fn voice(value: Option<&VoiceSelectionParams>, default: &str) -> Result<(), Status> {
    let v = value.ok_or_else(invalid)?;
    if v.model_name != MODEL
        || (!v.name.is_empty() && v.name != default)
        || !matches!(v.language_code.as_str(), "en-US" | "fr-FR")
        || v.ssml_gender != 0
        || v.custom_voice.is_some()
        || v.voice_clone.is_some()
        || v.multi_speaker_voice_config.is_some()
    {
        return Err(invalid());
    }
    Ok(())
}

fn rate(value: f64) -> bool {
    value == 0.0 || value == 1.0
}

pub fn audio(v: Option<&AudioConfig>) -> Result<(), Status> {
    let v = v.ok_or_else(invalid)?;
    if v.audio_encoding != AudioEncoding::Linear16 as i32
        || !matches!(v.sample_rate_hertz, 0 | 24000)
        || !rate(v.speaking_rate)
        || v.pitch != 0.0
        || v.volume_gain_db != 0.0
        || !v.effects_profile_id.is_empty()
    {
        return Err(invalid());
    }
    Ok(())
}

pub fn streaming(v: &StreamingSynthesizeConfig, default: &str) -> Result<(), Status> {
    voice(v.voice.as_ref(), default)?;
    if v.custom_pronunciations.is_some() || v.advanced_voice_options.is_some() {
        return Err(invalid());
    }
    if let Some(a) = v.streaming_audio_config
        && (a.audio_encoding != AudioEncoding::Pcm as i32
            || !matches!(a.sample_rate_hertz, 0 | 24000)
            || !rate(a.speaking_rate))
    {
        return Err(invalid());
    }
    Ok(())
}

pub fn text(text: &str) -> Result<(), Status> {
    if text.contains(['<', '>']) || text.chars().any(|c| c.is_control() && !c.is_whitespace()) {
        return Err(Status::invalid_argument("only plain text is supported"));
    }
    Ok(())
}

pub fn wav(pcm: Vec<u8>) -> Vec<u8> {
    let size = pcm.len() as u32;
    let mut output = Vec::with_capacity(pcm.len() + 44);
    output.extend_from_slice(b"RIFF");
    output.extend_from_slice(&(size + 36).to_le_bytes());
    output.extend_from_slice(b"WAVEfmt \x10\0\0\0\x01\0\x01\0");
    output.extend_from_slice(&24000_u32.to_le_bytes());
    output.extend_from_slice(&48000_u32.to_le_bytes());
    output.extend_from_slice(b"\x02\0\x10\0data");
    output.extend_from_slice(&size.to_le_bytes());
    output.extend(pcm);
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wav_header_and_pcm_enum_are_distinct() {
        let bytes = wav(vec![1, 2]);
        assert_eq!(bytes.len(), 46);
        assert_eq!(&bytes[0..4], b"RIFF");
        assert_eq!(&bytes[40..44], &2_u32.to_le_bytes());
        assert_eq!(AudioEncoding::Pcm as i32, 7);
        assert_eq!(AudioEncoding::Linear16 as i32, 1);
    }

    #[test]
    fn unknown_selectors_and_options_rejected() {
        let mut v = VoiceSelectionParams {
            model_name: MODEL.into(),
            language_code: "en-US".into(),
            ..Default::default()
        };
        assert!(voice(Some(&v), "expresso-happy").is_ok());
        v.name = "remote/voice".into();
        assert!(voice(Some(&v), "expresso-happy").is_err());
        v.name.clear();
        v.model_name.clear();
        assert!(voice(Some(&v), "expresso-happy").is_err());
        assert!(text("<break/>").is_err());
        assert!(
            audio(Some(&AudioConfig {
                audio_encoding: 1,
                speaking_rate: f64::NAN,
                ..Default::default()
            }))
            .is_err()
        );
    }
}
