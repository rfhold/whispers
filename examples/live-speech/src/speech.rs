use anyhow::{Context, Result, ensure};
use futures_util::{Stream, StreamExt, TryStreamExt};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use whispers_proto::{stt, tts};

use crate::audio::{RATE, Sink};

pub const DEFAULT_ENDPOINT: &str = "https://whispers.holdenitdown.net";
pub const DEADLINE: Duration = Duration::from_secs(300);
pub const QUEUE: usize = 16;

pub async fn connect(url: &str) -> Result<Channel> {
    let mut endpoint =
        Endpoint::from_shared(url.to_owned())?.connect_timeout(Duration::from_secs(10));
    if url.starts_with("https://") {
        endpoint = endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?;
    }
    endpoint
        .connect()
        .await
        .context("connect to native gRPC endpoint")
}

pub async fn check_connection(channel: Channel) -> Result<()> {
    use tonic_health::pb::{
        HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
    };
    let mut request = tonic::Request::new(HealthCheckRequest {
        service: String::new(),
    });
    request.set_timeout(Duration::from_secs(10));
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        HealthClient::new(channel).check(request),
    )
    .await??;
    ensure!(
        response.into_inner().status == ServingStatus::Serving as i32,
        "router health is not SERVING"
    );
    Ok(())
}

#[derive(Clone, Default, Debug, PartialEq)]
pub struct Transcript {
    pub text: String,
    pub is_final: bool,
    pub turns: String,
}

impl Transcript {
    fn update(
        &mut self,
        response: stt::StreamingRecognizeResponse,
        diarization: bool,
    ) -> Result<()> {
        for result in response.results {
            ensure!(
                !self.is_final || !diarization,
                "invalid response after final diarized transcript"
            );
            if let Some(alternative) = result.alternatives.into_iter().next() {
                let cap = if diarization { 1_048_576 } else { 65_536 };
                ensure!(
                    alternative.transcript.len() <= cap,
                    "transcript exceeds byte limit {cap}"
                );
                self.turns.clear();
                if diarization && result.is_final {
                    ensure!(
                        alternative.transcript.trim().is_empty() || !alternative.words.is_empty(),
                        "invalid final diarization response: missing words"
                    );
                    let mut label = None;
                    let mut reconstructed = String::new();
                    for word in alternative.words {
                        ensure!(
                            !word.word.is_empty() && !word.word.chars().any(char::is_whitespace),
                            "invalid final diarization response: expected whitespace words"
                        );
                        ensure!(
                            word.speaker_label.len() <= 256
                                && !word.speaker_label.chars().any(char::is_control),
                            "invalid final diarization response: unsafe speaker label"
                        );
                        let speaker = if word.speaker_label.trim().is_empty() {
                            "unknown"
                        } else {
                            &word.speaker_label
                        };
                        if label.as_deref() != Some(speaker) {
                            if !self.turns.is_empty() {
                                self.turns.push('\n');
                            }
                            self.turns.push_str(speaker);
                            self.turns.push(':');
                            label = Some(speaker.to_owned());
                        }
                        self.turns.push(' ');
                        self.turns.push_str(&word.word);
                        if !reconstructed.is_empty() {
                            reconstructed.push(' ');
                        }
                        reconstructed.push_str(&word.word);
                        ensure!(
                            self.turns.len() <= cap && reconstructed.len() <= cap,
                            "speaker transcript exceeds 1 MiB limit"
                        );
                    }
                    ensure!(
                        alternative
                            .transcript
                            .split_whitespace()
                            .eq(reconstructed.split_whitespace()),
                        "invalid final diarization response: words do not match cumulative transcript"
                    );
                }
                self.text = alternative.transcript;
                self.is_final = result.is_final;
            } else if diarization && result.is_final {
                anyhow::bail!("invalid final diarization response: missing alternative");
            }
        }
        Ok(())
    }
}

pub fn deadline(diarization: bool) -> Duration {
    if diarization {
        Duration::from_secs(28_800)
    } else {
        DEADLINE
    }
}

pub fn stt_config(diarization: bool) -> stt::StreamingRecognizeRequest {
    use stt::streaming_recognize_request::StreamingRequest;
    stt::StreamingRecognizeRequest {
        streaming_request: Some(StreamingRequest::StreamingConfig(
            stt::StreamingRecognitionConfig {
                config: Some(stt::RecognitionConfig {
                    model: "kyutai-stt-2.6b-en".into(),
                    features: diarization.then(|| stt::RecognitionFeatures {
                        diarization_config: Some(Default::default()),
                        ..Default::default()
                    }),
                    language_codes: vec!["en-US".into()],
                    decoding_config: Some(
                        stt::recognition_config::DecodingConfig::ExplicitDecodingConfig(
                            stt::ExplicitDecodingConfig {
                                encoding: 1,
                                sample_rate_hertz: RATE as i32,
                                audio_channel_count: 1,
                            },
                        ),
                    ),
                    ..Default::default()
                }),
                streaming_features: Some(stt::StreamingRecognitionFeatures {
                    interim_results: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn stt_requests(
    input: mpsc::Receiver<Vec<u8>>,
    diarization: bool,
) -> impl Stream<Item = stt::StreamingRecognizeRequest> {
    tokio_stream::iter([stt_config(diarization)]).chain(ReceiverStream::new(input).map(|audio| {
        stt::StreamingRecognizeRequest {
            streaming_request: Some(stt::streaming_recognize_request::StreamingRequest::Audio(
                audio,
            )),
            ..Default::default()
        }
    }))
}

pub async fn recognize(
    channel: Channel,
    input: mpsc::Receiver<Vec<u8>>,
    updates: watch::Sender<Transcript>,
    diarization: bool,
) -> Result<()> {
    tokio::time::timeout(deadline(diarization), async {
        let mut client = stt::speech_client::SpeechClient::new(channel)
            .max_decoding_message_size(if diarization { 4_194_304 } else { 131_072 });
        let mut request = tonic::Request::new(stt_requests(input, diarization));
        request.set_timeout(deadline(diarization));
        let responses = client.streaming_recognize(request).await?.into_inner();
        consume_transcripts(responses, updates, diarization).await
    })
    .await
    .context("STT session deadline exceeded")?
}

async fn consume_transcripts<S>(
    mut responses: S,
    updates: watch::Sender<Transcript>,
    diarization: bool,
) -> Result<()>
where
    S: Stream<Item = Result<stt::StreamingRecognizeResponse, tonic::Status>> + Unpin,
{
    let mut transcript = Transcript::default();
    while let Some(response) = responses.try_next().await? {
        transcript.update(response, diarization)?;
        updates.send_replace(transcript.clone());
    }
    ensure!(transcript.is_final, "STT ended without a final transcript");
    Ok(())
}

pub fn tts_requests(text: &str) -> Result<Vec<tts::StreamingSynthesizeRequest>> {
    use tts::streaming_synthesize_request::StreamingRequest;
    ensure!(!text.trim().is_empty(), "no final transcript to synthesize");
    ensure!(
        text.len() <= 5_000,
        "TTS accepts at most 5,000 UTF-8 text bytes"
    );
    let mut requests = vec![tts::StreamingSynthesizeRequest {
        streaming_request: Some(StreamingRequest::StreamingConfig(
            tts::StreamingSynthesizeConfig {
                voice: Some(tts::VoiceSelectionParams {
                    model_name: "kyutai-tts-1.6b-en-fr".into(),
                    name: "expresso-happy".into(),
                    language_code: "en-US".into(),
                    ..Default::default()
                }),
                streaming_audio_config: Some(tts::StreamingAudioConfig {
                    audio_encoding: 7,
                    sample_rate_hertz: RATE as i32,
                    speaking_rate: 1.0,
                }),
                ..Default::default()
            },
        )),
    }];
    let mut remainder = text;
    while !remainder.is_empty() {
        let mut end = remainder.len().min(256);
        while !remainder.is_char_boundary(end) {
            end -= 1;
        }
        requests.push(tts::StreamingSynthesizeRequest {
            streaming_request: Some(StreamingRequest::Input(tts::StreamingSynthesisInput {
                input_source: Some(tts::streaming_synthesis_input::InputSource::Text(
                    remainder[..end].into(),
                )),
                ..Default::default()
            })),
        });
        remainder = &remainder[end..];
    }
    Ok(requests)
}

pub async fn synthesize(channel: Channel, text: String, mut sink: Sink) -> Result<()> {
    let requests = tts_requests(&text)?;
    tokio::time::timeout(DEADLINE, async {
        let mut client = tts::text_to_speech_client::TextToSpeechClient::new(channel)
            .max_decoding_message_size(131_072);
        let mut request = tonic::Request::new(tokio_stream::iter(requests));
        request.set_timeout(DEADLINE);
        let responses = client.streaming_synthesize(request).await?.into_inner();
        consume_audio(responses, &mut sink).await?;
        sink.drain().await
    })
    .await
    .context("TTS session deadline exceeded; backend may need restart")?
}

trait PcmSink {
    fn write(
        &mut self,
        pcm: &[u8],
        finish: bool,
    ) -> impl std::future::Future<Output = Result<()>> + Send;
}

impl PcmSink for Sink {
    async fn write(&mut self, pcm: &[u8], finish: bool) -> Result<()> {
        Sink::write(self, pcm, finish).await
    }
}

async fn consume_audio<S, P>(mut responses: S, sink: &mut P) -> Result<()>
where
    S: Stream<Item = Result<tts::StreamingSynthesizeResponse, tonic::Status>> + Unpin,
    P: PcmSink,
{
    let mut total = 0;
    while let Some(response) = responses.try_next().await? {
        total += response.audio_content.len();
        ensure!(
            total <= RATE * 120 * 2,
            "TTS exceeds 120-second audio limit"
        );
        sink.write(&response.audio_content, false).await?;
    }
    ensure!(total > 0, "TTS returned no audio");
    sink.write(&[], true).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(text: &str, is_final: bool) -> stt::StreamingRecognizeResponse {
        stt::StreamingRecognizeResponse {
            results: vec![stt::StreamingRecognitionResult {
                alternatives: vec![stt::SpeechRecognitionAlternative {
                    transcript: text.into(),
                    ..Default::default()
                }],
                is_final,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn cumulative_updates_replace_and_errors_propagate() {
        let (tx, rx) = watch::channel(Transcript::default());
        let responses = tokio_stream::iter([
            Ok(response("hello", false)),
            Ok(response("hello world", true)),
        ]);
        consume_transcripts(responses, tx, false).await.unwrap();
        assert_eq!(
            *rx.borrow(),
            Transcript {
                text: "hello world".into(),
                is_final: true,
                turns: String::new(),
            }
        );
        let (tx, _) = watch::channel(Transcript::default());
        let responses = tokio_stream::iter([Err(tonic::Status::unavailable("mock failure"))]);
        assert!(consume_transcripts(responses, tx, false).await.is_err());
    }

    #[tokio::test]
    async fn silent_diarized_final_succeeds_but_missing_final_or_alternative_fails() {
        for silence in ["", " \t\n"] {
            let (tx, rx) = watch::channel(Transcript::default());
            consume_transcripts(tokio_stream::iter([Ok(response(silence, true))]), tx, true)
                .await
                .unwrap();
            assert!(rx.borrow().is_final);
            assert_eq!(rx.borrow().text, silence);
            assert!(rx.borrow().turns.is_empty());
        }
        assert!(
            Transcript::default()
                .update(response("speech without words", true), true)
                .is_err()
        );
        let mut missing_alternative = response("", true);
        missing_alternative.results[0].alternatives.clear();
        assert!(
            Transcript::default()
                .update(missing_alternative, true)
                .is_err()
        );
        let (tx, _) = watch::channel(Transcript::default());
        assert!(
            consume_transcripts(tokio_stream::iter([Ok(response("", false))]), tx, true)
                .await
                .is_err()
        );
    }

    #[test]
    fn diarized_speaker_labels_are_byte_bounded_and_control_free() {
        for (speaker_label, valid, expected) in [
            (String::new(), true, "unknown: hello".to_owned()),
            ("   ".to_owned(), true, "unknown: hello".to_owned()),
            ("x".repeat(256), true, format!("{}: hello", "x".repeat(256))),
            ("é".repeat(128), true, format!("{}: hello", "é".repeat(128))),
            ("x".repeat(257), false, String::new()),
            ("é".repeat(129), false, String::new()),
            ("speaker\nother".to_owned(), false, String::new()),
            ("\t".to_owned(), false, String::new()),
            ("\u{1b}[31m".to_owned(), false, String::new()),
            ("\u{7f}".to_owned(), false, String::new()),
        ] {
            let mut final_response = response("hello", true);
            final_response.results[0].alternatives[0].words = vec![stt::WordInfo {
                word: "hello".into(),
                speaker_label,
                ..Default::default()
            }];
            let mut transcript = Transcript::default();
            let result = transcript.update(final_response, true);
            assert_eq!(result.is_ok(), valid);
            if valid {
                assert_eq!(transcript.turns, expected);
            }
        }
    }

    #[tokio::test]
    async fn provisional_stream_stays_active_until_final_and_halfclose() {
        let (responses, input) = mpsc::channel(2);
        let (updates, mut observed) = watch::channel(Transcript::default());
        let task = tokio::spawn(consume_transcripts(
            ReceiverStream::new(input),
            updates,
            true,
        ));
        responses.send(Ok(response("hello", false))).await.unwrap();
        observed.changed().await.unwrap();
        assert!(!task.is_finished());
        assert!(!observed.borrow().is_final);
        let mut final_response = response("hello", true);
        final_response.results[0].alternatives[0].words = vec![stt::WordInfo {
            word: "hello".into(),
            speaker_label: "speaker_0".into(),
            ..Default::default()
        }];
        responses.send(Ok(final_response)).await.unwrap();
        drop(responses);
        task.await.unwrap().unwrap();
        assert_eq!(observed.borrow().turns, "speaker_0: hello");
    }

    #[tokio::test]
    async fn diarized_final_turns_unknown_and_invalid_responses() {
        let mut final_response = response("hello there friend again", true);
        final_response.results[0].alternatives[0].words = [
            ("hello", "speaker_0"),
            ("there", "speaker_0"),
            ("friend", ""),
            ("again", "speaker_0"),
        ]
        .into_iter()
        .map(|(word, speaker_label)| stt::WordInfo {
            word: word.into(),
            speaker_label: speaker_label.into(),
            ..Default::default()
        })
        .collect();
        let (tx, rx) = watch::channel(Transcript::default());
        consume_transcripts(
            tokio_stream::iter([Ok(response("hello", false)), Ok(final_response.clone())]),
            tx,
            true,
        )
        .await
        .unwrap();
        assert_eq!(
            rx.borrow().turns,
            "speaker_0: hello there\nunknown: friend\nspeaker_0: again"
        );
        assert!(rx.borrow().is_final);
        let mut provisional = Transcript::default();
        provisional.update(response("hello", false), true).unwrap();
        assert!(provisional.turns.is_empty());
        assert!(!provisional.is_final);
        assert!(
            Transcript::default()
                .update(response("missing words", true), true)
                .is_err()
        );
        final_response.results[0].alternatives[0].transcript = "mismatch".into();
        assert!(Transcript::default().update(final_response, true).is_err());
        for responses in [vec![], vec![Ok(response("provisional only", false))]] {
            let (tx, _) = watch::channel(Transcript::default());
            assert!(
                consume_transcripts(tokio_stream::iter(responses), tx, true)
                    .await
                    .is_err()
            );
        }
        for status in [
            tonic::Status::failed_precondition("disabled"),
            tonic::Status::resource_exhausted("quota"),
            tonic::Status::deadline_exceeded("timeout"),
            tonic::Status::internal("worker failed"),
        ] {
            let (tx, _) = watch::channel(Transcript::default());
            let expected = status.message().to_string();
            let error = consume_transcripts(tokio_stream::iter([Err(status)]), tx, true)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(&expected));
        }
    }

    #[test]
    fn diarization_is_opt_in_without_word_offsets_and_has_long_deadline() {
        for enabled in [false, true] {
            let Some(stt::streaming_recognize_request::StreamingRequest::StreamingConfig(config)) =
                stt_config(enabled).streaming_request
            else {
                panic!()
            };
            let config = config.config.unwrap();
            assert_eq!(
                config
                    .features
                    .as_ref()
                    .is_some_and(|f| f.diarization_config.is_some()),
                enabled
            );
            assert!(!config.features.unwrap_or_default().enable_word_time_offsets);
        }
        assert_eq!(deadline(true), Duration::from_secs(28_800));
        assert_eq!(deadline(false), Duration::from_secs(300));
        assert!(
            Transcript::default()
                .update(response(&"x".repeat(65_537), false), false)
                .is_err()
        );
        assert!(
            Transcript::default()
                .update(response(&"x".repeat(65_537), false), true)
                .is_ok()
        );
        assert!(
            Transcript::default()
                .update(response(&"x".repeat(1_048_577), false), true)
                .is_err()
        );
    }

    #[tokio::test]
    async fn config_first_bounded_input_halfclose() {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(vec![0; 3840]).unwrap();
        assert!(tx.try_send(vec![0; 3840]).is_err());
        let mut requests = stt_requests(rx, false);
        assert!(matches!(
            requests.next().await.unwrap().streaming_request,
            Some(stt::streaming_recognize_request::StreamingRequest::StreamingConfig(_))
        ));
        assert!(matches!(
            requests.next().await.unwrap().streaming_request,
            Some(stt::streaming_recognize_request::StreamingRequest::Audio(_))
        ));
        drop(tx);
        assert!(requests.next().await.is_none());
    }

    #[test]
    fn tts_config_chunks_preserve_utf8_and_limits() {
        let text = "Hello, café. ".repeat(100);
        let requests = tts_requests(&text).unwrap();
        let Some(tts::streaming_synthesize_request::StreamingRequest::StreamingConfig(config)) =
            &requests[0].streaming_request
        else {
            panic!("configuration must be first")
        };
        assert_eq!(
            config
                .streaming_audio_config
                .as_ref()
                .unwrap()
                .audio_encoding,
            7
        );
        let reconstructed: String = requests
            .into_iter()
            .skip(1)
            .map(|request| {
                let Some(tts::streaming_synthesize_request::StreamingRequest::Input(input)) =
                    request.streaming_request
                else {
                    panic!()
                };
                let Some(tts::streaming_synthesis_input::InputSource::Text(text)) =
                    input.input_source
                else {
                    panic!()
                };
                assert!(text.len() <= 256);
                text
            })
            .collect();
        assert_eq!(text, reconstructed);
        assert!(tts_requests(&"x".repeat(5001)).is_err());
        assert!(tts_requests("").is_err());
    }

    #[tokio::test]
    async fn audio_stream_writes_before_end_and_propagates_errors() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        struct MockSink(Arc<AtomicUsize>);
        impl PcmSink for MockSink {
            async fn write(&mut self, pcm: &[u8], finish: bool) -> Result<()> {
                if finish {
                    self.0.fetch_add(100, Ordering::Relaxed);
                } else {
                    self.0.fetch_add(pcm.len(), Ordering::Relaxed);
                }
                Ok(())
            }
        }
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        let stream = tokio_stream::iter([0, 1]).map(move |index| {
            if index == 1 {
                assert_eq!(observed.load(Ordering::Relaxed), 2);
            }
            Ok(tts::StreamingSynthesizeResponse {
                audio_content: vec![0, 0],
            })
        });
        consume_audio(stream, &mut MockSink(count.clone()))
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::Relaxed), 104);
        let stream = tokio_stream::iter([
            Ok(tts::StreamingSynthesizeResponse {
                audio_content: vec![0, 0],
            }),
            Err(tonic::Status::unavailable("mock failure")),
        ]);
        assert!(
            consume_audio(stream, &mut MockSink(count.clone()))
                .await
                .is_err()
        );
        assert_eq!(count.load(Ordering::Relaxed), 106);
    }
}
