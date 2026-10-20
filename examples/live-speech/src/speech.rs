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
}

impl Transcript {
    fn update(&mut self, response: stt::StreamingRecognizeResponse) -> Result<()> {
        for result in response.results {
            if let Some(alternative) = result.alternatives.into_iter().next() {
                ensure!(
                    alternative.transcript.len() <= 65_536,
                    "transcript exceeds 64 KiB limit"
                );
                self.text = alternative.transcript;
                self.is_final = result.is_final;
            }
        }
        Ok(())
    }
}

pub fn stt_config() -> stt::StreamingRecognizeRequest {
    use stt::streaming_recognize_request::StreamingRequest;
    stt::StreamingRecognizeRequest {
        streaming_request: Some(StreamingRequest::StreamingConfig(
            stt::StreamingRecognitionConfig {
                config: Some(stt::RecognitionConfig {
                    model: "kyutai-stt-2.6b-en".into(),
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
) -> impl Stream<Item = stt::StreamingRecognizeRequest> {
    tokio_stream::iter([stt_config()]).chain(ReceiverStream::new(input).map(|audio| {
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
) -> Result<()> {
    tokio::time::timeout(DEADLINE, async {
        let mut client =
            stt::speech_client::SpeechClient::new(channel).max_decoding_message_size(131_072);
        let mut request = tonic::Request::new(stt_requests(input));
        request.set_timeout(DEADLINE);
        let responses = client.streaming_recognize(request).await?.into_inner();
        consume_transcripts(responses, updates).await
    })
    .await
    .context("STT session deadline exceeded")?
}

async fn consume_transcripts<S>(mut responses: S, updates: watch::Sender<Transcript>) -> Result<()>
where
    S: Stream<Item = Result<stt::StreamingRecognizeResponse, tonic::Status>> + Unpin,
{
    let mut transcript = Transcript::default();
    while let Some(response) = responses.try_next().await? {
        transcript.update(response)?;
        updates.send_replace(transcript.clone());
    }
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
        consume_transcripts(responses, tx).await.unwrap();
        assert_eq!(
            *rx.borrow(),
            Transcript {
                text: "hello world".into(),
                is_final: true
            }
        );
        let (tx, _) = watch::channel(Transcript::default());
        let responses = tokio_stream::iter([Err(tonic::Status::unavailable("mock failure"))]);
        assert!(consume_transcripts(responses, tx).await.is_err());
    }

    #[tokio::test]
    async fn config_first_bounded_input_halfclose() {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(vec![0; 3840]).unwrap();
        assert!(tx.try_send(vec![0; 3840]).is_err());
        let mut requests = stt_requests(rx);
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
