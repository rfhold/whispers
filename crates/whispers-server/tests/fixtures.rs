mod support;

use std::sync::atomic::Ordering;
use whispers_proto::{stt, tts};

async fn wait_for_cancel(stats: &support::Stats) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while stats.cancelled.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(stats.active.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn stt_wire_smoke() {
    let fixture = support::RunningFixture::start(support::Kind::Stt)
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        support::smoke_stt(&fixture.endpoint),
    )
    .await
    .unwrap()
    .unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn tts_wire_smoke() {
    let fixture = support::RunningFixture::start(support::Kind::Tts)
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        support::smoke_tts(&fixture.endpoint),
    )
    .await
    .unwrap()
    .unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn stt_status_details_metadata_and_stream_cancellation() {
    use stt::streaming_recognize_request::StreamingRequest;
    let fixture = support::RunningFixture::start(support::Kind::Stt)
        .await
        .unwrap();
    let mut client = stt::speech_client::SpeechClient::connect(fixture.endpoint.clone())
        .await
        .unwrap();
    let mut request = tonic::Request::new(stt::RecognizeRequest {
        audio_source: Some(stt::recognize_request::AudioSource::Content(
            support::FAIL.to_vec(),
        )),
        ..Default::default()
    });
    request.metadata_mut().insert(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    request.set_timeout(std::time::Duration::from_secs(3));
    let status = client.recognize(request).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(status.details(), support::ERROR_DETAILS);
    assert_eq!(
        status.metadata().get("x-backend-id").unwrap(),
        support::BACKEND_ID
    );
    let observation = fixture.stats.observations.lock().unwrap()[0].clone();
    assert!(observation.traceparent.is_some());
    assert!(observation.grpc_timeout.is_some());
    assert!(observation.baggage.is_none());
    assert!(observation.authorization.is_none());
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    tx.send(stt::StreamingRecognizeRequest {
        streaming_request: Some(StreamingRequest::StreamingConfig(Default::default())),
        ..Default::default()
    })
    .await
    .unwrap();
    tx.send(stt::StreamingRecognizeRequest {
        streaming_request: Some(StreamingRequest::Audio(support::WAIT.to_vec())),
        ..Default::default()
    })
    .await
    .unwrap();
    let output = client
        .streaming_recognize(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap();
    drop(output);
    drop(tx);
    wait_for_cancel(&fixture.stats).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn tts_repeated_config_rejected_and_wait_is_cancelled() {
    use tts::streaming_synthesize_request::StreamingRequest;
    let fixture = support::RunningFixture::start(support::Kind::Tts)
        .await
        .unwrap();
    let mut client =
        tts::text_to_speech_client::TextToSpeechClient::connect(fixture.endpoint.clone())
            .await
            .unwrap();
    let config = tts::StreamingSynthesizeRequest {
        streaming_request: Some(StreamingRequest::StreamingConfig(Default::default())),
    };
    let mut output = client
        .streaming_synthesize(tokio_stream::iter([config.clone(), config.clone()]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        output.message().await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    tx.send(config).await.unwrap();
    tx.send(tts::StreamingSynthesizeRequest {
        streaming_request: Some(StreamingRequest::Input(tts::StreamingSynthesisInput {
            input_source: Some(tts::streaming_synthesis_input::InputSource::Text(
                String::from_utf8(support::WAIT.to_vec()).unwrap(),
            )),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let output = client
        .streaming_synthesize(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap();
    drop(output);
    drop(tx);
    wait_for_cancel(&fixture.stats).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn health_includes_overall_and_only_selected_service() {
    use tonic_health::pb::{
        HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
    };
    let fixture = support::RunningFixture::start(support::Kind::Stt)
        .await
        .unwrap();
    let channel = tonic::transport::Endpoint::from_shared(fixture.endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = HealthClient::new(channel);
    for service in ["", "google.cloud.speech.v2.Speech"] {
        assert_eq!(
            client
                .check(HealthCheckRequest {
                    service: service.into()
                })
                .await
                .unwrap()
                .into_inner()
                .status,
            ServingStatus::Serving as i32
        );
    }
    assert_eq!(
        client
            .check(HealthCheckRequest {
                service: "google.cloud.texttospeech.v1.TextToSpeech".into()
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    fixture.shutdown().await;
}
