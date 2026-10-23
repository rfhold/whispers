mod support;
use support::{Kind, RunningFixture};
use tonic::Request;
use whispers_proto::stt;
use whispers_server::{config::Config, runtime};
fn unary(model: &str, bytes: &[u8]) -> stt::RecognizeRequest {
    stt::RecognizeRequest {
        config: Some(stt::RecognitionConfig {
            model: model.into(),
            ..Default::default()
        }),
        audio_source: Some(stt::recognize_request::AudioSource::Content(bytes.into())),
        ..Default::default()
    }
}

#[tokio::test]
async fn trace_continuity_and_metadata_allowlist() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let subscriber = tracing_subscriber::registry().with(
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("test"))
            .with_filter(tracing_subscriber::filter::filter_fn(|m| {
                m.target().starts_with("whispers_server")
            })),
    );
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let fixture = RunningFixture::start(Kind::Stt).await.unwrap();
    let mut config = Config::from_yaml(include_str!("../../../config/local.yaml")).unwrap();
    config
        .routes
        .stt
        .insert(support::STT_MODEL.into(), fixture.endpoint.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(runtime::serve(listener, config, std::future::pending()));
    let mut client = stt::speech_client::SpeechClient::connect(endpoint)
        .await
        .unwrap();
    let mut request = Request::new(unary(support::STT_MODEL, b"x"));
    let incoming = "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01";
    request
        .metadata_mut()
        .insert("traceparent", incoming.parse().unwrap());
    request
        .metadata_mut()
        .insert("authorization", "secret".parse().unwrap());
    request
        .metadata_mut()
        .insert("baggage", "secret=value".parse().unwrap());
    client.recognize(request).await.unwrap();
    let observations = fixture.stats.observations.lock().unwrap();
    let trace = observations[0].traceparent.as_ref().unwrap();
    assert_eq!(&trace[3..35], &incoming[3..35]);
    assert_ne!(&trace[36..52], &incoming[36..52]);
    assert!(observations[0].authorization.is_none());
    assert!(observations[0].baggage.is_none());
    assert!(observations[0].grpc_timeout.is_some());
    task.abort();
}
