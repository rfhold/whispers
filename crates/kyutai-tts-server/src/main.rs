use std::{sync::atomic::Ordering, time::Duration};

use kyutai_tts_server::{
    application::Application, config::Config, inference::Worker, transport::Service,
};
use whispers_proto::tts::text_to_speech_server::TextToSpeechServer;

async fn signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("signal registration");
        tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() == 3 && args[0] == "health" && args[1] == "--endpoint" {
        tokio::time::timeout(Duration::from_secs(3), async {
            let channel = tonic::transport::Endpoint::from_shared(args[2].clone())?
                .connect()
                .await?;
            let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
            let response = client
                .check(tonic_health::pb::HealthCheckRequest { service: "".into() })
                .await?;
            if response.into_inner().status
                != tonic_health::pb::health_check_response::ServingStatus::Serving as i32
            {
                return Err("not ready".into());
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await??;
        return Ok(());
    }
    if args.len() != 2 || args[0] != "--config" {
        return Err("usage: kyutai-tts-server --config PATH | health --endpoint URL".into());
    }
    let config: Config = toml::from_str(&std::fs::read_to_string(&args[1])?)?;
    config.validate()?;
    let address = config.listen.clone();

    // Register shutdown before loading: startup can take minutes on CPU.
    let worker = tokio::select! {
        result = Worker::spawn(&config) => result?,
        _ = signal() => return Ok(()),
    };
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter.set_serving::<TextToSpeechServer<Service>>().await;
    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    let app = Application::new(config, worker, reporter);
    let service = TextToSpeechServer::new(Service(app.clone()))
        .max_decoding_message_size(8192)
        .max_encoding_message_size(6_000_000);
    tracing::info!(target: "kyutai_tts_server::telemetry", event = "ready", "adapter ready");
    let listener = tokio::net::TcpListener::bind(address).await?;
    let routes = tonic::service::Routes::new(health).add_service(service);
    let result = kyutai_tts_server::runtime::serve(listener, routes, app.clone(), signal()).await;
    app.ready.store(false, Ordering::Release);
    app.shutdown.cancel();
    app.worker.lock().await.stop().await;
    result.map_err(|_| "transport failed")?;
    Ok(())
}

fn main() {
    let health = std::env::args().nth(1).as_deref() == Some("health");
    let guard = if health {
        None
    } else {
        match whispers_observability::init(
            "kyutai-tts",
            env!("CARGO_PKG_VERSION"),
            &["kyutai_tts_server"],
        ) {
            Ok(guard) => Some(guard),
            Err(_) => {
                eprintln!("observability configuration failed");
                std::process::exit(1);
            }
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime initialization");
    let result = runtime.block_on(run());
    drop(runtime);
    if let Err(error) = result {
        let message = if error.downcast_ref::<tonic::Status>().is_some_and(|status| {
            status.message() == kyutai_tts_server::inference::CUDA_UNAVAILABLE
        }) {
            kyutai_tts_server::inference::CUDA_UNAVAILABLE
        } else {
            "startup, configuration, artifacts or transport failure"
        };
        if health {
            eprintln!("{message}");
        } else {
            tracing::error!(target: "kyutai_tts_server::telemetry", event = "fatal", reason = message, "adapter failed");
        }
        if let Some(guard) = guard {
            guard.shutdown();
        }
        std::process::exit(1);
    }
    if let Some(guard) = guard {
        guard.shutdown();
    }
}
