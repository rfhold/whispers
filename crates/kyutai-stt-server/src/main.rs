use std::{path::PathBuf, sync::Arc, time::Duration};

use clap::{Parser, Subcommand};
use kyutai_stt_server::{
    adapters::{grpc::Grpc, native, process::ProcessInference},
    application::Application,
    config::{Config, Device},
    model,
    ports::Inference,
};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
};
use whispers_proto::stt::speech_server::SpeechServer;

#[derive(Parser)]
struct Cli {
    #[arg(long, default_value = "config/local.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    Health {
        #[arg(long, default_value = "http://127.0.0.1:50051")]
        endpoint: String,
    },
    PrepareModel {
        #[arg(long)]
        model_dir: PathBuf,
    },
    #[command(hide = true)]
    Worker {
        #[arg(long)]
        model_dir: PathBuf,
        #[arg(long, default_value = "cpu")]
        device: Device,
    },
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    if let Some(Command::Worker { model_dir, device }) = &cli.command {
        return native::run(model_dir, *device);
    }
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(cli))
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Some(Command::Health { endpoint }) => {
            tokio::time::timeout(Duration::from_secs(3), async {
                let channel = tonic::transport::Endpoint::from_shared(endpoint)?
                    .connect()
                    .await?;
                let mut client = HealthClient::new(channel);
                let response = client
                    .check(HealthCheckRequest {
                        service: "google.cloud.speech.v2.Speech".into(),
                    })
                    .await?
                    .into_inner();
                anyhow::ensure!(
                    response.status == ServingStatus::Serving as i32,
                    "model not ready"
                );
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            Ok(())
        }
        Some(Command::PrepareModel { model_dir }) => model::prepare(&model_dir).await,
        Some(Command::Worker { .. }) => unreachable!(),
        None => {
            let config = Config::read(&cli.config)?;
            let listener = tokio::net::TcpListener::bind(config.listen).await?;
            let shutdown = tokio_util::sync::CancellationToken::new();
            let signal = shutdown.clone();
            let (health, health_service) = tonic_health::server::health_reporter();
            let shutdown_health = health.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = shutdown_signal() => {},
                    _ = signal.cancelled() => {},
                }
                shutdown_health
                    .set_not_serving::<SpeechServer<Grpc>>()
                    .await;
                shutdown_health
                    .set_service_status("", tonic_health::ServingStatus::NotServing)
                    .await;
                signal.cancel();
            });
            let inference = Arc::new(
                ProcessInference::load(
                    &config.model_dir,
                    config.device,
                    Duration::from_secs(config.startup_timeout_seconds),
                    health.clone(),
                    shutdown.clone(),
                )
                .await?,
            );
            if shutdown.is_cancelled() {
                inference.release(true).await;
                return Ok(());
            }
            let mut app = Application::new(config.clone(), inference.clone());
            app.shutdown = shutdown.clone();
            let supervisor = inference.clone();
            let monitor = tokio::spawn(async move {
                supervisor.monitor().await;
            });
            health.set_serving::<SpeechServer<Grpc>>().await;
            health
                .set_service_status("", tonic_health::ServingStatus::Serving)
                .await;
            let shutdown_deadline = shutdown.clone();
            let tasks = app.tasks.clone();
            let service = SpeechServer::new(Grpc { app: app.clone() })
                .max_decoding_message_size(config.max_audio_bytes() + 65_536)
                .max_encoding_message_size(4_194_304);
            tracing::info!(address = %config.listen, device = %config.device, "model ready; native gRPC listener starts");
            let services = tonic::service::Routes::new(health_service).add_service(service);
            let result = kyutai_stt_server::runtime::serve(listener, app, services).await;
            shutdown_deadline.cancel();
            health.set_not_serving::<SpeechServer<Grpc>>().await;
            health
                .set_service_status("", tonic_health::ServingStatus::NotServing)
                .await;
            let _ = monitor.await;
            tasks.close();
            tasks.wait().await;
            inference.release(true).await;
            result?;
            Ok(())
        }
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
