use whispers_server::{config::Config, observability, runtime};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "health") {
        if args.len() != 3 || args[1] != "--endpoint" {
            return Err("usage: whispers-server health --endpoint URL".into());
        }
        return runtime::health(args[2].clone()).await;
    }
    let path = match args.as_slice() {
        [] => "config/local.yaml",
        [flag, path] if flag == "--config" => path,
        _ => return Err("usage: whispers-server [--config PATH]".into()),
    };
    let config = Config::from_yaml(&std::fs::read_to_string(path)?)?;
    let guard = observability::init()?;
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    let result = runtime::serve(listener, config, async {
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("install SIGTERM handler");
            tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    })
    .await;
    tokio::task::spawn_blocking(move || guard.shutdown()).await?;
    result
}
