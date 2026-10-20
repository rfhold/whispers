#[path = "../../tests/support/mod.rs"]
mod support;

#[tokio::main]
async fn main() -> support::TestResult {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [command, flag, endpoint] if command == "smoke" && flag == "--endpoint" => {
            support::smoke(endpoint).await?;
            println!("four-RPC fixture smoke passed");
        }
        [command, kind_flag, kind, bind_flag, bind]
            if command == "serve" && kind_flag == "--kind" && bind_flag == "--bind" =>
        {
            let kind = match kind.as_str() {
                "stt" => support::Kind::Stt,
                "tts" => support::Kind::Tts,
                _ => return Err("--kind must be stt or tts".into()),
            };
            let listener = tokio::net::TcpListener::bind(bind).await?;
            support::serve(listener, kind, support::Stats::default(), async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await?;
        }
        _ => return Err(
            "usage: whispers-fixture serve --kind stt|tts --bind ADDRESS | smoke --endpoint URL"
                .into(),
        ),
    }
    Ok(())
}
