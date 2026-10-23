use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, time::Instant};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Status, body::Body};
use whispers_transport::{Event, Executor, Observer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_go_observes_terminal_headers_and_deadline_without_cancel_overwrite() {
    let version = match std::process::Command::new("grpcurl")
        .arg("-version")
        .output()
    {
        Ok(output) => output,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("SKIP grpcurl interop: grpcurl is absent");
            return;
        }
        Err(error) => panic!("grpcurl version: {error}"),
    };
    assert!(version.status.success());
    eprintln!(
        "grpcurl: {}{}",
        String::from_utf8_lossy(&version.stdout),
        String::from_utf8_lossy(&version.stderr)
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let executor = Executor::default();
    let server_executor = executor.clone();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let records = observed.clone();
    let (stop, _) = tokio::sync::watch::channel(false);
    let server = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = server_executor.cancel.cancelled() => break,
                socket = listener.accept() => {
                    let (socket, _) = socket.unwrap();
                    let executor = server_executor.clone();
                    let records = records.clone();
                    connections.spawn(whispers_transport::connection(socket, server_executor.clone(), stop.subscribe(), None, Duration::from_secs(1), move |request, sender| {
                        let executor = executor.clone();
                        let records = records.clone();
                        async move {
                            let code: i32 = request.headers()["x-code"].to_str().unwrap().parse().unwrap();
                            let observer = Observer::new(move |event| records.lock().unwrap().push(match event {
                                Event::Terminal(headers) => Status::from_header_map(&headers).unwrap().code() as i32,
                                Event::Deadline => 4,
                                Event::Cancelled => 1,
                                Event::Shutdown => -1,
                            }));
                            whispers_transport::exchange(sender, whispers_transport::call(&executor, async move {
                                if code == 4 { std::future::pending::<()>().await; }
                                Status::new(Code::from_i32(code), "fixture terminal").into_http::<Body>()
                            }, Instant::now() + Duration::from_millis(50), 1, CancellationToken::new(), (), observer), None).await;
                        }
                    }));
                }
            }
        }
        assert!(whispers_transport::drain(&mut connections, Duration::from_secs(2)).await);
    });
    for (code, label) in [
        (3, "InvalidArgument"),
        (8, "ResourceExhausted"),
        (14, "Unavailable"),
        (4, "DeadlineExceeded"),
    ] {
        let output = tokio::task::spawn_blocking(move || {
            std::process::Command::new("grpcurl")
                .args([
                    "-plaintext",
                    "-max-time",
                    "2",
                    "-import-path",
                    concat!(env!("CARGO_MANIFEST_DIR"), "/tests"),
                    "-proto",
                    "status.proto",
                    "-H",
                    &format!("x-code:{code}"),
                    "-d",
                    "{}",
                    &address.to_string(),
                    "fixture.Status/Check",
                ])
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(64 + code), "{stderr}");
        assert!(stderr.contains(&format!("Code: {label}")), "{stderr}");
        assert!(!stderr.contains("Code: Internal"), "{stderr}");
    }
    executor.cancel.cancel();
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    executor.finish().await;
    assert_eq!(*observed.lock().unwrap(), [3, 8, 14, 4]);
}
