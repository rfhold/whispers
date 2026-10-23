use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tonic::codegen::http::Response;

struct EmptyNonterminal;
impl http_body::Body for EmptyNonterminal {
    type Data = bytes::Bytes;
    type Error = tonic::Status;
    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Ready(None)
    }
}

#[tokio::test]
async fn nonterminal_status_headers_move_to_trailers_and_commit_once_before_drop() {
    use http_body_util::BodyExt;
    use std::sync::{Arc, Mutex};
    use whispers_transport::{Event, Executor, Observer};
    let executor = Executor::default();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let records = observed.clone();
    let status = tonic::Status::with_details(
        tonic::Code::ResourceExhausted,
        "known failure",
        bytes::Bytes::from_static(b"details"),
    );
    let (parts, _) = status.into_http::<tonic::body::Body>().into_parts();
    let response = Response::from_parts(parts, tonic::body::Body::new(EmptyNonterminal));
    let mut response = whispers_transport::call(
        &executor,
        async move { response },
        tokio::time::Instant::now() + Duration::from_secs(1),
        1,
        tokio_util::sync::CancellationToken::new(),
        (),
        Observer::new(move |event| {
            records.lock().unwrap().push(match event {
                Event::Terminal(headers) => {
                    tonic::Status::from_header_map(&headers).unwrap().code() as i32
                }
                Event::Deadline => 4,
                _ => 1,
            })
        }),
    )
    .await;
    assert!(!response.headers().contains_key("grpc-status"));
    let terminal = response
        .body_mut()
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_trailers()
        .unwrap();
    let status = tonic::Status::from_header_map(&terminal).unwrap();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert_eq!(status.details(), b"details");
    drop(response);
    executor.finish().await;
    assert_eq!(*observed.lock().unwrap(), [8]);
}

#[tokio::test]
async fn empty_body_without_status_becomes_real_internal_trailers() {
    use http_body::Body as _;
    use http_body_util::BodyExt;
    use whispers_transport::{Event, Executor, Observer};
    let executor = Executor::default();
    let mut response = whispers_transport::call(
        &executor,
        async { Response::new(tonic::body::Body::empty()) },
        tokio::time::Instant::now() + Duration::from_secs(1),
        1,
        tokio_util::sync::CancellationToken::new(),
        (),
        Observer::new(|event| match event {
            Event::Terminal(headers) => assert_eq!(headers["grpc-status"], "13"),
            _ => panic!("missing terminal ownership"),
        }),
    )
    .await;
    assert!(!response.body().is_end_stream());
    let trailers = response
        .body_mut()
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_trailers()
        .unwrap();
    assert_eq!(trailers["grpc-status"], "13");
    drop(response);
    executor.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_head_and_deadline_race_has_one_matching_owner() {
    use http_body::Body as _;
    use std::sync::{Arc, Mutex};
    use whispers_transport::{Event, Executor, Observer};
    for _ in 0..200 {
        let executor = Executor::default();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let records = observed.clone();
        let response = whispers_transport::call(
            &executor,
            async {
                tokio::task::yield_now().await;
                tonic::Status::with_details(
                    tonic::Code::InvalidArgument,
                    "known invalid argument",
                    bytes::Bytes::from_static(b"original details"),
                )
                .into_http()
            },
            tokio::time::Instant::now() + Duration::from_micros(10),
            1,
            tokio_util::sync::CancellationToken::new(),
            (),
            Observer::new(move |event| {
                records.lock().unwrap().push(match event {
                    Event::Terminal(headers) => {
                        tonic::Status::from_header_map(&headers).unwrap().code() as i32
                    }
                    Event::Deadline => 4,
                    _ => 1,
                })
            }),
        )
        .await;
        assert!(response.body().is_end_stream());
        let status = tonic::Status::from_header_map(response.headers()).unwrap();
        let code = status.code() as i32;
        assert!(code == 3 || code == 4);
        if code == 4 {
            assert!(status.details().is_empty());
        }
        drop(response);
        tokio::time::timeout(Duration::from_secs(1), executor.finish())
            .await
            .unwrap();
        assert_eq!(*observed.lock().unwrap(), [code]);
    }
}

#[tokio::test]
async fn legacy_status_headers_followed_by_empty_data_are_not_terminal_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut connection = h2::server::handshake(socket).await.unwrap();
        let (_, mut sender) = connection.accept().await.unwrap().unwrap();
        // Reproduce the old StreamBody(empty) response: HEADERS lacks END_STREAM.
        let response = Response::builder()
            .header("grpc-status", "8")
            .body(())
            .unwrap();
        let mut stream = sender.send_response(response, false).unwrap();
        stream.send_data(bytes::Bytes::new(), true).unwrap();
        while connection.accept().await.is_some() {}
    });
    let (mut client, connection) =
        h2::client::handshake(TcpStream::connect(address).await.unwrap())
            .await
            .unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = tonic::codegen::http::Request::builder()
        .uri(format!("http://{address}/fixture.Status/Check"))
        .body(())
        .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let response = tokio::time::timeout(Duration::from_secs(1), response)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.headers()["grpc-status"], "8");
    assert!(
        !response.body().is_end_stream(),
        "strict status helper must reject this legacy framing"
    );
    let mut body = response.into_body();
    while body.data().await.is_some() {}
    assert!(body.trailers().await.unwrap().is_none());
    driver.abort();
    server.abort();
}
