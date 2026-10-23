use super::*;

#[tokio::test(flavor = "current_thread")]
async fn blocked_downstream_keeps_server_open_after_session_and_cleanup() {
    let (_provider, exporter, logs, _guard) = collector();
    let (_client, app, server) = setup().await;
    let (mut raw, resume, connection) = raw(&app, 0).await;
    let mut request = raw_request(&app, "150m");
    request
        .headers_mut()
        .insert("traceparent", PARENT.parse().unwrap());
    let (response, mut upload) = raw.send_request(request, false).unwrap();
    upload
        .send_data(grpc(unary(&"word ".repeat(200))), true)
        .unwrap();
    let response = response.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if exporter
                .get_finished_spans()
                .unwrap()
                .iter()
                .any(|s| s.name == "inference.cleanup")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .all(|s| s.name != "tts.rpc")
    );
    assert!(!app.worker.lock().await.is_exited().unwrap());
    resume.send(()).unwrap();
    let mut body = response.into_body();
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
    }
    assert_eq!(body.trailers().await.unwrap().unwrap()["grpc-status"], "4");
    let finished = spans(&exporter, 1).await;
    graph(&finished, 1);
    let root = finished.iter().find(|s| s.name == "tts.rpc").unwrap();
    assert_eq!(attr(root, "outcome"), "deadline");
    assert_eq!(attr(root, "failure_stage"), "downstream");
    assert_eq!(
        attr(
            finished
                .iter()
                .find(|s| s.name == "inference.cleanup")
                .unwrap(),
            "cleanup.action"
        ),
        "reuse_noop"
    );
    connection.abort();
    let _ = connection.await;
    close(app, server).await;
    assert!(
        !String::from_utf8(logs.lock().unwrap().clone())
            .unwrap()
            .contains(SENTINEL)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn header_timeout_and_busy_admission_export_without_worker_session() {
    let (_provider, exporter, logs, _guard) = collector();
    let (_client, app, server) = setup().await;
    let (mut raw, _resume, connection) = raw(&app, 65535).await;
    let (response, _) = raw.send_request(raw_request(&app, "bad"), true).unwrap();
    assert_eq!(raw_status(response).await, Code::InvalidArgument);
    let held = app.admit(Duration::from_secs(1)).unwrap();
    let (response, _) = raw.send_request(raw_request(&app, "1S"), true).unwrap();
    assert_eq!(raw_status(response).await, Code::ResourceExhausted);
    let finished = spans(&exporter, 2).await;
    assert!(
        finished
            .iter()
            .all(|s| s.name != "inference.session" && s.name != "inference.cleanup")
    );
    for root in finished.iter().filter(|s| s.name == "tts.rpc") {
        assert_eq!(attr(root, "failure_stage"), "admission");
    }
    drop(held);
    connection.abort();
    let _ = connection.await;
    close(app, server).await;
    assert!(
        !String::from_utf8(logs.lock().unwrap().clone())
            .unwrap()
            .contains(SENTINEL)
    );
}
