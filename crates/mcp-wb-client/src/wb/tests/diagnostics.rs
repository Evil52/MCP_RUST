use super::*;

#[tokio::test]
async fn timeout_network_and_truncated_body_errors_are_distinct() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let task = thread::spawn(move || {
        let (_stream, _) = listener.accept().unwrap();
        thread::sleep(Duration::from_millis(100));
    });
    let timeout = WbClient::new_for_test(
        Duration::from_millis(10),
        credentials(),
        &format!("http://{address}"),
        &format!("http://{address}"),
    );
    assert_eq!(
        timeout.ping("account").await.unwrap_err().kind(),
        WbErrorKind::Timeout
    );
    task.join().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let task = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 4_096];
        let _ = stream.read(&mut buffer);
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 20\r\nx-request-id: body-timeout\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        thread::sleep(Duration::from_millis(50));
    });
    let body_timeout = WbClient::new_for_test_with_policy(
        Duration::from_millis(10),
        credentials(),
        &format!("http://{address}"),
        ClientPolicy::immediate_single_attempt(Duration::from_millis(100)),
    );
    let error = body_timeout.ping("account").await.unwrap_err();
    assert_eq!(error.kind(), WbErrorKind::Timeout);
    assert_eq!(error.request_id(), Some("body-timeout"));
    task.join().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let network = WbClient::new_for_test(
        Duration::from_millis(100),
        credentials(),
        &format!("http://{address}"),
        &format!("http://{address}"),
    );
    assert_eq!(
        network.ping("account").await.unwrap_err().kind(),
        WbErrorKind::Network
    );

    let truncated = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 20\r\nx-request-id: truncated-final\r\nConnection: close\r\n\r\n{}".to_vec();
    let (base_url, requests, task) = raw_http(vec![truncated]);
    let error = client(&base_url).ping("account").await.unwrap_err();
    assert_eq!(error.kind(), WbErrorKind::Network);
    assert_eq!(error.request_id(), Some("truncated-final"));
    requests.recv().unwrap();
    task.join().unwrap();
}

#[tokio::test]
async fn requests_for_one_account_overlap_instead_of_queuing_behind_each_other() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    // Accepts every connection before answering any of them, so it can only
    // reach the full count if the client really keeps requests in flight
    // together. A limiter that serialises round-trips stalls at one.
    let task = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        let mut streams = Vec::new();
        while streams.len() < MAX_IN_FLIGHT_REQUESTS_PER_TOKEN
            && std::time::Instant::now() < deadline
        {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    streams.push(stream);
                }
                Err(_) => thread::sleep(Duration::from_millis(5)),
            }
        }
        let accepted = streams.len();
        for mut stream in streams {
            let mut buffer = [0_u8; 4_096];
            let _ = stream.read(&mut buffer);
            let _ = stream.write_all(&raw_response(200, "", br#"{"Status":"OK"}"#));
        }
        accepted
    });

    let client = WbClient::new_for_test(
        Duration::from_secs(5),
        credentials(),
        &format!("http://{address}"),
        &format!("http://{address}"),
    );
    let mut pending = Vec::new();
    for _ in 0..MAX_IN_FLIGHT_REQUESTS_PER_TOKEN {
        let client = client.clone();
        pending.push(tokio::spawn(async move { client.ping("account").await }));
    }
    for request in pending {
        assert_eq!(request.await.unwrap().unwrap()["Status"], "OK");
    }
    assert_eq!(task.join().unwrap(), MAX_IN_FLIGHT_REQUESTS_PER_TOKEN);
}

#[tokio::test]
async fn account_concurrency_is_bounded_and_fails_fast() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let task = thread::spawn(move || {
        let (_stream, _) = listener.accept().unwrap();
        thread::sleep(Duration::from_secs(1));
    });
    let client = WbClient::new_for_test(
        Duration::from_secs(2),
        credentials(),
        &format!("http://{address}"),
        &format!("http://{address}"),
    );
    let mut pending = Vec::new();
    for _ in 0..MAX_IN_FLIGHT_REQUESTS_PER_TOKEN {
        let client = client.clone();
        pending.push(tokio::spawn(async move { client.ping("account").await }));
    }
    let limiter = client.limiters.get("account").unwrap();
    for _ in 0..100 {
        if limiter.in_flight.available_permits() == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(limiter.in_flight.available_permits(), 0);
    assert_eq!(
        client.ping("account").await.unwrap_err().kind(),
        WbErrorKind::Overloaded
    );
    for request in pending {
        request.abort();
    }
    task.join().unwrap();
}

#[test]
fn request_id_is_strictly_bounded_and_uses_safe_headers_only() {
    let mut headers = HeaderMap::new();
    headers.insert("x-trace-id", HeaderValue::from_static("trace-id"));
    assert_eq!(extract_request_id(&headers).as_deref(), Some("trace-id"));
    headers.insert("x-request-id", HeaderValue::from_static("request-id"));
    assert_eq!(extract_request_id(&headers).as_deref(), Some("request-id"));
    headers.insert("x-request-id", HeaderValue::from_static(""));
    assert_eq!(extract_request_id(&headers).as_deref(), Some("trace-id"));
    headers.insert(
        "x-request-id",
        HeaderValue::from_str(&"x".repeat(MAX_REQUEST_ID_BYTES + 1)).unwrap(),
    );
    assert_eq!(extract_request_id(&headers).as_deref(), Some("trace-id"));
    headers.insert("x-request-id", HeaderValue::from_bytes(&[0xff]).unwrap());
    assert_eq!(extract_request_id(&headers).as_deref(), Some("trace-id"));
    headers.remove("x-trace-id");

    // The id is echoed into tool error text, so anything an upstream could
    // use to smuggle instructions past it is dropped rather than trimmed.
    for hostile in [
        "id with spaces",
        "id\"quoted\"",
        "id;drop",
        "id\tinjected",
        "идентификатор",
        "id\\escaped",
        "id{brace}",
        "   ",
    ] {
        let value = HeaderValue::from_bytes(hostile.as_bytes()).unwrap();
        headers.insert("x-request-id", value);
        assert_eq!(extract_request_id(&headers), None, "{hostile}");
    }
    // Surrounding whitespace is stripped from an otherwise safe token.
    headers.insert("x-request-id", HeaderValue::from_static("  safe-id  "));
    assert_eq!(extract_request_id(&headers).as_deref(), Some("safe-id"));
    headers.insert(
        "x-request-id",
        HeaderValue::from_static("a1:b2/c3.d4_e5-f6"),
    );
    assert_eq!(
        extract_request_id(&headers).as_deref(),
        Some("a1:b2/c3.d4_e5-f6")
    );
}

#[test]
fn credentials_and_errors_never_debug_secrets_or_diagnostics() {
    let credentials = WbCredentials {
        token: "secret-token".to_owned(),
    };
    assert_eq!(
        format!("{credentials:?}"),
        "WbCredentials { token: \"<redacted>\" }"
    );
    let error = WbError::Api {
        status: StatusCode::BAD_REQUEST,
        request_id: Some("safe-id".to_owned()),
        diagnostic: "secret-upstream-body".to_owned(),
    };
    let debug = format!("{error:?}");
    assert!(debug.contains("safe-id"));
    assert!(!debug.contains("secret-upstream-body"));
    assert_eq!(error.kind(), WbErrorKind::Http);
    assert_eq!(error.request_id(), Some("safe-id"));
}

#[test]
fn bearer_authorization_is_always_marked_sensitive() {
    let authorization = bearer_authorization("secret-token").unwrap();
    assert_eq!(authorization.as_bytes(), b"Bearer secret-token");
    assert!(authorization.is_sensitive());

    let error = bearer_authorization("invalid\nheader").unwrap_err();
    assert_eq!(error.kind(), WbErrorKind::Unauthorized);
    assert!(!format!("{error:?}").contains("invalid"));
}
