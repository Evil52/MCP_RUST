mod analytics;
mod concurrency;
mod contracts;
mod diagnostics;
mod finance;
mod quota;
mod retries;
use std::fmt::Write as _;
use std::{
    future::Future,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::Poll,
    thread,
};

use super::*;
use reqwest::header::HeaderValue;

#[tokio::test]
async fn https_only_seller_post() {
    let client = OzonClient::new_oauth(Duration::from_secs(2), BTreeMap::new()).unwrap();
    crate::assert_https_only(&client.http, reqwest::Method::POST, "/v3/product/list").await;
}

#[tokio::test]
async fn https_only_seller_get() {
    let client = OzonClient::new_oauth(Duration::from_secs(2), BTreeMap::new()).unwrap();
    crate::assert_https_only(
        &client.http,
        reqwest::Method::GET,
        READ_ONLY_GET_ENDPOINT_ALLOWLIST[0],
    )
    .await;
}

struct MockResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    delay: Duration,
    include_content_length: bool,
}

impl MockResponse {
    fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: body.into(),
            delay: Duration::ZERO,
            include_content_length: true,
        }
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    fn without_content_length(mut self) -> Self {
        self.include_content_length = false;
        self
    }
}

fn mock_server(responses: Vec<MockResponse>) -> (String, mpsc::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();

    thread::spawn(move || {
        for response in responses {
            let (mut stream, _) = listener.accept().expect("mock server accepts request");
            let request = read_request(&stream);
            let _ = sender.send(request);
            thread::sleep(response.delay);

            let reason = match response.status {
                200 => "OK",
                302 => "Found",
                401 => "Unauthorized",
                403 => "Forbidden",
                404 => "Not Found",
                409 => "Conflict",
                429 => "Too Many Requests",
                500 => "Internal Server Error",
                502 => "Bad Gateway",
                503 => "Service Unavailable",
                504 => "Gateway Timeout",
                _ => "Test",
            };
            let mut head = format!(
                "HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nConnection: close\r\n",
                response.status
            );
            if response.include_content_length {
                writeln!(head, "Content-Length: {}\r", response.body.len())
                    .expect("writing to String cannot fail");
            }
            for (name, value) in response.headers {
                writeln!(head, "{name}: {value}\r").expect("writing to String cannot fail");
            }
            head.push_str("\r\n");
            if stream.write_all(head.as_bytes()).is_ok() {
                let _ = stream.write_all(&response.body);
            }
        }
    });

    (format!("http://{address}"), receiver)
}

/// Serves `count` sequential requests over HTTP keep-alive and reports how
/// many TCP connections the client actually opened.
///
/// The general-purpose mock always answers with `Connection: close`, so it
/// cannot observe pooling at all.
fn keep_alive_mock_server(count: usize) -> (String, mpsc::Receiver<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();

    // Exactly one connection is ever accepted. If the client does not reuse
    // it, the next request never arrives on this socket and the read below
    // sees EOF, which fails the test from the mock thread.
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("mock server accepts");
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        for _ in 0..count {
            let mut content_length = 0_usize;
            loop {
                let mut line = String::new();
                assert!(
                    reader.read_line(&mut line).unwrap() > 0,
                    "client closed the connection instead of reusing it"
                );
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = value.trim().parse().unwrap_or(0);
                }
                if line == "\r\n" {
                    break;
                }
            }
            let mut body = vec![0_u8; content_length];
            reader.read_exact(&mut body).unwrap();
            let payload = br#"{"result":"ok"}"#;
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                payload.len()
            );
            stream.write_all(head.as_bytes()).unwrap();
            stream.write_all(payload).unwrap();
        }
        sender.send(count).expect("served count is reported");
    });

    (format!("http://{address}"), receiver)
}

#[tokio::test]
async fn sequential_requests_reuse_one_pooled_connection() {
    // Connection pooling is what makes a burst of tool calls cheap: without
    // it every call pays a fresh TCP and TLS handshake against Ozon. This
    // fails if the idle pool is ever disabled or sized to zero.
    const REQUESTS: usize = 5;
    let (base_url, connections) = keep_alive_mock_server(REQUESTS);
    let client = OzonClient::new_for_test(base_url, Duration::from_secs(5), credentials()).unwrap();

    for _ in 0..REQUESTS {
        client
            .post(
                &StoreId::from("ofk"),
                "/v1/rating/summary",
                serde_json::json!({}),
            )
            .await
            .unwrap();
    }

    assert_eq!(
        connections.recv_timeout(Duration::from_secs(10)).unwrap(),
        REQUESTS,
        "all {REQUESTS} calls must be served over the single pooled connection"
    );
}

fn read_request(stream: &TcpStream) -> String {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request = Vec::new();
    let mut content_length = 0;

    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap_or(0);
        }
        request.extend_from_slice(line.as_bytes());
        if line == "\r\n" {
            break;
        }
    }

    let mut body = vec![0; content_length];
    if reader.read_exact(&mut body).is_ok() {
        request.extend_from_slice(&body);
    }
    String::from_utf8_lossy(&request).into_owned()
}

fn assert_request_count(receiver: &mpsc::Receiver<String>, expected: usize) {
    for _ in 0..expected {
        receiver.recv_timeout(Duration::from_secs(2)).unwrap();
    }
    assert!(receiver.try_recv().is_err());
}

fn credentials() -> BTreeMap<StoreId, StoreCredentials> {
    BTreeMap::from([(
        StoreId::from("ofk"),
        StoreCredentials {
            client_id: "test-client".to_owned(),
            api_key: "test-key".to_owned(),
        },
    )])
}
