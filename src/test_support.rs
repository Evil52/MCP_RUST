pub mod http2;

/// Count allocations only inside the operation, excluding the fixture and logging.
#[cfg(feature = "allocation-profiling")]
pub fn profile(name: &str, mut operation: impl FnMut()) -> allocation_counter::AllocationInfo {
    operation();
    let mut samples = [std::time::Duration::ZERO; 7];
    for elapsed in &mut samples {
        let start = std::time::Instant::now();
        operation();
        *elapsed = start.elapsed();
    }
    samples.sort_unstable();
    let stats = allocation_counter::measure(operation);
    eprintln!(
        "{name}: median={:?}, allocations={}, total_bytes={}, peak_bytes={}",
        samples[3], stats.count_total, stats.bytes_total, stats.bytes_max
    );
    stats
}

pub fn wb_budget_response(campaign_id: u64, total: u64) -> serde_json::Value {
    serde_json::json!({"adverts":[{"advertId":campaign_id,"currency":"RUB","total":total}]})
}

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    thread,
};

#[expect(
    clippy::redundant_pub_crate,
    reason = "the shared fixture is deliberately restricted to this crate's tests"
)]
pub(crate) fn mock_http(responses: Vec<(u16, String)>) -> (String, mpsc::Receiver<String>) {
    mock_http_with_hook(responses, |_| {})
}

/// Changes test state after a request arrives but before its response is sent.
#[expect(
    clippy::redundant_pub_crate,
    reason = "the shared fixture is deliberately restricted to this crate's tests"
)]
pub(crate) fn mock_http_with_hook(
    responses: Vec<(u16, String)>,
    mut before_response: impl FnMut(usize) + Send + 'static,
) -> (String, mpsc::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();

    thread::spawn(move || {
        for (index, (status, body)) in responses.into_iter().enumerate() {
            let (mut stream, _) = listener.accept().unwrap();
            let request = read_request(&stream);
            let _ = sender.send(request);
            before_response(index);

            let reason = if status == 200 { "OK" } else { "Error" };
            write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });

    (format!("http://{address}"), receiver)
}

pub fn read_request(stream: &TcpStream) -> String {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request = Vec::new();
    let mut content_length = 0;

    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(
            !line.is_empty(),
            "client closed before sending HTTP headers"
        );
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap();
        }
        request.extend_from_slice(line.as_bytes());
        if line == "\r\n" {
            break;
        }
    }

    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).unwrap();
    request.extend_from_slice(&body);
    String::from_utf8(request).unwrap()
}
