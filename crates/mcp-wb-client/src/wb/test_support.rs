//! Synthetic clients and local HTTP peers for cross-crate reporting tests.
use super::{
    BTreeMap, ClientPolicy, Duration, Instant, MAX_GLOBAL_IN_FLIGHT_REQUESTS,
    MAX_IN_FLIGHT_REQUESTS_PER_TOKEN, WbClient, WbCredentials,
};
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::mpsc,
    thread,
};

#[must_use]
pub fn credentials() -> BTreeMap<String, WbCredentials> {
    BTreeMap::from([(
        "account".to_owned(),
        WbCredentials {
            token: "test-token".to_owned(),
        },
    )])
}

#[must_use]
pub fn client(base_url: &str) -> WbClient {
    WbClient::new_for_test(Duration::from_secs(2), credentials(), base_url, base_url)
}

#[must_use]
pub fn raw_http(
    responses: Vec<Vec<u8>>,
) -> (String, mpsc::Receiver<Vec<u8>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();
    let task = thread::spawn(move || {
        for response in responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0_u8; 8_192];
            let count = stream.read(&mut buffer).unwrap();
            let request = buffer[..count].to_vec();
            sender.send(request).unwrap();
            stream.write_all(&response).unwrap();
        }
    });
    (format!("http://{address}"), receiver, task)
}

#[must_use]
pub fn raw_response(status: u16, headers: &str, body: &[u8]) -> Vec<u8> {
    let reason = if status == 200 { "OK" } else { "Error" };
    let mut response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

#[derive(Clone, Copy)]
pub enum StatsPolicy {
    SingleAttempt,
    Production,
}

#[must_use]
pub fn stats_client(base: &str, interval: Duration, mode: StatsPolicy) -> WbClient {
    let timeout = Duration::from_secs(2);
    let mut policy = match mode {
        StatsPolicy::SingleAttempt => ClientPolicy::immediate_single_attempt(timeout),
        StatsPolicy::Production => ClientPolicy::production(timeout),
    };
    policy.promotion_stats_interval = interval;
    WbClient::new_for_test_with_policy(timeout, credentials(), base, policy)
}

pub async fn defer_stats(client: &WbClient, duration: Duration) {
    *client.limiters["account"]
        .promotion_stats
        .next_allowed
        .lock()
        .await = Instant::now() + duration;
}

#[must_use]
pub fn all_permits_available(client: &WbClient) -> bool {
    client.global_in_flight.available_permits() == MAX_GLOBAL_IN_FLIGHT_REQUESTS
        && client.limiters["account"].in_flight.available_permits()
            == MAX_IN_FLIGHT_REQUESTS_PER_TOKEN
}

pub fn validate_stock_page(items: &[serde_json::Value]) -> Result<(), super::WbError> {
    super::seller_stock_report::validate_items(items, &[], &[])
}
