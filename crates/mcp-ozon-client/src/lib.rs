//! Read-only Ozon Seller and Performance clients with vendor-specific pacing.
//! Reporting and Control supply their own business rules and storage.

#[cfg(test)]
mod meter_tests;
mod origin;
pub mod ozon;
pub mod ozon_performance;

#[cfg(test)]
use mcp_transport::test_support;

pub mod seller_oauth;

#[cfg(test)]
async fn assert_https_only(http: &reqwest::Client, method: reqwest::Method, path: &str) {
    use std::{io::ErrorKind, net::TcpListener, time::Duration};

    // No credentials. An HTTP request must fail at the transport boundary,
    // before DNS, a connection, or any writing to the local listener.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let origin = listener.local_addr().unwrap();
    let error = http
        .request(method, format!("http://{origin}{path}"))
        .timeout(Duration::from_millis(300))
        .send()
        .await
        .unwrap_err();
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == ErrorKind::WouldBlock),
        "plaintext request reached the listener"
    );
    assert!(error.is_builder(), "expected a local scheme rejection");
}
