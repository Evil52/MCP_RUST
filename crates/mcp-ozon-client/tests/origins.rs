//! Public construction must enforce the same origin policy as the server.
use std::{collections::BTreeMap, time::Duration};

use mcp_ozon_client::ozon::OzonClient;

#[test]
fn seller_rejects_noncanonical_origins_before_any_request() {
    let make = |url: &str| OzonClient::new(url, Duration::from_secs(2), BTreeMap::new());
    assert!(make("https://api-seller.ozon.ru:443/").is_ok());
    for url in [
        "http://api-seller.ozon.ru",
        "https://example.invalid",
        "https://api-seller.ozon.ru:444",
        "https://api-seller.ozon.ru/prefix",
        "https://name@api-seller.ozon.ru",
        "https://api-seller.ozon.ru/?param=1",
        "https://api-seller.ozon.ru/#frag",
        "http://localhost:9000",
    ] {
        assert!(make(url).is_err());
    }
}

#[test]
fn production_seller_rejects_plaintext_even_for_loopback() {
    assert!(
        OzonClient::new(
            "http://127.0.0.1:9000",
            Duration::from_secs(2),
            BTreeMap::new()
        )
        .is_err()
    );
}

#[test]
fn forward_proxy_does_not_relax_seller_origin_policy() {
    assert!(
        OzonClient::new_with_https_proxy(
            "http://127.0.0.1:9000",
            Duration::from_secs(2),
            BTreeMap::new(),
            "http://127.0.0.1:3128",
        )
        .is_err()
    );
}
