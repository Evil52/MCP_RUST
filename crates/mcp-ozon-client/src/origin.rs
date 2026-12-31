//! One transport policy for Seller, Performance and consent exchange.
//! Request paths cannot replace the authority. Only local test fixtures use HTTP.
use reqwest::{Client, ClientBuilder, Url, redirect::Policy};

pub const SELLER_API_BASE_URL: &str = "https://api-seller.ozon.ru";

#[derive(Debug, Clone, Copy)]
pub enum Origin {
    Seller,
    Performance,
    Consent,
    #[cfg(any(test, feature = "test-support"))]
    Loopback(std::num::NonZeroU16),
}

impl Origin {
    pub(crate) fn seller(value: &str) -> Option<Self> {
        (Url::parse(value).ok()? == Self::Seller.url("/")).then_some(Self::Seller)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn fixture(value: &str) -> Option<Self> {
        let port = value.strip_prefix("http://127.0.0.1:")?.parse().ok()?;
        Some(Self::Loopback(port))
    }

    pub(crate) fn client_builder(self) -> ClientBuilder {
        let builder = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .retry(reqwest::retry::never());
        match self {
            Self::Seller | Self::Performance | Self::Consent => builder.https_only(true),
            #[cfg(any(test, feature = "test-support"))]
            Self::Loopback(_) => builder,
        }
    }

    pub(crate) fn url(self, path: &str) -> Url {
        let base = match self {
            Self::Seller => SELLER_API_BASE_URL,
            Self::Performance => "https://api-performance.ozon.ru",
            Self::Consent => "https://xapi.ozon.ru",
            #[cfg(any(test, feature = "test-support"))]
            Self::Loopback(_) => "http://127.0.0.1",
        };
        let mut url = Url::parse(base).expect("fixed Ozon origin");
        #[cfg(any(test, feature = "test-support"))]
        if let Self::Loopback(port) = self {
            url.set_port(Some(port.get()))
                .expect("loopback accepts a port");
        }
        url.set_path(path);
        url
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_cannot_change_https_authority() {
        for (origin, host) in [
            (Origin::Seller, "api-seller.ozon.ru"),
            (Origin::Performance, "api-performance.ozon.ru"),
            (Origin::Consent, "xapi.ozon.ru"),
        ] {
            for path in ["/v1/limits", "//example.invalid/list", "/search?q=a#b"] {
                let url = origin.url(path);
                assert_eq!(url.scheme(), "https");
                assert_eq!(url.host_str(), Some(host));
                assert_eq!(url.port_or_known_default(), Some(443));
                assert!(url.query().is_none() && url.fragment().is_none());
            }
        }
    }
}
