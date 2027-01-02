//! Apply restrictions after the method/path allowlist and again immediately
//! before each departure, including retries after a delayed quota grant.
use super::{Policy, Tier, invalid};
use crate::wb::{
    ApiHost, Duration, EndpointPolicy, PRODUCT_CARDS_PATH, PRODUCT_PRICES_PATH, RequestClass,
    SELLER_STOCKS_PATH, SELLER_WAREHOUSES_PATH, Utc, WbClient, WbError,
};
use reqwest::RequestBuilder;

pub(super) const fn category(host: ApiHost) -> u64 {
    match host {
        ApiHost::Content => 1 << 1,
        ApiHost::Analytics => 1 << 2,
        ApiHost::Prices => 1 << 3,
        ApiHost::Marketplace => 1 << 4,
        ApiHost::Promotion => 1 << 6,
        ApiHost::Feedbacks => 1 << 7,
        ApiHost::Supplies => 1 << 10,
        ApiHost::Returns => 1 << 11,
        ApiHost::Finance => 1 << 13,
        ApiHost::Common => 0,
    }
}

fn sandbox_host(endpoint: &EndpointPolicy) -> Result<&'static str, WbError> {
    match (endpoint.host, endpoint.path) {
        (ApiHost::Content, PRODUCT_CARDS_PATH) => Ok("https://content-api-sandbox.wildberries.ru"),
        (ApiHost::Prices, PRODUCT_PRICES_PATH) => {
            Ok("https://discounts-prices-api-sandbox.wildberries.ru")
        }
        (ApiHost::Marketplace, SELLER_WAREHOUSES_PATH | SELLER_STOCKS_PATH) => {
            Ok("https://marketplace-api-sandbox.wildberries.ru")
        }
        _ => Err(WbError::InvalidArguments {
            field: "wb_sandbox_endpoint",
        }),
    }
}

impl Policy {
    pub(in crate::wb) fn can_probe_finance(&self) -> bool {
        self.tier == Tier::Personal
            && self.mask & category(ApiHost::Finance) != 0
            && self.check_time().is_ok()
    }

    fn check_time(&self) -> Result<(), WbError> {
        if self.expires_at <= Utc::now().timestamp() {
            return Err(invalid());
        }
        Ok(())
    }

    fn check(&self, endpoint: &EndpointPolicy) -> Result<(), WbError> {
        self.check_time()?;
        let required = category(endpoint.host);
        if self.mask & required != required {
            return Err(WbError::InvalidArguments {
                field: "wb_category",
            });
        }
        // Unregistered services have reduced capabilities. Keep them on
        // explicitly reviewed catalog, price and inventory reads.
        if self.tier == Tier::Base
            && !matches!(
                endpoint.path,
                PRODUCT_CARDS_PATH
                    | PRODUCT_PRICES_PATH
                    | SELLER_WAREHOUSES_PATH
                    | SELLER_STOCKS_PATH
            )
        {
            return Err(WbError::InvalidArguments {
                field: "wb_base_endpoint",
            });
        }
        Ok(())
    }

    fn interval(&self, class: RequestClass, baseline: Duration) -> Duration {
        // Local safety floors, not declarations of the seller's paid tier.
        // Never shorten a stricter per-method interval or a WB cooldown.
        let floor = match self.tier {
            Tier::Personal => Duration::ZERO,
            Tier::Sandbox => Duration::from_secs(1),
            Tier::Base => Duration::from_secs(5),
            Tier::Service | Tier::RegisteredBase => match class {
                RequestClass::SellerInventory | RequestClass::FbsOrders => Duration::from_secs(2),
                _ => Duration::from_secs(1),
            },
        };
        baseline.max(floor)
    }
}

impl WbClient {
    pub(in crate::wb) fn endpoint_base(
        &self,
        account: &str,
        endpoint: &EndpointPolicy,
    ) -> Result<&str, WbError> {
        if let Some(policy) = self.access.get(account) {
            policy.check(endpoint)?;
            if policy.tier == Tier::Sandbox {
                return sandbox_host(endpoint);
            }
        } else {
            // Infallible legacy constructors retain their signature but
            // cannot dispatch invalid or non-Personal credentials.
            #[cfg(any(test, feature = "test-support"))]
            if self
                .base_urls
                .base_url(endpoint.host)
                .strip_prefix("http://127.0.0.1:")
                .is_some_and(|port| port.parse::<u16>().is_ok())
            {
                return Ok(self.base_urls.base_url(endpoint.host));
            }
            return Err(invalid());
        }
        Ok(self.base_urls.base_url(endpoint.host))
    }

    pub(in crate::wb) fn access_interval(
        &self,
        account: &str,
        class: RequestClass,
        baseline: Duration,
    ) -> Duration {
        self.access
            .get(account)
            .map_or(baseline, |policy| policy.interval(class, baseline))
    }

    pub(in crate::wb) fn authorize_attempt(
        &self,
        account: &str,
        mut request: RequestBuilder,
    ) -> Result<RequestBuilder, WbError> {
        if let Some(policy) = self.access.get(account) {
            policy.check_time()?;
            if let Some(service) = &policy.service {
                request = request.header("X-Client-Secret", service.secret.clone());
            }
        }
        Ok(request)
    }
}
