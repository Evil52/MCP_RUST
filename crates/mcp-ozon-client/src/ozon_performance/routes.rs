//! Validate paths once, before OAuth or quota reservation. Only static route
//! labels can enter the ledger, including on an authenticated retry.
use super::{
    CAMPAIGN_OBJECTS_PATH_TEMPLATE, CAMPAIGN_PRODUCTS_PATH_TEMPLATE, CAMPAIGN_RESOURCE_PREFIX,
    CAMPAIGNS_PATH, DAILY_STATS_PATH, EXPENSES_PATH, LIMITS_PATH, Method, PRODUCT_SKU_STATS_PATH,
    PerformanceError,
};

/// Exact fixed business endpoints that may leave this process.
///
/// The two campaign-ID routes are admitted separately by a structural matcher. The
/// OAuth token endpoint is deliberately internal and is never model-callable.
pub const READ_ONLY_ENDPOINT_ALLOWLIST: &[(Method, &str)] = &[
    (Method::GET, CAMPAIGNS_PATH),
    (Method::GET, DAILY_STATS_PATH),
    (Method::GET, EXPENSES_PATH),
    (Method::GET, LIMITS_PATH),
    (Method::POST, PRODUCT_SKU_STATS_PATH),
];

#[must_use]
pub fn is_read_only_request_allowed(method: &Method, path: &str) -> bool {
    label(method, path).is_some()
}

fn label(method: &Method, path: &str) -> Option<&'static str> {
    if let Some(remainder) = path.strip_prefix(CAMPAIGN_RESOURCE_PREFIX) {
        let (id, resource) = remainder.split_once('/')?;
        // Canonical positive u64, without escapes, signs or leading zeroes.
        if *method != Method::GET
            || id.starts_with('0')
            || !id.as_bytes().iter().all(u8::is_ascii_digit)
        {
            return None;
        }
        id.parse::<u64>().ok()?;
        return match resource {
            "objects" => Some(CAMPAIGN_OBJECTS_PATH_TEMPLATE),
            "v2/products" => Some(CAMPAIGN_PRODUCTS_PATH_TEMPLATE),
            _ => None,
        };
    }
    READ_ONLY_ENDPOINT_ALLOWLIST
        .iter()
        .find_map(|(m, p)| (m == method && *p == path).then_some(*p))
}

pub(super) struct Route<'a> {
    pub(super) method: Method,
    pub(super) path: &'a str,
    pub(super) label: &'static str,
}

impl<'a> Route<'a> {
    pub(super) fn new(method: Method, path: &'a str) -> Result<Self, PerformanceError> {
        let Some(label) = label(&method, path) else {
            return Err(PerformanceError::EndpointNotAllowed {
                method,
                path: path.to_owned(),
            });
        };
        Ok(Self {
            method,
            path,
            label,
        })
    }
}
