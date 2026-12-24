mod allowlist;
mod arguments;
mod contracts;
mod diagnostics;
mod pacing;
mod policies;
mod retries;
use super::policy::READ_ONLY_ENDPOINT_ALLOWLIST;
mod read_coverage;
use super::test_support::{client, credentials, raw_http, raw_response};
mod seller_inventory;
mod seller_stock_report;
mod stock_responses;

use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::mpsc,
    thread,
};

use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::json;

use super::*;
use crate::test_support::mock_http;

fn retrying_policy(logical_timeout: Duration) -> ClientPolicy {
    ClientPolicy {
        max_attempts: 3,
        base_retry_delay: Duration::ZERO,
        max_retry_delay: Duration::from_secs(1),
        ..ClientPolicy::immediate_single_attempt(logical_timeout)
    }
}
