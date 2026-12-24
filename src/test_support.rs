pub mod http2;

pub fn wb_budget_response(campaign_id: u64, total: u64) -> serde_json::Value {
    serde_json::json!({"adverts":[{"advertId":campaign_id,"currency":"RUB","total":total}]})
}

pub use mcp_transport::test_support::{mock_http, mock_http_with_hook, read_request};
