pub mod http2;

pub fn wb_budget_response(campaign_id: u64, total: u64) -> serde_json::Value {
    serde_json::json!({"adverts":[{"advertId":campaign_id,"currency":"RUB","total":total}]})
}

pub use mcp_transport::test_support::{mock_http, mock_http_with_hook, read_request};

pub fn wb_campaign_v3(campaign_id: u64, status: i32, bids: [u64; 3]) -> serde_json::Value {
    let skus = [449_627_598_u64, 449_627_015, 497_424_314];
    let products = skus
        .into_iter()
        .zip(bids)
        .map(|(id, bid)| serde_json::json!({"nmId":id,"bids":[{"type":"search","value":bid}]}))
        .collect::<Vec<_>>();
    serde_json::json!({"adverts":[{
        "advertId":campaign_id,"status":status,"currency":"RUB",
        "settings":{"name":"Робот","paymentType":"cpc","placements":["search"]},
        "nms":products
    }],"next":""})
}
