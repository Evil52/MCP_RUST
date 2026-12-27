use serde_json::Value;

pub(super) fn campaign_wire() -> Value {
    crate::test_support::wb_campaign_v3(39_682_633, 9, [102; 3])
}

pub(super) fn campaign_response() -> Value {
    serde_json::json!({
        "adverts": [{
            "id": 39_682_633,
            "status": 9,
            "bid_type": "manual",
            "settings": {
                "name": "Робот",
                "payment_type": "cpc",
                "placements": {"search": true, "recommendations": false}
            },
            "nm_settings": [
                {"nm_id": 449_627_598_u64, "bids_kopecks": {"search": 102, "recommendations": 0}},
                {"nm_id": 449_627_015_u64, "bids_kopecks": {"search": 102, "recommendations": 0}},
                {"nm_id": 497_424_314_u64, "bids_kopecks": {"search": 102, "recommendations": 0}}
            ]
        }]
    })
}

pub(super) fn minimum_bids_response() -> Value {
    serde_json::json!({
        "bids": [
            {"nm_id": 449_627_598_u64, "bids": [{"currency": "RUB", "type": "search", "value": 102}]},
            {"nm_id": 449_627_015_u64, "bids": [{"currency": "RUB", "type": "search", "value": 102}]},
            {"nm_id": 497_424_314_u64, "bids": [{"currency": "RUB", "type": "search", "value": 102}]}
        ]
    })
}

pub(super) fn stats_response() -> Value {
    let rows = [
        ("2026-08-24", 449_627_598_u64, 100, 10, 2.0, 1, 100),
        ("2026-08-24", 449_627_015, 80, 8, 1.0, 1, 80),
        ("2026-08-24", 497_424_314, 60, 6, 1.0, 1, 60),
        ("2026-08-25", 449_627_598, 5, 1, 1.5, 0, 0),
    ]
    .map(|(date, sku, views, clicks, spend, orders, revenue)| {
        serde_json::json!({
            "advertId":39_682_633,"date":date,"nmId":sku,"views":views,"clicks":clicks,
            "sum":spend,"orders":orders,"sumPrice":revenue,"currency":"RUB",
            "placement":"search","conversionType":"direct"
        })
    });
    serde_json::json!({"rows":rows})
}

pub(super) fn campaign_level_stats_response() -> Value {
    serde_json::json!([{
        "advertId": 39_682_633,
        "days": [
            {
                "date": "2026-08-24",
                "views": 30,
                "clicks": 3,
                "sum": 3.06,
                "orders": 0,
                "sumPrice": 0,
                "apps": [
                    {"appType": 1},
                    {"appType": 2},
                    {"appType": 64}
                ]
            },
            {
                "date": "2026-08-25",
                "views": 10,
                "clicks": 1,
                "sum": 1.02,
                "orders": 0,
                "sumPrice": 0,
                "apps": [
                    {"appType": 1},
                    {"appType": 2},
                    {"appType": 64}
                ]
            }
        ]
    }])
}
