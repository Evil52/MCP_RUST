use crate::config::AccessRegistry;
use anyhow::Result;
use mcp_reporting::collection_policy::CollectionPolicy;
use serde_json::{Value, json};

fn registry() -> AccessRegistry {
    serde_json::from_value(json!({"version":1,"actors":[
        {"id":"manager","name":"Manager","role":"manager"}
    ],"accounts":[
        {"id":"ozon","organization":"Ozon","marketplace":"ozon","seller_client_id":"1","manager_id":"manager"},
        {"id":"wb","organization":"WB","marketplace":"wildberries","seller_client_id":"2","manager_id":"manager"}
    ]})).unwrap()
}

fn document() -> Value {
    json!({"version":1,"enabled":true,"timezone":"Asia/Yekaterinburg","account_ids":["ozon","wb"]})
}

fn parse(value: &Value) -> Result<CollectionPolicy> {
    CollectionPolicy::from_slice(&serde_json::to_vec(value).unwrap(), &registry())
}

#[test]
fn collection_needs_no_mail_routes_and_preserves_explicit_scope() {
    let policy = parse(&document()).unwrap();
    assert!(policy.enabled);
    assert_eq!(policy.account_ids, ["ozon", "wb"]);
    assert!(
        serde_json::to_value(policy)
            .unwrap()
            .get("audiences")
            .is_none()
    );
}

#[test]
fn rejects_ambiguous_unbounded_or_unknown_scope() {
    for (key, value) in [
        ("version", json!(2)),
        ("timezone", json!("UTC")),
        ("account_ids", json!([])),
        ("account_ids", json!(["ozon", "ozon"])),
        ("account_ids", json!(["missing"])),
        ("account_ids", json!(["bad id"])),
        ("account_ids", json!(vec!["ozon"; 65])),
        ("audiences", json!([])),
        ("sender_email_env", json!("SENDER")),
    ] {
        let mut value_doc = document();
        value_doc[key] = value;
        assert!(parse(&value_doc).is_err(), "accepted {key}");
    }
    assert!(CollectionPolicy::from_slice(&vec![b' '; 1024 * 1024 + 1], &registry()).is_err());
}

#[test]
fn legacy_routes_remain_supported_but_ownership_is_not_bypassed() {
    let mut legacy = json!({"version":1,"enabled":false,"timezone":"Asia/Yekaterinburg",
        "sender_email_env":"SENDER","audiences":[{"id":"owner","email_env":"RECIPIENT",
        "managers":[{"actor_id":"manager","account_ids":["ozon","wb"]}]}]});
    assert_eq!(parse(&legacy).unwrap().account_ids, ["ozon", "wb"]);
    legacy["audiences"][0]["managers"][0]["actor_id"] = json!("other");
    assert!(parse(&legacy).is_err());
}
