use serde_json::{Value, json};

use crate::config::AccessRegistry;

use mcp_reporting::policy::DailyReportPolicy;

fn registry() -> AccessRegistry {
    serde_json::from_value(json!({
        "version": 1,
        "actors": [
            {"id":"ozon_manager","name":"Diana","role":"manager","oidc":{"username":"diana"}},
            {"id":"wb6","name":"WB managers","role":"manager","oidc":{"username":"wb6"}},
            {"id":"admin","name":"Admin","role":"admin","oidc":{"username":"admin"}}
        ],
        "accounts": [
            {
                "id":"furnitura_dlya_doma","organization":"Ozon store","marketplace":"ozon",
                "seller_client_id":"1","manager_id":"ozon_manager",
                "ozon":{"store_id":"ozon-1","client_id_env":"OZON_ID","api_key_env":"OZON_KEY"}
            },
            {
                "id":"ip_domnyshev_wb","organization":"WB store","marketplace":"wildberries",
                "seller_client_id":"2","manager_id":"wb6",
                "wildberries":{"api_token_env":"WB_TOKEN"}
            }
        ]
    }))
    .unwrap()
}

fn policy_json() -> Value {
    json!({
        "version": 1,
        "enabled": false,
        "timezone": "Asia/Yekaterinburg",
        "sender_email_env": "DAILY_REPORT_SENDER_EMAIL",
        "audiences": [{
            "id": "pilot_owner",
            "email_env": "DAILY_REPORT_PILOT_RECIPIENT_EMAIL",
            "managers": [
                {"actor_id":"ozon_manager","account_ids":["furnitura_dlya_doma"]},
                {"actor_id":"wb6","account_ids":["ip_domnyshev_wb"]}
            ]
        }]
    })
}

fn parse(value: &Value) -> anyhow::Result<DailyReportPolicy> {
    DailyReportPolicy::from_slice(&serde_json::to_vec(value).unwrap(), &registry())
}

#[test]
fn pilot_policy_contains_both_managers_but_stays_disabled() {
    let policy = parse(&policy_json()).unwrap();
    assert!(!policy.enabled);
    assert_eq!(policy.audiences[0].managers.len(), 2);
}

#[test]
fn strict_shape_version_timezone_and_size_fail_closed() {
    let mut unknown = policy_json();
    unknown["unexpected"] = json!(true);
    assert!(parse(&unknown).is_err());

    for (field, value) in [("version", json!(2)), ("timezone", json!("UTC"))] {
        let mut invalid = policy_json();
        invalid[field] = value;
        assert!(parse(&invalid).is_err());
    }
    assert!(DailyReportPolicy::from_slice(&vec![b' '; 1024 * 1024 + 1], &registry()).is_err());
}

#[test]
fn email_env_names_and_audience_bounds_are_validated() {
    for (field, value) in [
        ("sender_email_env", json!("")),
        ("sender_email_env", json!("1SENDER")),
        ("sender_email_env", json!("lowercase")),
        ("sender_email_env", json!("X".repeat(129))),
    ] {
        let mut invalid = policy_json();
        invalid[field] = value;
        assert!(parse(&invalid).is_err());
    }

    let mut empty = policy_json();
    empty["audiences"] = json!([]);
    assert!(parse(&empty).is_err());

    let audience = policy_json()["audiences"][0].clone();
    let mut too_many = policy_json();
    too_many["audiences"] = Value::Array(vec![audience; 65]);
    assert!(parse(&too_many).is_err());
}

#[test]
fn duplicate_or_invalid_delivery_routes_are_rejected() {
    let mut invalid_id = policy_json();
    invalid_id["audiences"][0]["id"] = json!("bad id");
    assert!(parse(&invalid_id).is_err());

    let mut same_env = policy_json();
    same_env["audiences"][0]["email_env"] = json!("DAILY_REPORT_SENDER_EMAIL");
    assert!(parse(&same_env).is_err());

    let audience = policy_json()["audiences"][0].clone();
    let mut duplicate_audience = policy_json();
    duplicate_audience["audiences"] = json!([audience.clone(), audience]);
    assert!(parse(&duplicate_audience).is_err());

    let mut duplicate_env = policy_json();
    let mut second = duplicate_env["audiences"][0].clone();
    second["id"] = json!("second");
    duplicate_env["audiences"]
        .as_array_mut()
        .unwrap()
        .push(second);
    assert!(parse(&duplicate_env).is_err());
}

#[test]
fn manager_and_account_edges_are_authoritative() {
    let mutations = [
        ("actor_id", json!("missing")),
        ("actor_id", json!("admin")),
        ("actor_id", json!("bad actor")),
    ];
    for (field, value) in mutations {
        let mut invalid = policy_json();
        invalid["audiences"][0]["managers"][0][field] = value;
        assert!(parse(&invalid).is_err());
    }

    let mut empty_managers = policy_json();
    empty_managers["audiences"][0]["managers"] = json!([]);
    assert!(parse(&empty_managers).is_err());

    let manager = policy_json()["audiences"][0]["managers"][0].clone();
    let mut duplicate_manager = policy_json();
    duplicate_manager["audiences"][0]["managers"] = json!([manager.clone(), manager]);
    assert!(parse(&duplicate_manager).is_err());

    let mut empty_accounts = policy_json();
    empty_accounts["audiences"][0]["managers"][0]["account_ids"] = json!([]);
    assert!(parse(&empty_accounts).is_err());

    for account in ["missing", "ip_domnyshev_wb", "bad account"] {
        let mut invalid = policy_json();
        invalid["audiences"][0]["managers"][0]["account_ids"] = json!([account]);
        assert!(parse(&invalid).is_err());
    }
}

#[test]
fn accounts_cannot_be_routed_to_multiple_recipients() {
    let mut duplicated = policy_json();
    let mut second = duplicated["audiences"][0].clone();
    second["id"] = json!("second");
    second["email_env"] = json!("SECOND_RECIPIENT_EMAIL");
    duplicated["audiences"].as_array_mut().unwrap().push(second);
    assert!(parse(&duplicated).is_err());
}
