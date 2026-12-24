use serde_json::json;

use crate::{
    config::AccessRegistry,
    reporting::policy::{AudiencePolicy, DailyReportPolicy, ManagerScope},
};

use mcp_reporting::collector_plan::{
    CollectionPlanError, build_collection_plan, build_collection_plan_for_accounts,
};

fn registry() -> AccessRegistry {
    serde_json::from_value(json!({"version":1,"actors":[
      {"id":"diana","name":"Diana","role":"manager","oidc":{"username":"diana"}},
      {"id":"anna","name":"Anna","role":"manager","oidc":{"username":"anna"}}
    ],"accounts":[
      {"id":"ozon","organization":"Ozon","marketplace":"ozon","seller_client_id":"1","manager_id":"diana","ozon":{"store_id":"1","client_id_env":"ID","api_key_env":"KEY","performance":{"client_id_env":"PERF_ID","client_secret_env":"PERF_SECRET"}}},
      {"id":"wb","organization":"WB","marketplace":"wildberries","seller_client_id":"2","manager_id":"anna","wildberries":{"api_token_env":"WB_TOKEN"}}
    ]})).unwrap()
}

fn policy(value: &serde_json::Value) -> DailyReportPolicy {
    DailyReportPolicy::from_slice(&serde_json::to_vec(value).unwrap(), &registry()).unwrap()
}

#[test]
fn plan_is_unique_sorted_and_requires_all_report_sources() {
    let policy = policy(
        &json!({"version":1,"enabled":false,"timezone":"Asia/Yekaterinburg","sender_email_env":"SENDER","audiences":[{"id":"owner","email_env":"OWNER","managers":[{"actor_id":"diana","account_ids":["ozon"]},{"actor_id":"anna","account_ids":["wb"]}]}]}),
    );
    let plan = build_collection_plan(&policy, &registry()).unwrap();
    assert_eq!(plan.len(), 2);
    assert_eq!(plan[0].account_id, "ozon");
    assert_eq!(plan[0].sources.len(), 5);
    assert_eq!(plan[1].sources.len(), 4);
}

#[test]
fn absent_bindings_fail_closed() {
    let mut ozon_registry = registry();
    ozon_registry.accounts[0].ozon.as_mut().unwrap().performance = None;
    let ozon_policy = policy(
        &json!({"version":1,"enabled":false,"timezone":"Asia/Yekaterinburg","sender_email_env":"SENDER","audiences":[{"id":"owner","email_env":"OWNER","managers":[{"actor_id":"diana","account_ids":["ozon"]}]}]}),
    );
    assert_eq!(
        build_collection_plan(&ozon_policy, &ozon_registry),
        Err(CollectionPlanError::MissingAdvertisingBinding)
    );
    ozon_registry.accounts[0].ozon = None;
    assert_eq!(
        build_collection_plan(&ozon_policy, &ozon_registry),
        Err(CollectionPlanError::MissingMarketplaceBinding)
    );

    let mut wb_registry = registry();
    wb_registry.accounts[1].wildberries = None;
    let wb_policy = policy(
        &json!({"version":1,"enabled":false,"timezone":"Asia/Yekaterinburg","sender_email_env":"SENDER","audiences":[{"id":"owner","email_env":"OWNER","managers":[{"actor_id":"anna","account_ids":["wb"]}]}]}),
    );
    assert_eq!(
        build_collection_plan(&wb_policy, &wb_registry),
        Err(CollectionPlanError::MissingMarketplaceBinding)
    );
}

#[test]
fn unvalidated_unknown_account_still_fails_closed() {
    let policy = DailyReportPolicy {
        version: 1,
        enabled: false,
        timezone: "Asia/Yekaterinburg".to_owned(),
        sender_email_env: "SENDER".to_owned(),
        audiences: vec![AudiencePolicy {
            id: "owner".to_owned(),
            email_env: "OWNER".to_owned(),
            managers: vec![ManagerScope {
                actor_id: "diana".to_owned(),
                account_ids: std::iter::once("missing".to_owned()).collect(),
            }],
        }],
    };
    assert_eq!(
        build_collection_plan(&policy, &registry()),
        Err(CollectionPlanError::UnknownAccount)
    );
}

#[test]
fn collection_plan_is_bounded_before_account_resolution() {
    let policy = DailyReportPolicy {
        version: 1,
        enabled: true,
        timezone: "Asia/Yekaterinburg".to_owned(),
        sender_email_env: "SENDER".to_owned(),
        audiences: vec![AudiencePolicy {
            id: "owner".to_owned(),
            email_env: "OWNER".to_owned(),
            managers: vec![ManagerScope {
                actor_id: "diana".to_owned(),
                account_ids: (0..65).map(|index| format!("account_{index}")).collect(),
            }],
        }],
    };
    assert_eq!(
        build_collection_plan(&policy, &registry()),
        Err(CollectionPlanError::TooManyTargets)
    );
}

#[test]
fn explicit_scope_is_bounded_before_deduplication_and_sorted_afterwards() {
    let registry = registry();
    let ids = ["wb", "ozon", "wb"].map(str::to_owned);
    let plan = build_collection_plan_for_accounts(&ids, &registry).unwrap();
    assert_eq!(
        plan.iter()
            .map(|t| t.account_id.as_str())
            .collect::<Vec<_>>(),
        ["ozon", "wb"]
    );
    assert_eq!(
        build_collection_plan_for_accounts(&vec!["wb".to_owned(); 65], &registry),
        Err(CollectionPlanError::TooManyTargets)
    );
}
