use super::*;

#[test]
fn reporting_only_never_looks_up_marketplace_credentials() {
    let mut registry = performance_registry();
    registry.accounts.push(MarketplaceAccount {
        id: "wb_shop".into(),
        organization: "WB Shop".into(),
        marketplace: Marketplace::Wildberries,
        seller_client_id: "42".into(),
        manager_id: "manager".into(),
        ozon: None,
        wildberries: Some(WildberriesAccount {
            api_token_env: "WB_TOKEN".into(),
            seller_sid: None,
        }),
    });
    let path = write_registry(&registry);
    let secret_names = [
        "SHOP_ID",
        "SHOP_KEY",
        "SHOP_PERFORMANCE_ID",
        "SHOP_PERFORMANCE_SECRET",
        "WB_TOKEN",
    ];
    let config = AppConfig::from_lookup(|key| {
        assert!(
            !secret_names.contains(&key),
            "credential lookup in reporting-only mode: {key}"
        );
        match key {
            "MCP_DATA_MODE" => Some("reporting_only".into()),
            "MCP_ACTOR_ID" => Some("admin".into()),
            "MCP_ACCESS_CONFIG" => Some(path.to_string_lossy().into_owned()),
            _ => None,
        }
    })
    .unwrap();
    assert_eq!(config.data_mode, McpDataMode::ReportingOnly);
    assert!(config.stores.is_empty());
    assert!(config.performance_stores.is_empty());
    assert!(config.wildberries_accounts.is_empty());
    assert_eq!(config.registry.load().unwrap().accounts.len(), 2);
}

#[test]
fn reporting_mode_typo_fails_closed_without_echoing_input() {
    for value in [
        "",
        "Reporting_Only",
        "reporting_only ",
        "synthetic-sensitive-input",
    ] {
        let error = AppConfig::from_lookup(|key| {
            assert_eq!(key, "MCP_DATA_MODE");
            Some(value.into())
        })
        .unwrap_err()
        .to_string();
        assert_eq!(
            error,
            "MCP_DATA_MODE должен быть live_analytics или reporting_only"
        );
    }
    assert_eq!(
        "live_analytics".parse::<McpDataMode>().unwrap(),
        McpDataMode::LiveAnalytics
    );
}

#[test]
fn live_analytics_refuses_a_registry_that_binds_a_write_credential() {
    let mut registry = performance_registry();
    registry.accounts.push(MarketplaceAccount {
        id: "wb_shop".into(),
        organization: "WB Shop".into(),
        marketplace: Marketplace::Wildberries,
        seller_client_id: "42".into(),
        manager_id: "manager".into(),
        ozon: None,
        wildberries: Some(WildberriesAccount {
            api_token_env: "WB_SHOP_PROMOTION_WRITE_TOKEN".into(),
            seller_sid: None,
        }),
    });
    let path = write_registry(&registry);
    let error = AppConfig::from_lookup(|key| match key {
        "MCP_ACTOR_ID" => Some("admin".into()),
        "MCP_ACCESS_CONFIG" => Some(path.to_string_lossy().into_owned()),
        _ => None,
    })
    .unwrap_err()
    .to_string();
    assert!(error.contains("WB_SHOP_PROMOTION_WRITE_TOKEN"), "{error}");
}
