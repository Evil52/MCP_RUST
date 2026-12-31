use super::*;
use std::fs;
use vault::tests::Fixture;

#[test]
fn dropping_the_last_client_releases_the_ledger_and_vault_lease() {
    let fixture = Fixture::new();
    let profile: Profile =
        serde_json::from_str(include_str!("../../config/commercial.example.json")).unwrap();
    let vault = Arc::new(fixture.open());
    Meter::initialize(&vault).unwrap();
    let weak = Arc::downgrade(&vault);
    {
        let meter = Meter::open(profile.billing, Accounts::new(), vault).unwrap();
        let client = WbClient::empty(std::time::Duration::from_secs(2))
            .with_budget(meter::Budget::new(Arc::new(meter)));
        let last = client.clone();
        drop(client);
        assert!(weak.upgrade().is_some());
        drop(last);
    }
    assert!(
        weak.upgrade().is_none(),
        "orphaned budget retained the vault and its lock"
    );
    drop(fixture.open());
}

#[test]
fn live_registry_pins_identity_grants_and_cannot_switch_organizations() {
    let f = Fixture::new();
    let mut profile: Profile =
        serde_json::from_str(include_str!("../../config/commercial.example.json")).unwrap();
    profile.state_dir = f.record("dummy").parent().unwrap().to_path_buf();
    profile.registry = profile.state_dir.join("registry.json");
    let access = include_str!("../../config/access.commercial.example.json");
    fs::write(&profile.registry, access).unwrap();
    let (cfg, snapshot) = profile.runtime().unwrap();
    let AuthConfig::Jwt(jwt) = cfg.auth else {
        panic!("expected OIDC")
    };
    assert_eq!(jwt.required_scopes, ["mcp:tools", "mcp:local-model"]);
    assert_eq!(jwt.audience, profile.audience);
    assert!(
        cfg.stores.is_empty()
            && cfg.performance_stores.is_empty()
            && cfg.wildberries_accounts.is_empty()
    );
    assert_eq!(
        allowed_accounts(&snapshot),
        Accounts::from([
            ("ozon", BTreeSet::from(["north_store".into()])),
            ("wb", BTreeSet::from(["north_wb".into()]))
        ])
    );
    for updated in [
        access.replace("replace-with-immutable-sub", "another-subject"),
        access.replace("\"north\"", "\"south\""),
    ] {
        fs::write(&profile.registry, updated).unwrap();
        assert!(cfg.registry.load().is_err());
    }
    fs::write(&profile.registry, access).unwrap();
    assert!(cfg.registry.load().is_ok());
    fs::write(profile.state_dir.join("DISABLED"), []).unwrap();
    assert!(cfg.registry.load().is_err());
}
#[test]
fn omission_never_enables_live_operations_or_paid_traffic() {
    let mut value: serde_json::Value =
        serde_json::from_str(include_str!("../../config/commercial.example.json")).unwrap();
    let obj = value.as_object_mut().unwrap();
    obj.remove("enabled");
    obj.remove("data_policy");
    let mut p: Profile = serde_json::from_value(value).unwrap();
    assert!(!p.enabled);
    assert!(p.data_policy == DataPolicy::ExternalRestricted);
    p.enabled = true;
    assert!(p.require_live().is_err());
}
