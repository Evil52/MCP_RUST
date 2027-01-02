use super::*;

async fn invoke(server: OzonMcp, name: &str) -> Value {
    let response = call_tool_over_http(server, name, json!({})).await;
    let envelope: Value = serde_json::from_str(&response).unwrap();
    assert!(
        envelope["result"]["structuredContent"].is_object(),
        "{response}"
    );
    envelope["result"]["structuredContent"].clone()
}

#[tokio::test]
async fn director_tools_respect_roles_and_do_not_mix_accounts() {
    let repo = Arc::new(FakeReportingRepository::succeeding());
    let manager = manager_server("manager")
        .with_reporting_reader(ReportingReader::from_repository(repo.clone()));
    let denied = call_tool_over_http(manager.clone(), "marketplace_morning_pulse", json!({})).await;
    assert!(denied.contains(ROLE_ACCESS_DENIED), "{denied}");
    assert_eq!(repo.calls(), 0);
    let doctor = invoke(manager, "marketplace_doctor").await;
    assert_eq!(doctor["accounts"].as_array().unwrap().len(), 1);
    assert_eq!(doctor["accounts"][0]["account_id"], "account_b");
    for private in ["store_a", "account_wb", "EVRO_KEY", "client-b"] {
        assert!(!doctor.to_string().contains(private));
    }
    let admin = server()
        .with_reporting_reader(ReportingReader::from_repository(repo))
        .into_reporting_only()
        .unwrap();
    let pulse = invoke(admin.clone(), "marketplace_morning_pulse").await;
    assert_eq!(pulse["accounts"].as_array().unwrap().len(), 3);
    let doctor = invoke(admin, "marketplace_doctor").await;
    assert_eq!(doctor["accounts"].as_array().unwrap().len(), 3);
    assert!(doctor["accounts"][0]["credentials_configured"].is_null());
}

#[tokio::test]
async fn finance_is_scoped_and_tool_inputs_cannot_override_access_or_rules() {
    let repo = Arc::new(FakeReportingRepository::succeeding());
    let server = reporting_test_server("finance", repo.clone());
    for (name, args) in [
        ("marketplace_doctor", json!({"account":"account_b"})),
        ("marketplace_morning_pulse", json!({"target_drr_bps":100})),
    ] {
        let body = call_tool_over_http(server.clone(), name, args).await;
        let envelope: Value = serde_json::from_str(&body).unwrap();
        assert!(envelope.get("error").is_some() || envelope["result"]["isError"] == true);
    }
    assert_eq!(repo.calls(), 0);
    let pulse = invoke(server, "marketplace_morning_pulse").await;
    assert_eq!(pulse["accounts"].as_array().unwrap().len(), 1);
    assert_eq!(pulse["accounts"][0]["account_id"], "account_a");
    assert!(!pulse.to_string().contains("account_b"));
}

#[tokio::test]
async fn doctor_live_probes_are_optional_scoped_and_never_echo_payloads() {
    let (ozon, ozon_requests) = mock_server_with_responses(vec![(
        200,
        json!({
            "expires_at":"2031-02-01T00:00:00Z",
            "roles":[{"name":"PRIVATE_ROLE","methods":["/v1/roles"]}]
        })
        .to_string(),
    )]);
    let (wb, wb_requests) = mock_wb_server_with_responses(
        "admin",
        vec![(
            200,
            json!({
                "data":{"items":[{"errors":["PRIVATE_CARD"]}],"cursor":{"next":true}}
            })
            .to_string(),
        )],
    );
    let server = ozon.with_wildberries_client(wb.wb_client);
    let offline = invoke(server.clone(), "marketplace_doctor").await;
    assert_eq!(offline["accounts"][0]["probe_status"], "not_requested");
    assert!(ozon_requests.try_recv().is_err() && wb_requests.try_recv().is_err());
    let live = call_tool_over_http(
        server.clone(),
        "marketplace_doctor",
        json!({"probe_live":true}),
    )
    .await;
    for forbidden in ["PRIVATE_ROLE", "PRIVATE_CARD", "test-key", "test-wb-token"] {
        assert!(!live.contains(forbidden));
    }
    let envelope: Value = serde_json::from_str(&live).unwrap();
    let rows = &envelope["result"]["structuredContent"]["accounts"];
    assert_eq!(rows[0]["ozon_role_count"], 1, "{live}");
    assert_eq!(rows[0]["expires_at"], "2031-02-01T00:00:00+00:00");
    assert_eq!(rows[1]["probe_status"], "not_configured");
    assert_eq!(rows[2]["wb_error_batches_on_page"], 1);
    assert_eq!(rows[2]["wb_more_pages"], true);
    assert!(
        ozon_requests
            .try_recv()
            .unwrap()
            .starts_with("POST /v1/roles ")
    );
    assert!(
        wb_requests
            .try_recv()
            .unwrap()
            .starts_with("POST /content/v2/cards/error/list ")
    );
    let prepared = call_tool_over_http(
        server.into_reporting_only().unwrap(),
        "marketplace_doctor",
        json!({"probe_live":true}),
    )
    .await;
    assert!(prepared.contains("reporting_only"));
}

#[tokio::test]
async fn doctor_obeys_group_filters_and_distinguishes_unavailable_services() {
    let (ozon, requests) = mock_server_with_responses(vec![(
        200,
        json!({"roles":[{"methods":["/v1/roles",42]}]}).to_string(),
    )]);
    let (wb, cards) = mock_wb_server_with_responses(
        "admin",
        vec![(200, json!({"data":{"error":"PRIVATE_MESSAGE"}}).to_string())],
    );
    let admin = ozon
        .with_wildberries_client(wb.wb_client)
        .with_reporting_reader(ReportingReader::from_repository(Arc::new(
            FakeReportingRepository::unavailable(),
        )));
    let limited = admin
        .clone()
        .with_tool_groups(&"directory".parse().unwrap());
    let live = async |server| -> Value {
        let body =
            call_tool_over_http(server, "marketplace_doctor", json!({"probe_live":true})).await;
        assert!(!body.contains("PRIVATE_MESSAGE"));
        let envelope: Value = serde_json::from_str(&body).unwrap();
        envelope["result"]["structuredContent"]["accounts"].clone()
    };
    let blocked = live(limited).await;
    for index in [0, 2] {
        assert_eq!(blocked[index]["probe_status"], "not_available");
    }
    assert!(requests.try_recv().is_err() && cards.try_recv().is_err());
    let result = live(admin).await;
    for index in [0, 2] {
        assert_eq!(result[index]["probe_status"], "unknown_response");
        assert!(result[index]["snapshots"].is_null() && result[index]["collectors"].is_null());
    }
    assert!(result[0]["ozon_missing_methods"].is_null());
    assert!(result[2]["wb_error_batches_on_page"].is_null());
}

#[tokio::test]
async fn pulse_uses_full_days_and_never_promotes_stale_data() {
    let repo = Arc::new(FakeReportingRepository::succeeding());
    let admin = server().with_reporting_reader(ReportingReader::from_repository(repo));
    let at = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().to_utc();
    let run = async |instant| {
        serde_json::to_value(
            admin
                .morning_pulse_at(&RequestIdentity::dev(), instant)
                .await
                .unwrap(),
        )
        .unwrap()
    };
    let before = run(at("2026-08-20T02:59:59Z")).await;
    assert_eq!(before["accounts"][0]["yesterday"]["state"], "N/D");
    assert_eq!(before["actions"], json!([]));
    let pulse = run(at("2026-08-20T15:00:00Z")).await;
    assert_eq!(pulse["yesterday"], "2026-08-19");
    assert_eq!(pulse["previous_day"], "2026-08-18");
    assert_eq!(pulse["actions"].as_array().unwrap().len(), 3);
    let first = &pulse["accounts"][0];
    assert_eq!(first["yesterday"]["kpis"]["ordered_units"], 2);
    assert_eq!(first["yesterday"]["net_profit_minor"], Value::Null);
    assert_eq!(first["previous_day"]["state"], "N/D");
    assert!(first["delta"].is_null());
    let stale = run(at("2026-08-21T04:00:00Z")).await;
    assert_eq!(stale["accounts"][0]["yesterday"]["state"], "N/D");
    assert_eq!(stale["actions"], json!([]));
}

#[tokio::test]
async fn six_native_prompts_work_in_both_modes_and_reject_injection() {
    for server in [server(), server().into_reporting_only().unwrap()] {
        assert!(server.get_info().capabilities.prompts.is_some());
        let rpc = async |method: &str, params: Value| -> Value {
            serde_json::from_str(&rpc::call_method(server.clone(), method, params).await).unwrap()
        };
        let list = rpc("prompts/list", json!({})).await;
        let invalid = rpc("prompts/list", json!({"cursor":"no-next-page"})).await;
        assert_eq!(invalid["error"]["code"], -32602);
        let prompts = list["result"]["prompts"].as_array().unwrap();
        assert_eq!(prompts.len(), 6);
        let mut names = BTreeSet::new();
        for item in prompts {
            let name = item["name"].as_str().unwrap();
            assert!(names.insert(name));
            let get = rpc("prompts/get", json!({"name":name})).await;
            let message = &get["result"]["messages"][0];
            assert_eq!(message["role"], "user");
            assert!(message["content"]["text"].as_str().unwrap().contains("Н/Д"));
        }
        for params in [
            json!({"name":"unknown"}),
            json!({"name":prompts[0]["name"],"arguments":{"extra":"UNTRUSTED"}}),
        ] {
            let error = rpc("prompts/get", params).await;
            assert_eq!(error["error"]["code"], -32602);
            assert!(!error.to_string().contains("UNTRUSTED"));
        }
    }
}
