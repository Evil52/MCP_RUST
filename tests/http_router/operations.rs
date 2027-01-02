use super::*;

#[tokio::test]
async fn health_probe_is_served_without_authentication_in_both_modes() {
    // The container healthcheck depends on this route, and it exists only in
    // the router, so nothing else in the suite would notice it disappearing.
    for router in [dev_router(), jwt_router()] {
        let (status, _, body) = get(router, "/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "ready");
    }
}

#[tokio::test]
async fn capacity_metrics_are_bounded_unlabelled_and_available_without_authentication() {
    for router in [dev_router(), jwt_router()] {
        let (status, content_type, body) = get(router, "/metrics").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            content_type.as_deref(),
            Some("text/plain; version=0.0.4; charset=utf-8")
        );
        assert!(body.contains("mcp_http_in_flight_requests 0\n"));
        assert!(body.contains("mcp_http_retained_post_responses 0\n"));
        assert!(body.contains("mcp_http_post_wait_units 0\n"));
        assert!(body.contains("mcp_http_active_streams 0\n"));
        assert!(body.contains("mcp_http_auth_requests 0\n"));
        assert!(body.contains("mcp_http_auth_streams 0\n"));
        for name in [
            "mcp_postgres_session_waiters",
            "mcp_postgres_sessions_held",
            "mcp_postgres_session_wait_seconds_count",
            "mcp_postgres_session_wait_seconds_sum",
            "mcp_postgres_session_wait_max_seconds",
            "mcp_postgres_session_cancelled_waits_total",
            "mcp_postgres_session_hold_seconds_count",
            "mcp_postgres_session_hold_seconds_sum",
            "mcp_postgres_session_hold_max_seconds",
        ] {
            let prefix = format!("{name} ");
            let value = body
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .expect("each fixed database metric is exported without a connection");
            assert!(value.parse::<f64>().expect("numeric metric") >= 0.0);
        }
        assert!(body.len() < 4096, "metrics must stay bounded");
        assert!(
            !body.contains('{'),
            "metrics must not carry identity labels"
        );
    }
}

#[tokio::test]
async fn liveness_stays_up_while_invalid_hot_reload_fails_readiness_closed() {
    let (registry, path) = registry_with_path();
    let server = OzonMcp::new(ozon_client(), "admin".to_owned(), registry);
    let router = build_router(server, NonZeroUsize::new(4).expect("non-zero"));

    let (status, _, body) = get(router.clone(), "/livez").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "live");
    let valid = std::fs::read(&path).unwrap();
    for (contents, expected, message) in [
        (valid.as_slice(), StatusCode::OK, "ready"),
        (
            b"{".as_slice(),
            StatusCode::SERVICE_UNAVAILABLE,
            "not ready",
        ),
        (valid.as_slice(), StatusCode::OK, "ready"),
    ] {
        std::fs::write(&path, contents).unwrap();
        for endpoint in ["/health", "/readyz"].into_iter().cycle().take(32) {
            let (status, _, body) = get(router.clone(), endpoint).await;
            assert_eq!(status, expected);
            assert_eq!(body, message);
        }
    }
    let (status, _, body) = get(router, "/livez").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "live");
}

#[tokio::test]
async fn oauth_resource_metadata_is_published_only_when_the_server_authenticates() {
    // Dev mode must not advertise an OAuth resource: doing so would tell a
    // client to expect token verification that is not actually happening.
    let (status, _, _) = get(dev_router(), "/.well-known/oauth-protected-resource").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, content_type, body) =
        get(jwt_router(), "/.well-known/oauth-protected-resource").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(content_type.as_deref(), Some("application/json"));
    let metadata: Value = serde_json::from_str(&body).expect("metadata is JSON");
    assert_eq!(
        metadata,
        json!({
            "resource": RESOURCE_URL,
            "authorization_servers": [ISSUER],
            "bearer_methods_supported": ["header"],
            "scopes_supported": ["mcp:tools"],
        })
    );
}

#[tokio::test]
async fn request_metrics_count_responses_and_measure_time_to_headers_without_identity() {
    let (registry, path) = registry_with_path();
    let auth = JwtAuthenticator::new(jwt_config(), registry.clone()).unwrap();
    let router = build_router(
        OzonMcp::new_authenticated(ozon_client(), registry, auth),
        NonZeroUsize::new(4).unwrap(),
    );
    let (ok, _, _) = get(router.clone(), "/health").await;
    assert_eq!(ok, StatusCode::OK);
    let response = router.clone().oneshot(initialize_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    std::fs::write(path, b"{").unwrap();
    let (unavailable, _, _) = get(router.clone(), "/readyz").await;
    assert_eq!(unavailable, StatusCode::SERVICE_UNAVAILABLE);
    let (_, _, metrics) = get(router, "/metrics").await;
    for code in ["200", "401", "503"] {
        assert!(
            metrics.contains(&format!("mcp_http_requests_total{{status=\"{code}\"}} 1\n")),
            "{code}"
        );
    }
    for line in metrics.lines().filter(|l| l.starts_with("# TYPE ")) {
        let name = line.split_whitespace().nth(2).unwrap();
        assert!(metrics.contains(&format!("# HELP {name} ")), "{name}");
    }
    assert!(metrics.contains("# TYPE mcp_http_duration_seconds histogram\n"));
    assert!(metrics.contains("mcp_http_duration_seconds_bucket{le=\"+Inf\"} 3\n"));
    assert!(metrics.contains("mcp_http_duration_seconds_count 3\n"));
    assert!(!metrics.contains("router-test-subject"));
    assert!(!metrics.contains("localhost"));
}

#[tokio::test]
async fn request_id_survives_early_rejections_without_echoing_arbitrary_headers() {
    const ID: &str = "0123456789abcdef0123456789abcdef";
    let router = jwt_router();
    for candidate in [Some(ID), Some("synthetic-secret"), None] {
        let mut request = initialize_request();
        if let Some(value) = candidate {
            request
                .headers_mut()
                .insert("x-request-id", value.parse().unwrap());
        }
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let id = response.headers()["x-request-id"].to_str().unwrap();
        assert_eq!(id.len(), 32);
        assert!(id.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(id == ID, candidate == Some(ID));
    }
}

#[tokio::test]
async fn metadata_discovery_binds_the_configured_resource_path_only() {
    const ROOT: &str = "/.well-known/oauth-protected-resource";
    for path in ["/mcp", "/north/mcp"] {
        let resource = format!("https://example.org{path}");
        let router = jwt_router_for_resource(&resource);
        let location = format!("{ROOT}{path}");
        let (status, _, body) = get(router.clone(), &location).await;
        assert_eq!(status, StatusCode::OK);
        let metadata: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(metadata["resource"], resource);
        assert_eq!(get(router.clone(), ROOT).await.2, body);
        assert_eq!(
            get(router, &format!("{ROOT}/south/mcp")).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(get(dev_router(), &location).await.0, StatusCode::NOT_FOUND);
    }
}
