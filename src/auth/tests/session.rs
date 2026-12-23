//! Exercise session ownership through the actual JWT router with a local test issuer.
use super::*;

#[tokio::test]
async fn production_router_installs_verified_actor_and_registry_before_mcp_dispatch() {
    let registry = registry_with_actors(&json!([
        {"id": "admin", "name": "Admin", "role": "admin",
         "oidc": {"subject": "subject-1", "username": "admin"}},
        {"id": "other", "name": "Other", "role": "manager",
         "oidc": {"subject": "subject-2", "username": "other"}}
    ]));
    let (jwks_url, requests) = mock_http(vec![(200, jwks())]);
    let authenticator = JwtAuthenticator::new(config(jwks_url), registry.clone()).unwrap();
    let client = OzonClient::new(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_secs(1),
        BTreeMap::new(),
    )
    .unwrap();
    let router = build_router(
        OzonMcp::new_authenticated(client, registry.clone(), authenticator),
        NonZeroUsize::new(1).unwrap(),
    );
    let valid_token = token(Some(KID), "ozonofk-mcp", "admin");

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("host", "localhost")
                .header("accept", "application/json, text/event-stream")
                .header("content-type", "application/json")
                .header(AUTHORIZATION, format!("Bearer {valid_token}"))
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2025-06-18",
                            "capabilities": {},
                            "clientInfo": {"name": "transport-auth-test", "version": "0"}
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let id = response.headers().get("mcp-session-id").unwrap().clone();
    let _body = axum::body::to_bytes(response.into_body(), 65_536)
        .await
        .unwrap();
    assert_eq!(registry.load_count(), 2);
    let other = token_with_identity(
        Some(KID),
        "ozonofk-mcp",
        "subject-2",
        Some("other"),
        None,
        None,
        Some("mcp:tools"),
    );
    // A different authorized actor cannot close the owner's session. The
    // rejected request must also leave its ownership record intact.
    for (actor, expected) in [
        (&other, StatusCode::NOT_FOUND),
        (&valid_token, StatusCode::ACCEPTED),
        (&valid_token, StatusCode::NOT_FOUND),
    ] {
        let deleted = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/mcp")
                    .header("host", "localhost")
                    .header("mcp-protocol-version", "2025-06-18")
                    .header("mcp-session-id", id.clone())
                    .header(AUTHORIZATION, format!("Bearer {actor}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(deleted.status(), expected);
    }
    assert!(requests.recv_timeout(Duration::from_secs(1)).is_ok());
    assert!(requests.try_recv().is_err());
}
