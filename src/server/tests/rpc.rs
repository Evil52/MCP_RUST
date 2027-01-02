use super::*;

pub(super) async fn call_tool_over_http(server: OzonMcp, name: &str, arguments: Value) -> String {
    call_method(
        server,
        "tools/call",
        json!({"name": name, "arguments": arguments}),
    )
    .await
}

pub(super) async fn call_method(server: OzonMcp, method: &str, params: Value) -> String {
    let server = Arc::new(server);
    let service: StreamableHttpService<OzonMcp, LocalSessionManager> = StreamableHttpService::new(
        move || Ok((*server).clone()),
        Arc::default(),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true),
    );
    let router = axum::Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let response = loopback_client()
        .post(format!("http://{address}/mcp"))
        .header("accept", "application/json, text/event-stream")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method, "params": params
        }))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let body = response.text().await.unwrap();
    task.abort();
    body
}
