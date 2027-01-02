use super::*;

#[tokio::test]
async fn cancelling_a_refresh_releases_the_single_flight_gate() {
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let auth = JwtAuthenticator::new(config(url), registry()).unwrap();
    let refresh = auth.decoding_key(KID);
    {
        tokio::pin!(refresh);
        tokio::select! {
            outcome = &mut refresh => panic!("unexpected refresh completion {outcome:?}"),
            connection = server.accept() => {
                let (_socket, _) = connection.unwrap();
                assert!(auth.0.refresh_gate.try_lock().is_err());
            }
        }
    }
    assert!(auth.0.refresh_gate.try_lock().is_ok());
}

#[tokio::test]
async fn fresh_unknown_kid_refreshes_once_for_normal_key_rotation() {
    const ROTATED_KID: &str = "rotated-test-key";
    let (base_url, requests) = mock_http(vec![(200, jwks()), (200, jwks_with_kid(ROTATED_KID))]);
    let auth = JwtAuthenticator::new(config(base_url), registry()).unwrap();

    assert_eq!(
        auth.authenticate(&bearer(&token(Some(KID), "ozonofk-mcp", "admin")))
            .await
            .unwrap()
            .actor_id,
        "admin"
    );
    let previous = Arc::downgrade(&auth.decoding_key(KID).await.unwrap());
    assert!(previous.upgrade().is_some());
    assert_eq!(
        auth.authenticate(&bearer(&token(Some(ROTATED_KID), "ozonofk-mcp", "admin")))
            .await
            .unwrap()
            .actor_id,
        "admin"
    );

    assert!(previous.upgrade().is_none());
    assert!(requests.recv_timeout(Duration::from_secs(1)).is_ok());
    assert!(requests.recv_timeout(Duration::from_secs(1)).is_ok());
    assert!(requests.try_recv().is_err());
}
