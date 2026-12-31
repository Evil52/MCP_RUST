use super::*;

#[tokio::test]
async fn logical_deadline_covers_pacing_and_token_invalidation_is_generation_safe() {
    let client = PerformanceClient::new_for_test(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_millis(20),
        credentials(),
    );
    let state = client.accounts.get(&StoreId::from("shop")).unwrap();
    state.token.lock().await.cached = Some(CachedToken {
        value: Arc::new(SecretToken::synthetic("new-token")),
        refresh_at: Instant::now() + Duration::from_secs(60),
    });
    client.invalidate_token_if_current(state, "old-token").await;
    assert_eq!(
        state
            .token
            .lock()
            .await
            .cached
            .as_ref()
            .map(|token| token.value.as_str()),
        Some("new-token")
    );

    *state.pacing.next_allowed.lock().await = Instant::now() + Duration::from_secs(1);
    assert_eq!(
        client
            .campaigns(&StoreId::from("shop"), campaigns_query())
            .await
            .expect_err("logical deadline must include pacing")
            .kind(),
        PerformanceErrorKind::Timeout
    );

    client.invalidate_token_if_current(state, "new-token").await;
    assert!(state.token.lock().await.cached.is_none());
}

#[tokio::test]
async fn pacing_waiters_across_accounts_do_not_hold_network_permits() {
    let noisy_stores = ["noisy-a", "noisy-b", "noisy-c", "noisy-d"];
    let client = PerformanceClient::build(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_secs(3),
        Duration::from_secs(1),
        credentials_for(&["noisy-a", "noisy-b", "noisy-c", "noisy-d", "quiet"]),
        "mcp-ozon-test",
        None,
        None,
    )
    .unwrap();
    let noisy_states = noisy_stores
        .iter()
        .map(|store| Arc::clone(client.accounts.get(&StoreId::from(*store)).unwrap()))
        .collect::<Vec<_>>();
    let pacing_gates = [
        noisy_states[0].pacing.next_allowed.lock().await,
        noisy_states[1].pacing.next_allowed.lock().await,
        noisy_states[2].pacing.next_allowed.lock().await,
        noisy_states[3].pacing.next_allowed.lock().await,
    ];
    let query = vec![("page", "1".to_owned())];
    let route = Route::new(Method::GET, CAMPAIGNS_PATH).unwrap();
    let mut attempts = Vec::with_capacity(MAX_GLOBAL_IN_FLIGHT);
    for state in &noisy_states {
        for _ in 0..MAX_IN_FLIGHT_PER_CLIENT {
            attempts.push(Box::pin(client.request_attempt(
                state,
                &route,
                &query,
                None,
                "cached-token",
            )));
        }
    }
    assert_eq!(attempts.len(), MAX_GLOBAL_IN_FLIGHT);

    // Poll every request exactly to its blocked pacing lock. This avoids
    // scheduler- or wall-clock-dependent assertions about spawned tasks.
    let mut context = Context::from_waker(Waker::noop());
    for attempt in &mut attempts {
        assert!(matches!(attempt.as_mut().poll(&mut context), Poll::Pending));
    }

    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT
    );
    for state in &noisy_states {
        assert_eq!(
            state.in_flight.available_permits(),
            MAX_IN_FLIGHT_PER_CLIENT
        );
    }
    let quiet = client.accounts.get(&StoreId::from("quiet")).unwrap();
    let quiet_permits = client
        .try_request_permits(quiet, CAMPAIGNS_PATH)
        .expect("an unrelated ready account must retain network capacity");
    drop(quiet_permits);
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT
    );

    drop(attempts);
    drop(pacing_gates);
}

#[tokio::test]
async fn pacing_race_loser_releases_all_network_permits_before_waiting_again() {
    let client = PerformanceClient::new_for_test(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_secs(3),
        credentials(),
    );
    let state = Arc::clone(client.accounts.get(&StoreId::from("shop")).unwrap());
    let query = Vec::new();

    // Hold the pacing mutex while both futures queue in a known FIFO order:
    // the request first performs its readiness check, then the competing
    // claimant takes the slot before that request can claim it itself.
    let pacing_gate = state.pacing.next_allowed.lock().await;
    let route = Route::new(Method::GET, DAILY_STATS_PATH).unwrap();
    let mut request =
        Box::pin(client.request_attempt(&state, &route, &query, None, "cached-token"));
    let mut winning_claim = Box::pin(state.try_claim_request_slot(Duration::from_secs(60)));
    let mut context = Context::from_waker(Waker::noop());

    assert!(matches!(request.as_mut().poll(&mut context), Poll::Pending));
    assert!(matches!(
        winning_claim.as_mut().poll(&mut context),
        Poll::Pending
    ));
    drop(pacing_gate);

    // The request completes the readiness check and acquires all three
    // business permits, but its claim queues behind the competing future.
    assert!(matches!(request.as_mut().poll(&mut context), Poll::Pending));
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT - 1
    );
    assert_eq!(
        state.in_flight.available_permits(),
        MAX_IN_FLIGHT_PER_CLIENT - 1
    );
    assert_eq!(state.statistics_in_flight.available_permits(), 0);

    assert!(matches!(
        winning_claim.as_mut().poll(&mut context),
        Poll::Ready(true)
    ));
    assert!(matches!(request.as_mut().poll(&mut context), Poll::Pending));

    // Losing the pacing race must return every permit before the request
    // loops back into its 60-second pacing wait.
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT
    );
    assert_eq!(
        state.in_flight.available_permits(),
        MAX_IN_FLIGHT_PER_CLIENT
    );
    assert_eq!(state.statistics_in_flight.available_permits(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oauth_refresh_after_401_releases_all_business_permits() {
    fn read_request(stream: &mut std::net::TcpStream) -> String {
        let mut buffer = [0_u8; 4096];
        let read = stream.read(&mut buffer).unwrap();
        String::from_utf8_lossy(&buffer[..read]).into_owned()
    }

    fn write_json(stream: &mut std::net::TcpStream, status: u16, body: &str) {
        write!(
            stream,
            "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (refresh_started_tx, refresh_started_rx) = tokio::sync::oneshot::channel();
    let (release_refresh_tx, release_refresh_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut first_request, _) = listener.accept().unwrap();
        assert!(
            read_request(&mut first_request).starts_with("GET /api/client/statistics/daily/json?")
        );
        write_json(&mut first_request, 401, "{}");

        let (mut refresh_request, _) = listener.accept().unwrap();
        assert!(read_request(&mut refresh_request).starts_with("POST /api/client/token "));
        refresh_started_tx.send(()).unwrap();
        let refresh_response = thread::spawn(move || {
            release_refresh_rx
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            write_json(&mut refresh_request, 200, &token(1_800));
        });

        let (mut quiet_request, _) = listener.accept().unwrap();
        assert!(read_request(&mut quiet_request).starts_with("GET /api/client/campaign?"));
        write_json(&mut quiet_request, 200, r#"{"list":[]}"#);

        let (mut replay_request, _) = listener.accept().unwrap();
        assert!(
            read_request(&mut replay_request).starts_with("GET /api/client/statistics/daily/json?")
        );
        write_json(&mut replay_request, 200, r#"{"rows":[]}"#);
        refresh_response.join().unwrap();
    });

    let client = PerformanceClient::new_for_test(
        format!("http://{address}"),
        Duration::from_secs(3),
        credentials_for(&["noisy", "quiet"]),
    );
    let noisy_store = StoreId::from("noisy");
    let quiet_store = StoreId::from("quiet");
    let noisy_state = cache_access_token(&client, &noisy_store, "stale-token").await;
    cache_access_token(&client, &quiet_store, "quiet-token").await;

    let noisy_client = client.clone();
    let noisy_task = tokio::spawn(async move {
        noisy_client
            .daily_statistics(&noisy_store, statistics_query())
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), refresh_started_rx)
        .await
        .expect("the refresh request must start")
        .expect("the server must signal refresh start");

    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT
    );
    assert_eq!(
        noisy_state.in_flight.available_permits(),
        MAX_IN_FLIGHT_PER_CLIENT
    );
    assert_eq!(noisy_state.statistics_in_flight.available_permits(), 1);
    let quiet_result = tokio::time::timeout(
        Duration::from_secs(1),
        client.campaigns(&quiet_store, campaigns_query()),
    )
    .await
    .expect("an unrelated account must not wait for OAuth refresh")
    .unwrap();
    assert_eq!(quiet_result, json!({"list": []}));

    release_refresh_tx.send(()).unwrap();
    let noisy_result = tokio::time::timeout(Duration::from_secs(1), noisy_task)
        .await
        .expect("the refreshed request must finish")
        .unwrap()
        .unwrap();
    assert_eq!(noisy_result, json!({"rows": []}));
    server.join().unwrap();
}
