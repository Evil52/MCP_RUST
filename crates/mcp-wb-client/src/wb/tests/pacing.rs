use super::*;

#[tokio::test]
async fn same_token_aliases_share_the_exact_same_quota() {
    let accounts = BTreeMap::from([
        (
            "primary".to_owned(),
            WbCredentials {
                token: "shared-token".to_owned(),
            },
        ),
        (
            "alias".to_owned(),
            WbCredentials {
                token: "shared-token".to_owned(),
            },
        ),
        (
            "other".to_owned(),
            WbCredentials {
                token: "other-token".to_owned(),
            },
        ),
    ]);
    let client = WbClient::new_for_test(
        Duration::from_secs(1),
        accounts,
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );
    let primary = client.limiters.get("primary").unwrap();
    let alias = client.limiters.get("alias").unwrap();
    let other = client.limiters.get("other").unwrap();
    assert!(Arc::ptr_eq(primary, alias));
    assert!(!Arc::ptr_eq(primary, other));

    let _all_shared_permits = primary
        .in_flight
        .try_acquire_many(
            u32::try_from(MAX_IN_FLIGHT_REQUESTS_PER_TOKEN)
                .expect("per-token request limit fits u32"),
        )
        .unwrap();
    assert_eq!(
        client.ping("alias").await.unwrap_err().kind(),
        WbErrorKind::Overloaded
    );
}

#[tokio::test]
async fn new_endpoint_quota_gates_are_per_token_shared_and_per_class_separate() {
    let accounts = BTreeMap::from([
        (
            "primary".to_owned(),
            WbCredentials {
                token: "shared-token".to_owned(),
            },
        ),
        (
            "alias".to_owned(),
            WbCredentials {
                token: "shared-token".to_owned(),
            },
        ),
        (
            "other".to_owned(),
            WbCredentials {
                token: "other-token".to_owned(),
            },
        ),
    ]);
    let client = WbClient::new_for_test(
        Duration::from_secs(1),
        accounts,
        "http://127.0.0.1:1",
        "http://127.0.0.1:1",
    );
    let primary = client.limiters.get("primary").unwrap();
    let alias = client.limiters.get("alias").unwrap();
    let other = client.limiters.get("other").unwrap();
    let classes = [
        RequestClass::SearchReport,
        RequestClass::PromotionMinimumBids,
        RequestClass::PromotionRecommendedBids,
        RequestClass::PromotionClusterBids,
    ];

    for (index, selected) in classes.iter().copied().enumerate() {
        for request_class in classes {
            *primary.gate(request_class).next_allowed.lock().await = Instant::now();
        }
        *primary.gate(selected).next_allowed.lock().await = Instant::now() + Duration::from_secs(2);

        assert!(std::ptr::eq(primary.gate(selected), alias.gate(selected)));
        assert!(!std::ptr::eq(primary.gate(selected), other.gate(selected)));
        assert!(alias.ready_in(selected).await > Duration::from_secs(1));
        assert!(other.ready_in(selected).await.is_zero());
        for (other_index, request_class) in classes.iter().copied().enumerate() {
            if other_index != index {
                assert!(
                    alias.ready_in(request_class).await.is_zero(),
                    "{selected:?} must not consume the {request_class:?} gate"
                );
            }
        }
    }
}

#[tokio::test]
async fn global_overload_does_not_burn_a_ready_departure_slot() {
    let (base_url, requests) = mock_http(vec![(200, r#"{"Status":"OK"}"#.to_owned())]);
    let mut policy = ClientPolicy::immediate_single_attempt(Duration::from_millis(250));
    policy.ping_interval = Duration::from_secs(20);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_millis(200),
        credentials(),
        &base_url,
        policy,
    );

    let all_global_permits = client
        .global_in_flight
        .try_acquire_many(
            u32::try_from(MAX_GLOBAL_IN_FLIGHT_REQUESTS).expect("global request limit fits u32"),
        )
        .unwrap();
    assert_eq!(
        client.ping("account").await.unwrap_err().kind(),
        WbErrorKind::Overloaded
    );
    assert!(requests.try_recv().is_err(), "overload must not reach WB");
    drop(all_global_permits);

    let response = tokio::time::timeout(Duration::from_secs(1), client.ping("account"))
        .await
        .expect("the unconsumed departure must remain immediately available")
        .unwrap();
    assert_eq!(response["Status"], "OK");
    assert!(
        requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /ping HTTP/1.1\r\n")
    );
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn token_overload_does_not_burn_a_minute_quota_slot() {
    let (base_url, requests) = mock_http(vec![(200, r#"{"report":[]}"#.to_owned())]);
    let mut policy = ClientPolicy::immediate_single_attempt(Duration::from_millis(250));
    policy.commission_interval = Duration::from_secs(60);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        credentials(),
        &base_url,
        policy,
    );
    let limiter = client.limiters.get("account").unwrap();

    let all_token_permits = limiter
        .in_flight
        .try_acquire_many(
            u32::try_from(MAX_IN_FLIGHT_REQUESTS_PER_TOKEN)
                .expect("per-token request limit fits u32"),
        )
        .unwrap();
    assert_eq!(
        client
            .tariff_commissions("account", None)
            .await
            .unwrap_err()
            .kind(),
        WbErrorKind::Overloaded
    );
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT_REQUESTS,
        "a rejected token permit must release the tentative global permit"
    );
    assert!(requests.try_recv().is_err(), "overload must not reach WB");
    drop(all_token_permits);

    let response = tokio::time::timeout(
        Duration::from_secs(1),
        client.tariff_commissions("account", None),
    )
    .await
    .expect("the unconsumed minute quota must remain immediately available")
    .unwrap();
    assert_eq!(response["report"], json!([]));
    assert!(
        requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /api/v1/tariffs/commission HTTP/1.1\r\n")
    );
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn competing_ready_call_releases_permits_before_waiting_for_the_next_slot() {
    let (base_url, requests) = mock_http(vec![
        (200, r#"{"Status":"OK"}"#.to_owned()),
        (200, r#"{"Status":"OK"}"#.to_owned()),
    ]);
    let mut policy = ClientPolicy::immediate_single_attempt(Duration::from_secs(2));
    policy.ping_interval = Duration::from_millis(500);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(2),
        credentials(),
        &base_url,
        policy,
    );
    let limiter = Arc::clone(client.limiters.get("account").unwrap());

    // Queue both callers behind the same gate. Tokio's FIFO mutex then
    // lets both observe readiness before either can reacquire the gate to
    // claim the departure: the first claim wins and the loser must release
    // both network permits before waiting for the following slot.
    let gate = limiter
        .gate(RequestClass::AnalyticsPing)
        .next_allowed
        .lock()
        .await;
    let mut calls = tokio::task::JoinSet::new();
    {
        let client = client.clone();
        calls.spawn(async move { client.ping("account").await });
    }
    {
        let client = client.clone();
        calls.spawn(async move { client.ping("account").await });
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    drop(gate);

    let first = tokio::time::timeout(Duration::from_secs(1), calls.join_next())
        .await
        .expect("the winning departure must complete promptly")
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first["Status"], "OK");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), calls.join_next())
            .await
            .is_err(),
        "the competing call must wait for the next paced departure"
    );
    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT_REQUESTS
    );
    assert_eq!(
        limiter.in_flight.available_permits(),
        MAX_IN_FLIGHT_REQUESTS_PER_TOKEN
    );
    let second = tokio::time::timeout(Duration::from_secs(1), calls.join_next())
        .await
        .expect("the competing call must resume at the next slot")
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second["Status"], "OK");
    assert!(calls.is_empty());
    for _ in 0..2 {
        assert!(
            requests
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .starts_with("GET /ping HTTP/1.1\r\n")
        );
    }
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn paced_waiters_from_noisy_tokens_do_not_starve_an_unrelated_account() {
    let accounts = BTreeMap::from([
        (
            "noisy-a".to_owned(),
            WbCredentials {
                token: "noisy-token-a".to_owned(),
            },
        ),
        (
            "noisy-b".to_owned(),
            WbCredentials {
                token: "noisy-token-b".to_owned(),
            },
        ),
        (
            "quiet".to_owned(),
            WbCredentials {
                token: "quiet-token".to_owned(),
            },
        ),
    ]);
    let responses =
        vec![(200, r#"{"Status":"OK"}"#.to_owned()); 2 * MAX_IN_FLIGHT_REQUESTS_PER_TOKEN + 1];
    let (base_url, requests) = mock_http(responses);
    let client = WbClient::new_for_test(Duration::from_secs(2), accounts, &base_url, &base_url);
    let first_noisy = Arc::clone(client.limiters.get("noisy-a").unwrap());
    let second_noisy = Arc::clone(client.limiters.get("noisy-b").unwrap());

    // Holding both departure gates deterministically leaves all noisy
    // requests waiting in pacing. Four calls per token used to acquire all
    // eight global permits before reaching these locks.
    let first_gate = first_noisy.analytics_ping.next_allowed.lock().await;
    let second_gate = second_noisy.analytics_ping.next_allowed.lock().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(
        2 * MAX_IN_FLIGHT_REQUESTS_PER_TOKEN + 1,
    ));
    let mut noisy_requests = Vec::new();
    for account in ["noisy-a", "noisy-b"] {
        for _ in 0..MAX_IN_FLIGHT_REQUESTS_PER_TOKEN {
            let client = client.clone();
            let barrier = Arc::clone(&barrier);
            noisy_requests.push(tokio::spawn(async move {
                barrier.wait().await;
                client.ping(account).await
            }));
        }
    }
    barrier.wait().await;
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }

    assert_eq!(
        client.global_in_flight.available_permits(),
        MAX_GLOBAL_IN_FLIGHT_REQUESTS,
        "pacing waiters must not reserve the shared network budget"
    );
    assert_eq!(
        first_noisy.in_flight.available_permits(),
        MAX_IN_FLIGHT_REQUESTS_PER_TOKEN
    );
    assert_eq!(
        second_noisy.in_flight.available_permits(),
        MAX_IN_FLIGHT_REQUESTS_PER_TOKEN
    );
    let quiet = tokio::time::timeout(Duration::from_secs(1), client.ping("quiet"))
        .await
        .expect("an unrelated token must not wait behind noisy pacing queues")
        .expect("the unrelated request must have a network permit");
    assert_eq!(quiet["Status"], "OK");
    assert!(
        requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with("GET /ping HTTP/1.1\r\n")
    );

    drop((first_gate, second_gate));
    for request in noisy_requests {
        assert_eq!(request.await.unwrap().unwrap()["Status"], "OK");
        assert!(
            requests
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .starts_with("GET /ping HTTP/1.1\r\n")
        );
    }
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn retry_backoff_releases_global_and_token_network_permits() {
    let (base_url, requests, task) = raw_http(vec![
        raw_response(
            503,
            "x-request-id: retrying\r\n",
            br#"{"error":"temporary"}"#,
        ),
        raw_response(200, "", br#"{"Status":"QUIET"}"#),
        raw_response(200, "", br#"{"Status":"RETRIED"}"#),
    ]);
    let accounts = BTreeMap::from([
        (
            "noisy".to_owned(),
            WbCredentials {
                token: "noisy-token".to_owned(),
            },
        ),
        (
            "quiet".to_owned(),
            WbCredentials {
                token: "quiet-token".to_owned(),
            },
        ),
    ]);
    let mut policy = retrying_policy(Duration::from_secs(2));
    policy.base_retry_delay = Duration::from_millis(400);
    let client =
        WbClient::new_for_test_with_policy(Duration::from_secs(1), accounts, &base_url, policy);
    let noisy_limiter = Arc::clone(client.limiters.get("noisy").unwrap());
    let noisy_client = client.clone();
    let noisy = tokio::spawn(async move { noisy_client.ping("noisy").await });

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if requests.try_recv().is_ok() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first retryable request must reach the mock");
    tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            if client.global_in_flight.available_permits() == MAX_GLOBAL_IN_FLIGHT_REQUESTS
                && noisy_limiter.in_flight.available_permits() == MAX_IN_FLIGHT_REQUESTS_PER_TOKEN
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry backoff must not retain network permits");

    assert_eq!(client.ping("quiet").await.unwrap()["Status"], "QUIET");
    assert_eq!(noisy.await.unwrap().unwrap()["Status"], "RETRIED");
    for _ in 0..2 {
        requests.recv_timeout(Duration::from_secs(1)).unwrap();
    }
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn vendor_retry_after_extends_only_the_shared_token_class_gate() {
    let (base_url, requests, task) = raw_http(vec![
        raw_response(503, "Retry-After: 1\r\n", br#"{"error":"temporary"}"#),
        raw_response(200, "", br#"{"Status":"QUIET"}"#),
        raw_response(200, "", br#"{"Status":"SAME"}"#),
        raw_response(200, "", br#"{"Status":"SAME"}"#),
    ]);
    let accounts = BTreeMap::from([
        (
            "same".to_owned(),
            WbCredentials {
                token: "shared-token".to_owned(),
            },
        ),
        (
            "other".to_owned(),
            WbCredentials {
                token: "other-token".to_owned(),
            },
        ),
    ]);
    let client = WbClient::new_for_test_with_policy(
        Duration::from_secs(1),
        accounts,
        &base_url,
        retrying_policy(Duration::from_secs(3)),
    );
    let same_limiter = Arc::clone(client.limiters.get("same").unwrap());
    let first_client = client.clone();
    let first = tokio::spawn(async move { first_client.ping("same").await });

    let first_request = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let Ok(request) = requests.try_recv() {
                break request;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first same-token request must reach the mock");
    assert!(first_request.starts_with(b"GET /ping HTTP/1.1\r\n"));
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let remaining = same_limiter
                .analytics_ping
                .next_allowed
                .lock()
                .await
                .saturating_duration_since(Instant::now());
            if remaining > Duration::from_millis(500) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the Retry-After cooldown must reach the shared gate");

    let sibling_client = client.clone();
    let mut sibling = tokio::spawn(async move { sibling_client.ping("same").await });
    let quiet = tokio::time::timeout(Duration::from_millis(300), client.ping("other"))
        .await
        .expect("an unrelated token must not inherit the cooldown")
        .unwrap();
    assert_eq!(quiet["Status"], "QUIET");
    assert!(
        requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with(b"GET /ping HTTP/1.1\r\n")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut sibling)
            .await
            .is_err(),
        "a same-token sibling must remain behind Retry-After"
    );
    assert!(requests.try_recv().is_err());

    assert_eq!(first.await.unwrap().unwrap()["Status"], "SAME");
    assert_eq!(sibling.await.unwrap().unwrap()["Status"], "SAME");
    for _ in 0..2 {
        assert!(
            requests
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .starts_with(b"GET /ping HTTP/1.1\r\n")
        );
    }
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn final_attempt_retry_after_still_extends_the_shared_token_gate() {
    let (base_url, requests, task) = raw_http(vec![
        raw_response(429, "Retry-After: 1\r\n", br#"{"error":"limited"}"#),
        raw_response(200, "", br#"{"Status":"QUIET"}"#),
        raw_response(200, "", br#"{"Status":"SAME"}"#),
    ]);
    let accounts = BTreeMap::from([
        (
            "same".to_owned(),
            WbCredentials {
                token: "shared-token".to_owned(),
            },
        ),
        (
            "other".to_owned(),
            WbCredentials {
                token: "other-token".to_owned(),
            },
        ),
    ]);
    let mut policy = retrying_policy(Duration::from_secs(3));
    policy.max_attempts = 1;
    let client =
        WbClient::new_for_test_with_policy(Duration::from_secs(1), accounts, &base_url, policy);

    assert!(matches!(
        client.ping("same").await,
        Err(WbError::RateLimited {
            retry_after: Some(delay),
            ..
        }) if delay == Duration::from_secs(1)
    ));
    assert!(
        requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with(b"GET /ping HTTP/1.1\r\n")
    );

    let sibling_client = client.clone();
    let mut sibling = tokio::spawn(async move { sibling_client.ping("same").await });
    let quiet = tokio::time::timeout(Duration::from_millis(300), client.ping("other"))
        .await
        .expect("an unrelated token must not inherit the final-attempt cooldown")
        .unwrap();
    assert_eq!(quiet["Status"], "QUIET");
    assert!(
        requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with(b"GET /ping HTTP/1.1\r\n")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut sibling)
            .await
            .is_err(),
        "a same-token sibling must honor Retry-After after the final attempt"
    );

    assert_eq!(sibling.await.unwrap().unwrap()["Status"], "SAME");
    assert!(
        requests
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .starts_with(b"GET /ping HTTP/1.1\r\n")
    );
    assert!(requests.try_recv().is_err());
    task.join().unwrap();
}

#[tokio::test]
async fn global_concurrency_fails_fast_across_distinct_accounts() {
    let accounts = (0..=MAX_GLOBAL_IN_FLIGHT_REQUESTS)
        .map(|index| {
            (
                format!("account-{index}"),
                WbCredentials {
                    token: format!("token-{index}"),
                },
            )
        })
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (release_sender, release_receiver) = mpsc::channel();
    let task = thread::spawn(move || {
        let mut streams = Vec::new();
        for _ in 0..MAX_GLOBAL_IN_FLIGHT_REQUESTS {
            streams.push(listener.accept().unwrap().0);
        }
        release_receiver.recv().unwrap();
        for mut stream in streams {
            let mut buffer = [0_u8; 4_096];
            let _ = stream.read(&mut buffer);
            let _ = stream.write_all(&raw_response(200, "", br#"{"Status":"OK"}"#));
        }
    });
    let client = WbClient::new_for_test(
        Duration::from_secs(3),
        accounts,
        &format!("http://{address}"),
        &format!("http://{address}"),
    );
    let mut pending = Vec::new();
    for index in 0..MAX_GLOBAL_IN_FLIGHT_REQUESTS {
        let client = client.clone();
        pending.push(tokio::spawn(async move {
            client.ping(&format!("account-{index}")).await
        }));
    }
    for _ in 0..1_000 {
        if client.global_in_flight.available_permits() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(client.global_in_flight.available_permits(), 0);
    assert_eq!(
        client
            .ping(&format!("account-{MAX_GLOBAL_IN_FLIGHT_REQUESTS}"))
            .await
            .unwrap_err()
            .kind(),
        WbErrorKind::Overloaded
    );
    release_sender.send(()).unwrap();
    for request in pending {
        assert_eq!(request.await.unwrap().unwrap()["Status"], "OK");
    }
    task.join().unwrap();
}
