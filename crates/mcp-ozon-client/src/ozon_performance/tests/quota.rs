use super::*;

#[tokio::test]
async fn unavailable_shared_quota_blocks_oauth_and_cached_token_api_transport() {
    for cached_token in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let client = PerformanceClient::new_for_test(
            format!("http://{}", listener.local_addr().unwrap()),
            Duration::from_secs(1),
            credentials(),
        )
        .with_shared_quota(SharedQuota::from_database_url("invalid-quota-url"));
        if cached_token {
            client.accounts[&StoreId::from("shop")]
                .token
                .lock()
                .await
                .cached = Some(CachedToken {
                value: Arc::new(SecretToken::synthetic("test-token")),
                refresh_at: Instant::now() + Duration::from_secs(60),
            });
        }
        let error = client
            .get(&StoreId::from("shop"), CAMPAIGNS_PATH, Vec::new())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PerformanceError::SharedQuota(QuotaError::Unavailable)
        ));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[tokio::test(start_paused = true)]
async fn shared_pacer_orders_reads_around_an_exclusive_write_boundary() {
    let pacer = PerformanceRequestPacer::new();
    let reader = PerformanceClient::new_with_https_proxy_and_pacer(
        Duration::from_secs(2),
        credentials(),
        "http://127.0.0.1:3128",
        &pacer,
    )
    .unwrap();
    assert!(Arc::ptr_eq(
        &reader.accounts[&StoreId::from("shop")].pacing.next_allowed,
        &pacer.next_allowed
    ));
    assert!(
        PerformanceClient::new_with_https_proxy_and_pacer(
            Duration::from_secs(2),
            credentials(),
            "http://[invalid",
            &pacer
        )
        .is_err()
    );
    assert!(pacer.try_claim_request_slot(Duration::from_secs(10)).await);

    let writer_pacer = pacer.clone();
    let mut writer = tokio::spawn(async move { writer_pacer.reserve_write().await });
    tokio::task::yield_now().await;
    assert!(
        !writer.is_finished(),
        "a write must wait for the preceding read start interval"
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    let mut write_guard = (&mut writer).await.unwrap();
    drop(writer);
    write_guard.mark_request_started(Duration::from_secs(5));

    let reader_pacer = pacer.clone();
    let reader = tokio::spawn(async move {
        reader_pacer.wait_until_ready().await;
        reader_pacer
            .try_claim_request_slot(Duration::from_secs(1))
            .await
    });
    tokio::task::yield_now().await;
    assert!(
        !reader.is_finished(),
        "a read must not cross an active write marker-to-result boundary"
    );

    drop(write_guard);
    tokio::task::yield_now().await;
    assert!(
        !reader.is_finished(),
        "the write request-start interval remains active after its result"
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(reader.await.unwrap());
}

#[tokio::test]
async fn refused_performance_budget_leaves_the_local_pacer_ready() {
    use mcp_transport::meter::{Admission, Budget};
    struct Closed;
    impl Admission for Closed {
        fn admit(&self, _: &str, _: &str, _: &str) -> bool {
            false
        }
    }
    let mut client = PerformanceClient::new_for_test(
        "http://127.0.0.1:1",
        Duration::from_secs(2),
        credentials(),
    )
    .with_budget(Budget::new(Arc::new(Closed)));
    client.interval = Duration::from_secs(60);
    let state = &client.accounts[&StoreId::from("shop")];
    let route = Route::new(Method::GET, CAMPAIGNS_PATH).unwrap();
    let result = client
        .request_attempt(state, &route, &[], None, "cached")
        .await;
    assert!(matches!(result, Err(PerformanceError::BudgetDenied)));
    assert!(state.try_claim_request_slot(Duration::from_secs(1)).await);
}

#[tokio::test]
async fn late_429_during_reservation_does_not_bill_a_refused_request() {
    check_late_429(None).await;
}

#[tokio::test]
#[ignore = "requires isolated position PostgreSQL"]
async fn late_429_during_shared_reservation_does_not_bill_a_refused_request() {
    let db = std::env::var("POSITION_REPOSITORY_TEST_COLLECTOR_URL").unwrap();
    check_late_429(Some(SharedQuota::from_database_url(&db))).await;
}

async fn check_late_429(quota: Option<SharedQuota>) {
    use mcp_transport::meter::{Admission, Budget};
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };
    use tokio::sync::Notify;
    struct Probe {
        calls: AtomicUsize,
        reservations: AtomicUsize,
        hits: AtomicUsize,
        first_http: Notify,
        second_admit: Notify,
        allow_write: Mutex<mpsc::Receiver<()>>,
        reversing: Notify,
        allow_reversal: Mutex<mpsc::Receiver<()>>,
    }
    impl Admission for Probe {
        fn prepare(
            self: Arc<Self>,
            market: &'static str,
            account: Box<str>,
            endpoint: &'static str,
        ) -> Option<mcp_transport::meter::Reservation> {
            self.admit(market, &account, endpoint).then(|| {
                mcp_transport::meter::Reservation::reversible(move || {
                    self.reversing.notify_one();
                    self.allow_reversal
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(8))
                        .unwrap();
                    self.reservations.fetch_sub(1, SeqCst);
                    true
                })
            })
        }

        fn admit(&self, market: &str, _: &str, _: &str) -> bool {
            assert_eq!(market, "performance");
            if self.calls.fetch_add(1, SeqCst) == 1 {
                self.second_admit.notify_one();
                self.allow_write
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(8))
                    .unwrap();
            }
            self.reservations.fetch_add(1, SeqCst);
            true
        }
    }
    async fn serve(
        axum::extract::State(p): axum::extract::State<Arc<Probe>>,
    ) -> impl axum::response::IntoResponse {
        if p.hits.fetch_add(1, SeqCst) == 0 {
            p.first_http.notify_one();
            p.second_admit.notified().await;
        }
        (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", "45")],
            "{}",
        )
    }
    let local = quota.is_none();
    let (release, rx) = mpsc::channel();
    let (resume, reversal) = mpsc::channel();
    let probe = Arc::new(Probe {
        calls: AtomicUsize::new(0),
        reservations: AtomicUsize::new(0),
        hits: AtomicUsize::new(0),
        first_http: Notify::new(),
        second_admit: Notify::new(),
        allow_write: Mutex::new(rx),
        reversing: Notify::new(),
        allow_reversal: Mutex::new(reversal),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new()
        .fallback(serve)
        .with_state(Arc::clone(&probe));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut credentials = credentials();
    credentials.values_mut().next().unwrap().client_id = "late-429-fixture".into();
    let mut client = PerformanceClient::new_for_test(url, Duration::from_secs(10), credentials)
        .with_budget(Budget::new(Arc::clone(&probe) as Arc<dyn Admission>));
    if let Some(quota) = quota {
        client = client.with_shared_quota(quota);
    }
    client.interval = MIN_REQUEST_INTERVAL;
    let store = StoreId::from("shop");
    client.accounts[&store].token.lock().await.cached = Some(CachedToken {
        value: Arc::new(SecretToken::synthetic("fixture")),
        refresh_at: Instant::now() + Duration::from_secs(60),
    });
    let scenario = async {
        tokio::join!(
            async {
                // Both the local and shared cooldowns must be published even
                // though the sibling has not finished its blocking write.
                let first = client.limits(&store).await;
                release.send(()).unwrap();
                first
            },
            async {
                probe.first_http.notified().await;
                client.limits(&store).await
            },
            async {
                probe.reversing.notified().await;
                // A definite local veto releases the account and network
                // capacity before waiting for a slow compensating write.
                let state = &client.accounts[&store];
                let available = (
                    client.global_in_flight.available_permits(),
                    state.in_flight.available_permits(),
                );
                let released = !local
                    || tokio::time::timeout(Duration::from_secs(1), state.pacing.reserve_write())
                        .await
                        .is_ok();
                resume.send(()).unwrap();
                if local {
                    assert_eq!(available, (MAX_GLOBAL_IN_FLIGHT, MAX_IN_FLIGHT_PER_CLIENT));
                    assert!(
                        released,
                        "a refused read must not hold the departure slot during reversal"
                    );
                }
            },
        )
    };
    let (a, b, ()) = tokio::time::timeout(Duration::from_secs(14), scenario)
        .await
        .unwrap();
    server.abort();
    let _ = server.await;
    let requests = probe.hits.load(SeqCst);
    let reserved = probe.reservations.load(SeqCst);
    assert!(matches!(a, Err(PerformanceError::RateLimited { .. })));
    assert!(matches!(b, Err(PerformanceError::RateLimited { .. })));
    assert_eq!(requests, 1);
    assert_eq!(
        reserved, requests,
        "expected no reservation for definite local pre-send refusal"
    );
}
