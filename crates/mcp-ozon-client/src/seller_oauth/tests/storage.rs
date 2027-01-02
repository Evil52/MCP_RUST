use std::{
    sync::mpsc,
    thread::{self, ThreadId},
};

use super::*;

struct BarrierStore {
    memory: Memory,
    started: tokio::sync::mpsc::UnboundedSender<(&'static str, ThreadId)>,
    proceed: Mutex<mpsc::Receiver<()>>,
}

impl BarrierStore {
    fn wait(&self, operation: &'static str) -> Result<(), OAuthError> {
        self.started
            .send((operation, thread::current().id()))
            .unwrap();
        self.proceed
            .lock()
            .unwrap()
            .recv_timeout(TIMEOUT)
            .map_err(|_| OAuthError::Storage)
    }
}

impl TokenStore for BarrierStore {
    fn load(&self, key: &str) -> Result<Option<String>, OAuthError> {
        self.wait("load")?;
        self.memory.load(key)
    }

    fn save(&self, key: &str, value: Option<&str>) -> Result<(), OAuthError> {
        self.wait(if value.is_some() { "save" } else { "retire" })?;
        self.memory.save(key, value)
    }
}

#[tokio::test]
async fn seller_token_storage_does_not_block_request_processing() {
    let (url, token_requests) = mock_http(vec![success(1), success(2)]);
    let (origin, api_requests) = mock_http(vec![(401, "{}".into()), (200, "{}".into())]);
    let (tx, mut operations) = tokio::sync::mpsc::unbounded_channel();
    let (allow, proceed) = mpsc::channel();
    let storage = Arc::new(BarrierStore {
        memory: Memory::default(),
        started: tx,
        proceed: Mutex::new(proceed),
    });
    let grant = app(&url).grant("a", store(), "123", storage).unwrap();
    let client = OzonClient::oauth_at(
        Origin::fixture(&origin).unwrap(),
        TIMEOUT,
        BTreeMap::from([(store(), grant.clone())]),
    )
    .unwrap();
    let runtime_thread = thread::current().id();
    let job = tokio::spawn(async move {
        grant.exchange(&state(&grant), "code").await.unwrap();
        assert!(matches!(
            client.post(&store(), "/v3/product/list", json!({})).await,
            Err(OzonError::Unauthorized { .. })
        ));
        client
            .post(&store(), "/v3/product/list", json!({}))
            .await
            .unwrap();
        grant.revoke().await.unwrap();
    });
    // The test runtime has a single async thread. It must remain available to
    // release every blocked load, invalidation, rotation and revoke.
    for expected in [
        "save", "load", "load", "save", "load", "retire", "save", "retire",
    ] {
        let (operation, worker) = tokio::time::timeout(TIMEOUT, operations.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(operation, expected);
        assert_ne!(
            worker, runtime_thread,
            "{operation} blocked the only Tokio worker"
        );
        allow.send(()).unwrap();
    }
    job.await.unwrap();
    assert_eq!(token_requests.try_iter().count(), 2);
    assert_eq!(api_requests.try_iter().count(), 2);
    assert_eq!(operations.recv().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_exchange_keeps_revocation_queued_until_storage_finishes() {
    let (url, requests) = mock_http(vec![success(1)]);
    let (tx, mut operations) = tokio::sync::mpsc::unbounded_channel();
    let (allow, proceed) = mpsc::channel();
    let storage = Arc::new(BarrierStore {
        memory: Memory::default(),
        started: tx,
        proceed: Mutex::new(proceed),
    });
    let grant = app(&url)
        .grant(
            "a",
            store(),
            "123",
            Arc::clone(&storage) as Arc<dyn TokenStore>,
        )
        .unwrap();
    let caller = grant.clone();
    let pending = tokio::spawn(async move { caller.exchange(&state(&caller), "code").await });
    let (operation, _) = tokio::time::timeout(TIMEOUT, operations.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation, "save");
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());

    let started = std::time::Instant::now();
    let mut revoke = Box::pin(grant.revoke());
    // Simulate a 200 ms fsync after the caller was cancelled. A late save
    // must not restore a grant after a concurrent revoke has completed.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut revoke)
            .await
            .is_err()
    );
    assert!(operations.try_recv().is_err());
    allow.send(()).unwrap();
    let (outcome, ()) = tokio::time::timeout(TIMEOUT, async {
        tokio::join!(revoke, async {
            let (operation, _) = operations.recv().await.unwrap();
            assert_eq!(operation, "retire");
            allow.send(()).unwrap();
        })
    })
    .await
    .unwrap();
    outcome.unwrap();
    eprintln!(
        "revocation latency including 200 ms storage barrier: {:?}",
        started.elapsed()
    );
    assert_eq!(requests.try_iter().count(), 1);
    assert!(storage.memory.0.lock().unwrap().is_empty());
    let owner = Arc::downgrade(&storage);
    drop(storage);
    drop(grant);
    assert!(owner.upgrade().is_none());
}
