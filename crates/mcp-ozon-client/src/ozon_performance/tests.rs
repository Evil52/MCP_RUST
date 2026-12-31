mod contracts;
mod errors;
mod pacing;
mod quota;
mod reliability;
use super::*;
use crate::test_support::mock_http;
use std::{
    collections::BTreeMap,
    future::Future,
    io::{Read, Write},
    net::TcpListener,
    sync::mpsc,
    task::{Context, Poll, Waker},
    thread,
};

#[tokio::test]
async fn https_only_performance_requests() {
    let client = PerformanceClient::new_oauth(Duration::from_secs(2), BTreeMap::new()).unwrap();
    crate::assert_https_only(&client.http, Method::GET, CAMPAIGNS_PATH).await;
}

#[tokio::test]
async fn https_only_performance_token_exchange() {
    let client = PerformanceClient::new(Duration::from_secs(2), credentials()).unwrap();
    crate::assert_https_only(&client.http, Method::POST, TOKEN_PATH).await;
}

fn credentials() -> BTreeMap<StoreId, PerformanceCredentials> {
    BTreeMap::from([(
        StoreId::from("shop"),
        PerformanceCredentials {
            client_id: "performance-client".to_owned(),
            client_secret: "performance-secret".to_owned(),
        },
    )])
}

fn credentials_for(stores: &[&str]) -> BTreeMap<StoreId, PerformanceCredentials> {
    stores
        .iter()
        .enumerate()
        .map(|(index, store)| {
            (
                StoreId::from(*store),
                PerformanceCredentials {
                    client_id: format!("performance-client-{index}"),
                    client_secret: format!("performance-secret-{index}"),
                },
            )
        })
        .collect()
}

async fn cache_access_token(
    client: &PerformanceClient,
    store: &StoreId,
    value: &str,
) -> Arc<AccountState> {
    let state = Arc::clone(client.accounts.get(store).unwrap());
    state.token.lock().await.cached = Some(CachedToken {
        value: Arc::new(SecretToken::synthetic(value)),
        refresh_at: Instant::now() + Duration::from_secs(60),
    });
    state
}

#[tokio::test]
async fn ownership_performance_readers_share_the_cached_token() {
    let client = PerformanceClient::new(Duration::from_secs(3), credentials()).unwrap();
    let account =
        cache_access_token(&client, &StoreId::from("shop"), "test-synthetic-bearer").await;
    let first = client.access_token(&account).await.unwrap();
    let second = client.access_token(&account).await.unwrap();
    assert!(
        std::ptr::eq(first.as_str(), second.as_str()),
        "cached token bytes must be shared between active requests"
    );
    let weak = Arc::downgrade(&first);
    client
        .invalidate_token_if_current(&account, first.as_str())
        .await;
    drop(first);
    assert!(weak.upgrade().is_some());
    drop(second);
    assert!(weak.upgrade().is_none());
}

#[test]
fn ownership_performance_credentials_move_into_wiping_storage() {
    fn must_wipe_on_drop(_: &impl zeroize::ZeroizeOnDrop) {}

    let input = credentials();
    let store = StoreId::from("shop");
    let original = &input[&store];
    let id = original.client_id.as_ptr();
    let secret = original.client_secret.as_ptr();
    let client = PerformanceClient::new(Duration::from_secs(3), input).unwrap();
    let stored = &client.accounts[&store].credentials;
    must_wipe_on_drop(&stored.client_id);
    must_wipe_on_drop(&stored.client_secret);
    assert_eq!(stored.client_id.as_ptr(), id);
    assert_eq!(stored.client_secret.as_ptr(), secret);
    let debug = format!("{stored:?}");
    assert!(!debug.contains("performance-secret"));
    assert!(!debug.contains("performance-client"));
}

#[tokio::test]
async fn ownership_expired_token_is_released_even_when_refresh_is_deferred() {
    let client = PerformanceClient::new(Duration::from_secs(3), credentials()).unwrap();
    let account = &client.accounts[&StoreId::from("shop")];
    let value = Arc::new(SecretToken::synthetic("expired-bearer"));
    let weak = Arc::downgrade(&value);
    *account.token.lock().await = TokenSlot {
        cached: Some(CachedToken {
            value,
            refresh_at: Instant::now(),
        }),
        cooldown: Some(TokenCooldown {
            until: Instant::now() + Duration::from_secs(60),
            previous: PerformanceErrorKind::Timeout.code(),
        }),
    };
    assert!(matches!(
        client.access_token(account).await,
        Err(PerformanceError::TokenUnavailable { .. })
    ));
    assert!(
        weak.upgrade().is_none(),
        "expired bearer retained during cooldown"
    );
}

fn token(expires_in: u64) -> String {
    json!({
        "access_token": "test-access-token",
        "token_type": "Bearer",
        "expires_in": expires_in,
    })
    .to_string()
}

fn campaigns_query() -> CampaignsQuery {
    CampaignsQuery {
        campaign_ids: vec![11, 22],
        adv_object_type: Some("SKU"),
        state: Some("CAMPAIGN_STATE_RUNNING"),
        page: 2,
        page_size: 10,
    }
}

fn statistics_query() -> StatisticsQuery {
    StatisticsQuery {
        campaign_ids: vec![11, 22],
        date_from: "2026-08-01".to_owned(),
        date_to: "2026-08-09".to_owned(),
    }
}

fn sku_statistics_query() -> SkuStatisticsQuery {
    SkuStatisticsQuery {
        campaign_ids: vec![11, 22],
        date_from: "2026-08-01".to_owned(),
        date_to: "2026-08-09".to_owned(),
    }
}
