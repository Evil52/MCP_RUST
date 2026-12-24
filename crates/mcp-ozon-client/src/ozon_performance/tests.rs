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
        value: value.to_owned(),
        refresh_at: Instant::now() + Duration::from_secs(60),
    });
    state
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
