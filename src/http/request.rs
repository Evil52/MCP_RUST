//! Bounded request bodies and admission for responses that retain a stream.

use std::{sync::Arc, time::Duration};

use super::{
    McpHttpLimits, Method, OwnedSemaphorePermit, Request, Response, Semaphore,
    buffer_mcp_post_body, capacity_exhausted_response,
};

// Absorb short bursts for established sessions only. New handshakes
// fail fast. The listener already bounds the number of unbuffered waiters.
const SESSION_ADMISSION_WAIT: Duration = Duration::from_millis(150);

async fn wait_for_slot(permits: &Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    tokio::time::timeout(SESSION_ADMISSION_WAIT, Arc::clone(permits).acquire_owned())
        .await
        .ok()?
        .ok()
}

pub(super) async fn enter(
    limits: &McpHttpLimits,
    established: bool,
) -> Option<OwnedSemaphorePermit> {
    let permits = &limits.request_permits;
    match Arc::clone(permits).try_acquire_owned() {
        Ok(permit) => Some(permit),
        Err(_) if established => wait_for_slot(permits).await,
        Err(_) => None,
    }
}

// A waiting response must not block cancellation or DELETE. Charge bodies
// in 4 KiB units, up to one additional 256 KiB payload across the whole queue.
const WAIT_UNIT_BYTES: usize = 4096;
pub(super) const WAIT_UNITS: usize = super::MCP_REQUEST_BODY_LIMIT_BYTES / WAIT_UNIT_BYTES;

async fn enter_response(
    limits: &McpHttpLimits,
    established: bool,
    ingress: OwnedSemaphorePermit,
    bytes: u64,
) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
    if let Some(permit) = limits.try_enter_post_response() {
        return Some((ingress, permit));
    }
    if !established {
        return None;
    }
    let units = u32::try_from(bytes.div_ceil(WAIT_UNIT_BYTES as u64).max(1)).ok()?;
    let _waiting = limits.post_response_waiters.try_acquire_many(units).ok()?;
    drop(ingress);
    // Re-enter ingress only after a response slot is available. Both waits
    // share one deadline and cancellation drops every acquired permit.
    tokio::time::timeout(SESSION_ADMISSION_WAIT, async {
        let response = Arc::clone(&limits.post_response_permits)
            .acquire_owned()
            .await
            .ok()?;
        let ingress = Arc::clone(&limits.request_permits)
            .acquire_owned()
            .await
            .ok()?;
        Some((ingress, response))
    })
    .await
    .ok()?
}

pub(super) async fn prepare_body(
    limits: &McpHttpLimits,
    request: Request,
    established: bool,
    ingress: OwnedSemaphorePermit,
) -> Result<(Request, OwnedSemaphorePermit, Option<OwnedSemaphorePermit>), Box<Response>> {
    use super::HttpBody as _;

    if request.method() != Method::POST {
        return Ok((request, ingress, None));
    }
    let (request, needs_response) = buffer_mcp_post_body(request, limits.body_read_timeout).await?;
    if !needs_response {
        return Ok((request, ingress, None));
    }
    // buffer_mcp_post_body has reconstructed an exact-size in-memory body.
    let bytes = request.body().size_hint().exact().unwrap_or(u64::MAX);
    let (ingress, response) = enter_response(limits, established, ingress, bytes)
        .await
        .ok_or_else(|| {
            Box::new(capacity_exhausted_response(
                "MCP response capacity exhausted",
            ))
        })?;
    Ok((request, ingress, Some(response)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn established_sessions_wait_only_for_a_bounded_interval() {
        let limits = McpHttpLimits::for_test(2, 1, 1, Duration::from_secs(1));
        let held = limits.request_permits.acquire_many(2).await.unwrap();
        let start = tokio::time::Instant::now();
        assert!(enter(&limits, false).await.is_none());
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(enter(&limits, true).await.is_none());
        assert_eq!(start.elapsed(), SESSION_ADMISSION_WAIT);
        drop(held);
        assert!(enter(&limits, true).await.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_a_queued_response_returns_its_byte_budget() {
        let limits = McpHttpLimits::for_test(1, 1, 1, Duration::from_secs(1));
        let _held = limits.try_enter_post_response().unwrap();
        let ingress = enter(&limits, true).await.unwrap();
        let waiting = {
            let limits = limits.clone();
            tokio::spawn(async move {
                enter_response(&limits, true, ingress, WAIT_UNIT_BYTES as u64 + 1).await
            })
        };
        tokio::task::yield_now().await;
        assert_eq!(
            limits.post_response_waiters.available_permits(),
            WAIT_UNITS - 2
        );
        assert!(enter(&limits, false).await.is_some());
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        assert_eq!(limits.post_response_waiters.available_permits(), WAIT_UNITS);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_response_leaves_control_headroom_and_recovers() {
        let limits = McpHttpLimits::for_test(2, 1, 1, Duration::from_secs(1));
        let held = limits.try_enter_post_response().unwrap();
        assert!(
            enter_response(&limits, false, enter(&limits, false).await.unwrap(), 1)
                .await
                .is_none()
        );
        let waiting = {
            let limits = limits.clone();
            tokio::spawn(async move {
                let ingress = enter(&limits, true).await.unwrap();
                enter_response(
                    &limits,
                    true,
                    ingress,
                    super::super::MCP_REQUEST_BODY_LIMIT_BYTES as u64,
                )
                .await
            })
        };
        tokio::task::yield_now().await;
        assert_eq!(limits.post_response_waiters.available_permits(), 0);
        assert_eq!(limits.request_permits.available_permits(), 2);
        let start = tokio::time::Instant::now();
        assert!(
            enter_response(&limits, true, enter(&limits, true).await.unwrap(), 1)
                .await
                .is_none()
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
        drop(held);
        let acquired = waiting.await.unwrap().unwrap();
        assert_eq!(limits.post_response_waiters.available_permits(), WAIT_UNITS);
        assert!(
            enter_response(&limits, true, enter(&limits, true).await.unwrap(), 1)
                .await
                .is_none()
        );
        assert_eq!(start.elapsed(), SESSION_ADMISSION_WAIT);
        drop(acquired);
        assert_eq!(limits.request_permits.available_permits(), 2);
        assert_eq!(limits.post_response_waiters.available_permits(), WAIT_UNITS);
        assert!(limits.try_enter_post_response().is_some());
    }
}
