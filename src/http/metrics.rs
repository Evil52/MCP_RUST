//! Per-router measurements. Labels come only from response status and fixed
//! bucket boundaries. Never include a path, tenant, credential or session ID.
use super::{
    Arc, LocalSessionManager, MCP_MAX_IN_FLIGHT_POST_RESPONSES, MCP_MAX_IN_FLIGHT_REQUESTS,
    MCP_MAX_IN_FLIGHT_STREAMS, McpHttpLimits, Next, Request, Response, Semaphore, State, request,
};
use std::{
    fmt::Write as _,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

impl McpHttpLimits {
    fn prometheus_metrics(&self) -> String {
        let in_flight = |capacity: usize, semaphore: &Semaphore| {
            capacity.saturating_sub(semaphore.available_permits())
        };
        format!(
            concat!(
                "# HELP mcp_http_in_flight_requests Admitted requests.\n# TYPE mcp_http_in_flight_requests gauge\n",
                "mcp_http_in_flight_requests {}\n",
                "# HELP mcp_http_retained_post_responses Open POST responses.\n# TYPE mcp_http_retained_post_responses gauge\n",
                "mcp_http_retained_post_responses {}\n",
                "# HELP mcp_http_post_wait_units Queued wait units.\n# TYPE mcp_http_post_wait_units gauge\n",
                "mcp_http_post_wait_units {}\n",
                "# HELP mcp_http_active_streams Active streams.\n# TYPE mcp_http_active_streams gauge\n",
                "mcp_http_active_streams {}\n",
                "# HELP mcp_http_auth_requests Authenticating requests.\n# TYPE mcp_http_auth_requests gauge\n",
                "mcp_http_auth_requests {}\n",
                "# HELP mcp_http_auth_streams Authenticating streams.\n# TYPE mcp_http_auth_streams gauge\n",
                "mcp_http_auth_streams {}\n",
            ),
            in_flight(MCP_MAX_IN_FLIGHT_REQUESTS, &self.request_permits),
            in_flight(
                MCP_MAX_IN_FLIGHT_POST_RESPONSES,
                &self.post_response_permits,
            ),
            in_flight(request::WAIT_UNITS, &self.post_response_waiters),
            in_flight(MCP_MAX_IN_FLIGHT_STREAMS, &self.stream_permits),
            in_flight(MCP_MAX_IN_FLIGHT_REQUESTS, &self.auth_request_permits),
            in_flight(MCP_MAX_IN_FLIGHT_STREAMS, &self.auth_stream_permits),
        )
    }
}

const UPPER_MS: [u64; 8] = [5, 25, 100, 250, 500, 1000, 2000, 5000];

pub(super) struct Requests {
    statuses: [AtomicU64; 900],
    buckets: [AtomicU64; UPPER_MS.len() + 1],
    micros: AtomicU64,
}

impl Default for Requests {
    fn default() -> Self {
        Self {
            statuses: [const { AtomicU64::new(0) }; 900],
            buckets: [const { AtomicU64::new(0) }; UPPER_MS.len() + 1],
            micros: AtomicU64::new(0),
        }
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

fn generate_request_id() -> Option<axum::http::HeaderValue> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).ok()?;
    let mut hex = [0_u8; 32];
    for (index, byte) in bytes.into_iter().enumerate() {
        hex[index * 2] = HEX[usize::from(byte >> 4)];
        hex[index * 2 + 1] = HEX[usize::from(byte & 0x0f)];
    }
    axum::http::HeaderValue::from_bytes(&hex).ok()
}

pub(super) async fn observe(
    State(requests): State<Arc<Requests>>,
    mut request: Request,
    next: Next,
) -> Response {
    let start = Instant::now();
    let id = request
        .headers_mut()
        .remove("x-request-id")
        .filter(|value| value.len() == 32 && value.as_bytes().iter().all(u8::is_ascii_hexdigit))
        .or_else(generate_request_id);
    let mut response = next.run(request).await;
    let elapsed = start.elapsed();
    let code = usize::from(response.status().as_u16());
    if let Some(id) = id {
        tracing::debug!(
            event = "http_response",
            request_id = id.to_str().unwrap_or_default(),
            status = code,
            elapsed_us = elapsed.as_micros()
        );
        response.headers_mut().insert("x-request-id", id);
    }
    requests.statuses[code - 100].fetch_add(1, Relaxed);
    let bucket = UPPER_MS.partition_point(|&ms| std::time::Duration::from_millis(ms) < elapsed);
    requests.micros.fetch_add(
        u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
        Relaxed,
    );
    requests.buckets[bucket].fetch_add(1, Relaxed);
    response
}

impl Requests {
    fn render(&self, out: &mut String, sessions: &LocalSessionManager) {
        if let Ok(active) = sessions.sessions.try_read() {
            let count = active.len();
            drop(active);
            writeln!(out, "# HELP mcp_http_sessions Open sessions.\n# TYPE mcp_http_sessions gauge\nmcp_http_sessions {count}").unwrap();
        }
        // Expose the distribution only once a response has been observed.
        let mut total = 0;
        for (index, counter) in self.statuses.iter().enumerate() {
            let count = counter.load(Relaxed);
            if count > 0 {
                if total == 0 {
                    out.push_str("# HELP mcp_http_requests_total Responses by status.\n# TYPE mcp_http_requests_total counter\n");
                }
                writeln!(
                    out,
                    "mcp_http_requests_total{{status=\"{}\"}} {count}",
                    index + 100
                )
                .unwrap();
                total += count;
            }
        }
        if total == 0 {
            return;
        }
        out.push_str("# HELP mcp_http_duration_seconds Time to response headers.\n# TYPE mcp_http_duration_seconds histogram\n");
        // Use disjoint bins so a concurrent observation can never make a
        // smaller bucket exceed a larger one, or +Inf differ from count.
        let mut cumulative = 0;
        for (upper, bin) in UPPER_MS.into_iter().zip(&self.buckets) {
            cumulative += bin.load(Relaxed);
            writeln!(
                out,
                "mcp_http_duration_seconds_bucket{{le=\"{}.{:03}\"}} {cumulative}",
                upper / 1000,
                upper % 1000
            )
            .unwrap();
        }
        cumulative += self.buckets[UPPER_MS.len()].load(Relaxed);
        let micros = self.micros.load(Relaxed);
        writeln!(out, "mcp_http_duration_seconds_bucket{{le=\"+Inf\"}} {cumulative}\nmcp_http_duration_seconds_count {cumulative}\nmcp_http_duration_seconds_sum {}.{:06}", micros / 1_000_000, micros % 1_000_000).unwrap();
    }
}

pub(super) fn response(
    limits: &McpHttpLimits,
    requests: &Requests,
    sessions: &LocalSessionManager,
) -> Response {
    use axum::response::IntoResponse as _;
    let mut metrics = limits.prometheus_metrics();
    metrics.push_str(&crate::runtime::process_metrics());
    requests.render(&mut metrics, sessions);
    (
        [(
            super::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        metrics,
    )
        .into_response()
}
