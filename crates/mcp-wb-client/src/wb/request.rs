//! One enforced dispatch boundary for every WB read.

use std::time::Duration;

use mcp_transport::marketplace_quota::{ProbeTicket, QuotaError, QuotaKey};

use super::{
    AUTHORIZATION, AttemptContext, AttemptOutcome, ClientPolicy, EndpointPolicy, Instant, Method,
    RequestClass, StatusCode, TokioInstant, Url, Value, WbClient, WbError, bearer_authorization,
    read_quota_error, transport_failure_outcome,
};

use reqwest::RequestBuilder;
use tokio::sync::SemaphorePermit;
use tokio::time::sleep;

const BUDGET_DENIED: WbError = WbError::InvalidArguments {
    field: "wb_budget_denied",
};
const SHORT_SHARED_QUOTA_WAIT: Duration = Duration::from_millis(500);
const SHARED_QUOTA_WAIT_MARGIN: Duration = Duration::from_millis(5);
const MAX_SHORT_SHARED_QUOTA_RETRIES: usize = 3;

struct PreparedAttempt<'a> {
    request: RequestBuilder,
    global: SemaphorePermit<'a>,
    token: SemaphorePermit<'a>,
    probe: Option<ProbeTicket>,
}

impl WbClient {
    fn can_probe_finance(&self, context: AttemptContext<'_>) -> bool {
        context.request_class == RequestClass::FinanceReport
            && self
                .access
                .get(context.account)
                .is_some_and(super::access::Policy::can_probe_finance)
    }

    pub(super) async fn request(
        &self,
        account: &str,
        method: Method,
        path: &str,
        query: Option<Vec<(&'static str, String)>>,
        payload: Option<Value>,
    ) -> Result<Value, WbError> {
        self.request_document(account, method, path, query, payload)
            .await?
            .ok_or_else(|| WbError::Api {
                status: StatusCode::NO_CONTENT,
                request_id: None,
                diagnostic: String::new(),
            })
    }

    pub(super) async fn request_document(
        &self,
        account: &str,
        method: Method,
        path: &str,
        query: Option<Vec<(&'static str, String)>>,
        payload: Option<Value>,
    ) -> Result<Option<Value>, WbError> {
        // Enforced here, at the only point where a WB request can leave the
        // process, so the read-only guarantee does not depend on callers.
        let Some(endpoint_policy) = EndpointPolicy::for_request(&method, path) else {
            return Err(WbError::EndpointNotAllowed {
                method,
                path: path.to_owned(),
            });
        };
        let endpoint = endpoint_policy.label;
        let request_class = endpoint_policy.request_class;
        let credentials = self
            .accounts
            .get(account)
            .ok_or_else(|| WbError::MissingCredentials(account.to_owned()))?;
        let base_url = self.endpoint_base(account, endpoint_policy)?;
        let mut url = Url::parse(&format!("{base_url}{path}"))
            .expect("static production or validated test WB base URL");
        if let Some(query) = query {
            url.query_pairs_mut().extend_pairs(query);
        }
        let url = url.to_string();
        let limiter = self
            .limiters
            .get(account)
            .expect("configured WB account has a limiter");
        let authorization = bearer_authorization(&credentials.token)?;

        let deadline = TokioInstant::now() + self.logical_timeout;
        self.request_with_retries(
            account,
            method,
            endpoint,
            request_class,
            limiter,
            url,
            authorization,
            payload,
            deadline,
        )
        .await
    }

    async fn prepare_attempt<'a>(
        &'a self,
        context: AttemptContext<'a>,
        retry: bool,
        quota_key: Option<&QuotaKey>,
        request: RequestBuilder,
    ) -> Result<PreparedAttempt<'a>, WbError> {
        let limiter = context.limiter;
        let request_class = context.request_class;
        let token = &self
            .accounts
            .get(context.account)
            .expect("request resolved credentials")
            .token;
        let mut short_quota_retries = 0;
        loop {
            // Finance state must be read before locking its gate. Cooldown
            // and proof updates take the locks in that same order.
            let interval = if request_class == RequestClass::FinanceReport {
                limiter
                    .finance_access
                    .interval(self.policy.finance_interval)
                    .await?
            } else {
                self.policy.recent_interval(request_class, token)
            };
            let interval = self.access_interval(context.account, request_class, interval);
            limiter
                .wait_until_ready(request_class, retry, context.deadline)
                .await?;
            // A sibling may have departed since our readiness check. Never
            // hold HTTP capacity while waiting to reserve a local departure.
            let Ok(mut next) = limiter.gate(request_class).try_reserve().await else {
                continue;
            };
            let global_permit = self
                .global_in_flight
                .try_acquire()
                .map_err(|_| WbError::Overloaded)?;
            let token_permit = limiter
                .in_flight
                .try_acquire()
                .map_err(|_| WbError::Overloaded)?;

            let charge = self.budget.charge("wb", context.account, context.endpoint);
            let (receipt, probe) = if let Some(key) = quota_key {
                let shared_interval = ClientPolicy::production(self.logical_timeout)
                    .recent_interval(request_class, token);
                let shared_interval =
                    self.access_interval(context.account, request_class, shared_interval);
                let admission = if self.can_probe_finance(context) {
                    self.shared_quota
                        .prepare_probe(
                            key,
                            token,
                            shared_interval,
                            super::finance_quota::PERSONAL_INTERVAL,
                            charge,
                        )
                        .await
                } else {
                    self.shared_quota
                        .prepare_metered(&[(key, shared_interval)], charge)
                        .await
                        .map(|receipt| receipt.map(|receipt| (receipt, None)))
                };
                match admission {
                    Ok(receipt) => receipt,
                    Err(QuotaError::Limited { retry_after })
                        if retry_after <= SHORT_SHARED_QUOTA_WAIT
                            && short_quota_retries < MAX_SHORT_SHARED_QUOTA_RETRIES =>
                    {
                        let delay = retry_after + SHARED_QUOTA_WAIT_MARGIN;
                        if TokioInstant::now() + delay >= context.deadline {
                            return Err(WbError::LocalRateLimited { retry_after });
                        }
                        short_quota_retries += 1;
                        drop((next, token_permit, global_permit));
                        sleep(delay).await;
                        continue;
                    }
                    Err(error) => return Err(read_quota_error(error)),
                }
            } else {
                charge.prepare().await.map(|receipt| (receipt, None))
            }
            .ok_or(BUDGET_DENIED)?;
            // Access may expire during the durable write or pacing wait. A
            // confirmed veto frees the local gate and reverses only this charge.
            let request = match self.authorize_attempt(context.account, request) {
                Ok(request) => request,
                Err(error) => {
                    drop((next, token_permit, global_permit));
                    return Err(if receipt.cancel_before_send().await {
                        error
                    } else {
                        BUDGET_DENIED
                    });
                }
            };
            drop(receipt);
            *next = Instant::now() + interval;
            drop(next);
            return Ok(PreparedAttempt {
                request,
                global: global_permit,
                token: token_permit,
                probe,
            });
        }
    }

    pub(super) async fn request_attempt(
        &self,
        context: AttemptContext<'_>,
        attempt: usize,
        retry: bool,
    ) -> Result<AttemptOutcome, WbError> {
        let quota_key = self.shared_quota_key(context)?;
        let mut request = self
            .http
            .request(context.method.clone(), context.url)
            .header(AUTHORIZATION, context.authorization.clone());
        if let Some(payload) = context.payload {
            request = request.json(payload);
        }

        let PreparedAttempt {
            request,
            global,
            token,
            probe,
        } = self
            .prepare_attempt(context, retry, quota_key.as_ref(), request)
            .await?;
        let started = Instant::now();
        let response = match request.send().await {
            Ok(response) => response,
            Err(source) => {
                return transport_failure_outcome(context, attempt, started, source, &self.policy);
            }
        };
        let outcome = self
            .response_outcome(context, attempt, started, response, quota_key.as_ref())
            .await?;
        drop((global, token));
        if matches!(
            outcome,
            AttemptOutcome::Complete(_) | AttemptOutcome::NoContent
        ) && let (Some(key), Some(ticket)) = (quota_key.as_ref(), probe)
            && self.can_probe_finance(context)
        {
            self.shared_quota
                .confirm_probe(key, ticket)
                .await
                .map_err(read_quota_error)?;
        }
        Ok(outcome)
    }
}
