use std::{fmt, time::Duration};

use mcp_marketplace_types::StoreId;
use mcp_transport::marketplace_quota::QuotaError;
use reqwest::StatusCode;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OzonErrorKind {
    EndpointNotAllowed,
    MissingCredentials,
    Unauthorized,
    Forbidden,
    NotFound,
    RateLimited,
    Server,
    Http,
    Timeout,
    Network,
    Overloaded,
    InvalidJson,
    ResponseTooLarge,
}

impl OzonErrorKind {
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::EndpointNotAllowed => "endpoint_not_allowed",
            Self::MissingCredentials => "missing_credentials",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::RateLimited => "rate_limited",
            Self::Server => "upstream_server_error",
            Self::Http => "upstream_http_error",
            Self::Timeout => "timeout",
            Self::Network => "network_error",
            Self::Overloaded => "local_overloaded",
            Self::InvalidJson => "invalid_json",
            Self::ResponseTooLarge => "response_too_large",
        }
    }
}

#[derive(Error)]
pub enum OzonError {
    #[error("endpoint {0} отсутствует в read-only allowlist Ozon Seller API")]
    EndpointNotAllowed(String),
    #[error("для магазина {0} не настроены Client-Id и Api-Key")]
    MissingCredentials(StoreId),
    #[error("запрос отклонён политикой бюджета")]
    BudgetDenied,
    #[error("доступ OAuth Ozon недоступен")]
    ConsentUnavailable,
    #[error("Ozon API отклонил авторизацию (HTTP 401, request-id: {request_id:?})")]
    Unauthorized { request_id: Option<String> },
    #[error("доступ к ресурсу Ozon API запрещён (HTTP 403, request-id: {request_id:?})")]
    Forbidden { request_id: Option<String> },
    #[error("ресурс Ozon API не найден (HTTP 404, request-id: {request_id:?})")]
    NotFound { request_id: Option<String> },
    #[error(
        "Ozon API ограничил частоту запросов (HTTP 429, request-id: {request_id:?}, vendor-retry-after: {retry_after:?}, local-cooldown: {local_cooldown:?})"
    )]
    RateLimited {
        request_id: Option<Box<str>>,
        /// Delay explicitly supplied by Ozon in `Retry-After`.
        retry_after: Option<Duration>,
        /// Adaptive delay enforced locally. This is intentionally separate
        /// from the vendor header so callers never attribute a synthesized
        /// Analytics cooldown to Ozon.
        local_cooldown: Option<Duration>,
    },
    #[error("локальный cooldown Ozon API ещё активен (local-cooldown: {retry_after:?})")]
    LocalRateLimited { retry_after: Duration },
    #[error("Ozon shared quota: {0}")]
    SharedQuota(#[from] QuotaError),
    #[error("временная ошибка Ozon API (HTTP {status}, request-id: {request_id:?})")]
    Server {
        status: StatusCode,
        request_id: Option<Box<str>>,
        /// Original vendor delay, independent of the bounded quota cooldown.
        retry_after: Option<Duration>,
        body: Box<str>,
    },
    #[error("Ozon API вернул неожиданный HTTP {status} (request-id: {request_id:?})")]
    Api {
        status: StatusCode,
        request_id: Option<String>,
        body: String,
    },
    #[error("истёк таймаут запроса к Ozon API (request-id: {request_id:?})")]
    Timeout {
        request_id: Option<String>,
        #[source]
        source: reqwest::Error,
    },
    #[error("истёк общий deadline операции Ozon API")]
    DeadlineExceeded,
    #[error("сетевая ошибка при обращении к Ozon API (request-id: {request_id:?})")]
    Network {
        request_id: Option<String>,
        #[source]
        source: reqwest::Error,
    },
    #[error("локальный лимит параллельных запросов к Ozon API исчерпан")]
    Overloaded,
    #[error("Ozon API вернул некорректный JSON (request-id: {request_id:?})")]
    InvalidJson {
        request_id: Option<String>,
        #[source]
        source: serde_json::Error,
    },
    #[error(
        "ответ Ozon API превышает лимит {limit_bytes} байт (получено: {actual_bytes:?}, request-id: {request_id:?})"
    )]
    ResponseTooLarge {
        limit_bytes: usize,
        actual_bytes: Option<u64>,
        request_id: Option<String>,
    },
}

impl fmt::Debug for OzonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OzonError")
            .field("kind", &self.kind())
            .field("message", &self.to_string())
            .finish_non_exhaustive()
    }
}

impl OzonError {
    #[must_use]
    pub const fn kind(&self) -> OzonErrorKind {
        match self {
            Self::EndpointNotAllowed(_) => OzonErrorKind::EndpointNotAllowed,
            Self::MissingCredentials(_) => OzonErrorKind::MissingCredentials,
            Self::Unauthorized { .. } | Self::ConsentUnavailable => OzonErrorKind::Unauthorized,
            Self::Forbidden { .. } | Self::BudgetDenied => OzonErrorKind::Forbidden,
            Self::NotFound { .. } => OzonErrorKind::NotFound,
            Self::RateLimited { .. }
            | Self::LocalRateLimited { .. }
            | Self::SharedQuota(QuotaError::Limited { .. }) => OzonErrorKind::RateLimited,
            Self::Server { .. } => OzonErrorKind::Server,
            Self::Api { .. } => OzonErrorKind::Http,
            Self::Timeout { .. } | Self::DeadlineExceeded => OzonErrorKind::Timeout,
            Self::Network { .. } => OzonErrorKind::Network,
            Self::Overloaded | Self::SharedQuota(_) => OzonErrorKind::Overloaded,
            Self::InvalidJson { .. } => OzonErrorKind::InvalidJson,
            Self::ResponseTooLarge { .. } => OzonErrorKind::ResponseTooLarge,
        }
    }

    #[must_use]
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Self::EndpointNotAllowed(_)
            | Self::BudgetDenied
            | Self::ConsentUnavailable
            | Self::MissingCredentials(_)
            | Self::DeadlineExceeded
            | Self::Overloaded
            | Self::SharedQuota(_)
            | Self::LocalRateLimited { .. } => None,
            Self::Unauthorized { request_id }
            | Self::Forbidden { request_id }
            | Self::NotFound { request_id }
            | Self::Api { request_id, .. }
            | Self::Timeout { request_id, .. }
            | Self::Network { request_id, .. }
            | Self::InvalidJson { request_id, .. }
            | Self::ResponseTooLarge { request_id, .. } => request_id.as_deref(),
            Self::RateLimited { request_id, .. } | Self::Server { request_id, .. } => {
                request_id.as_deref()
            }
        }
    }
}
