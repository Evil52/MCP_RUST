use std::{fmt, time::Duration};

use reqwest::{Method, StatusCode};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WbErrorKind {
    EndpointNotAllowed,
    InvalidArguments,
    MissingCredentials,
    Unauthorized,
    Forbidden,
    SubscriptionRequired,
    RateLimited,
    Http,
    Timeout,
    Network,
    Overloaded,
    InvalidJson,
    ResponseTooLarge,
}

impl WbErrorKind {
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::EndpointNotAllowed => "endpoint_not_allowed",
            Self::InvalidArguments => "invalid_arguments",
            Self::MissingCredentials => "missing_credentials",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::SubscriptionRequired => "subscription_required",
            Self::RateLimited => "rate_limited",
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
pub enum WbError {
    #[error("запрос {method} {path} отсутствует в read-only allowlist Wildberries API")]
    EndpointNotAllowed { method: Method, path: String },
    #[error("некорректные параметры read-only запроса WB API: {field}")]
    InvalidArguments { field: &'static str },
    #[error("для кабинета WB {0} не настроен API token")]
    MissingCredentials(String),
    #[error("WB API отклонил авторизацию (HTTP 401, request-id: {request_id:?})")]
    Unauthorized { request_id: Option<String> },
    #[error("доступ к WB API запрещён (HTTP 403, request-id: {request_id:?})")]
    Forbidden { request_id: Option<String> },
    #[error(
        "для этого read-only отчёта требуется платная возможность или подписка WB (HTTP 402, request-id: {request_id:?})"
    )]
    SubscriptionRequired { request_id: Option<String> },
    #[error(
        "WB API ограничил частоту запросов (HTTP 429, request-id: {request_id:?}, retry-after: {retry_after:?})"
    )]
    RateLimited {
        request_id: Option<String>,
        retry_after: Option<Duration>,
    },
    #[error(
        "локальный лимит частоты запросов WB ещё не восстановлен (retry-after: {retry_after:?})"
    )]
    LocalRateLimited { retry_after: Duration },
    #[error("общий координатор квот WB недоступен: {reason}")]
    SharedQuota { reason: &'static str },
    #[error("WB API вернул HTTP {status} (request-id: {request_id:?})")]
    Api {
        status: StatusCode,
        request_id: Option<String>,
        diagnostic: String,
    },
    #[error("истёк таймаут запроса к WB API (request-id: {request_id:?})")]
    Timeout {
        request_id: Option<String>,
        #[source]
        source: reqwest::Error,
    },
    #[error("сетевая ошибка при обращении к WB API (request-id: {request_id:?})")]
    Network {
        request_id: Option<String>,
        #[source]
        source: reqwest::Error,
    },
    #[error("исчерпан общий лимит времени read-only запроса к WB API")]
    DeadlineExceeded,
    #[error("локальный лимит параллельных запросов к WB API исчерпан")]
    Overloaded,
    #[error("WB API вернул некорректный JSON (request-id: {request_id:?})")]
    InvalidJson {
        request_id: Option<String>,
        #[source]
        source: serde_json::Error,
    },
    #[error(
        "ответ WB API превышает лимит {limit_bytes} байт (получено: {actual_bytes:?}, request-id: {request_id:?})"
    )]
    ResponseTooLarge {
        limit_bytes: usize,
        actual_bytes: Option<u64>,
        request_id: Option<String>,
    },
}

impl fmt::Debug for WbError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WbError")
            .field("kind", &self.kind())
            .field("message", &self.to_string())
            .finish_non_exhaustive()
    }
}

impl WbError {
    #[must_use]
    pub const fn kind(&self) -> WbErrorKind {
        match self {
            Self::EndpointNotAllowed { .. } => WbErrorKind::EndpointNotAllowed,
            Self::InvalidArguments { .. } => WbErrorKind::InvalidArguments,
            Self::MissingCredentials(_) => WbErrorKind::MissingCredentials,
            Self::Unauthorized { .. } => WbErrorKind::Unauthorized,
            Self::Forbidden { .. } => WbErrorKind::Forbidden,
            Self::SubscriptionRequired { .. } => WbErrorKind::SubscriptionRequired,
            Self::RateLimited { .. } | Self::LocalRateLimited { .. } => WbErrorKind::RateLimited,
            Self::Api { .. } => WbErrorKind::Http,
            Self::Timeout { .. } | Self::DeadlineExceeded => WbErrorKind::Timeout,
            Self::Network { .. } => WbErrorKind::Network,
            Self::Overloaded | Self::SharedQuota { .. } => WbErrorKind::Overloaded,
            Self::InvalidJson { .. } => WbErrorKind::InvalidJson,
            Self::ResponseTooLarge { .. } => WbErrorKind::ResponseTooLarge,
        }
    }

    #[must_use]
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Self::Unauthorized { request_id }
            | Self::Forbidden { request_id }
            | Self::SubscriptionRequired { request_id }
            | Self::RateLimited { request_id, .. }
            | Self::Api { request_id, .. }
            | Self::Timeout { request_id, .. }
            | Self::Network { request_id, .. }
            | Self::InvalidJson { request_id, .. }
            | Self::ResponseTooLarge { request_id, .. } => request_id.as_deref(),
            Self::EndpointNotAllowed { .. }
            | Self::InvalidArguments { .. }
            | Self::MissingCredentials(_)
            | Self::LocalRateLimited { .. }
            | Self::SharedQuota { .. }
            | Self::DeadlineExceeded
            | Self::Overloaded => None,
        }
    }
}
