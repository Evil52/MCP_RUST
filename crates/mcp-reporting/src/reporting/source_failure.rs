//! A bounded error code and optional provider backoff for source scheduling.

#[derive(Debug, Clone, Copy)]
pub struct SourceFailure {
    pub code: &'static str,
    pub retry_after: Option<u64>,
}
impl From<&'static str> for SourceFailure {
    fn from(code: &'static str) -> Self {
        Self {
            code,
            retry_after: None,
        }
    }
}
