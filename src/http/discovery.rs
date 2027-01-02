//! RFC 9728 §3.1 discovery plus the existing root URL advertised by MCP.
use super::{Arc, CONTENT_TYPE, IntoResponse, ProtectedResourceMetadata, Router, StatusCode, get};
use axum::{body::Bytes, http::Uri};

const ROOT: &str = "/.well-known/oauth-protected-resource";
const JSON_CONTENT_TYPE: &str = "application/json";

pub(super) fn publish(router: Router, metadata: &ProtectedResourceMetadata) -> Router {
    let path = reqwest::Url::parse(&metadata.resource)
        .ok()
        .filter(|url| url.path() != "/")
        .map(|url| format!("{ROOT}{}", url.path()));
    let body = Bytes::from(
        serde_json::to_vec(metadata).expect("protected resource metadata serializes to JSON"),
    );
    let at_root = body.clone();
    let router = router.route(
        ROOT,
        get(move || {
            let response = ([(CONTENT_TYPE, JSON_CONTENT_TYPE)], at_root.clone()).into_response();
            async move { response }
        }),
    );
    let Some(path) = path else { return router };
    // Treat the configured URL as data, never as an Axum route pattern.
    let path: Arc<str> = path.into();
    router.route(
        "/.well-known/oauth-protected-resource/{*resource}",
        get(move |uri: Uri| {
            let response = if uri.path() == path.as_ref() {
                ([(CONTENT_TYPE, JSON_CONTENT_TYPE)], body.clone()).into_response()
            } else {
                StatusCode::NOT_FOUND.into_response()
            };
            async move { response }
        }),
    )
}
