//! RFC 9728 §3.1 discovery plus the existing root URL advertised by MCP.
use super::{Arc, IntoResponse, ProtectedResourceMetadata, Router, StatusCode, get};
use axum::{Json, http::Uri};

const ROOT: &str = "/.well-known/oauth-protected-resource";

pub(super) fn publish(router: Router, metadata: ProtectedResourceMetadata) -> Router {
    let path = reqwest::Url::parse(&metadata.resource)
        .ok()
        .filter(|url| url.path() != "/")
        .map(|url| format!("{ROOT}{}", url.path()));
    let metadata = Arc::new(metadata);
    let at_root = Arc::clone(&metadata);
    let router = router.route(
        ROOT,
        get(move || {
            let response = Json(at_root.as_ref()).into_response();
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
                Json(metadata.as_ref()).into_response()
            } else {
                StatusCode::NOT_FOUND.into_response()
            };
            async move { response }
        }),
    )
}
