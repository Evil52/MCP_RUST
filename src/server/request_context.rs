//! Verified identity and registry attached to an MCP request.
use super::{
    AccessRegistry, Actor, Arc, AuthenticatedActor, OzonMcp, RegistrySource, RequestContext,
    RequestIdentity, RoleServer, config_error,
};

#[derive(Debug, Clone)]
pub(super) enum RequestRegistry {
    Loaded(Arc<AccessRegistry>),
    Failed(Box<str>),
}

impl RequestRegistry {
    pub(super) async fn load(source: &RegistrySource) -> Self {
        match source.load_async().await {
            Ok(registry) => Self::Loaded(registry),
            Err(error) => Self::Failed(config_error(&error).into_boxed_str()),
        }
    }
}

pub(super) fn authenticated_actor(
    context: &RequestContext<RoleServer>,
) -> Option<&AuthenticatedActor> {
    context.extensions.get::<AuthenticatedActor>().or_else(|| {
        context
            .extensions
            .get::<axum::http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<AuthenticatedActor>())
    })
}

pub(super) fn request_registry(context: &RequestContext<RoleServer>) -> Option<RequestRegistry> {
    context
        .extensions
        .get::<RequestRegistry>()
        .cloned()
        .or_else(|| {
            context
                .extensions
                .get::<axum::http::request::Parts>()
                .and_then(|parts| parts.extensions.get::<Arc<AccessRegistry>>())
                .map(|registry| RequestRegistry::Loaded(Arc::clone(registry)))
        })
}

pub(super) fn request_headers(context: &RequestContext<RoleServer>) -> axum::http::HeaderMap {
    context
        .extensions
        .get::<axum::http::request::Parts>()
        .map_or_default(|parts| parts.headers.clone())
}

impl OzonMcp {
    pub(super) fn access_registry(
        &self,
        identity: &RequestIdentity,
    ) -> Result<Arc<AccessRegistry>, String> {
        match identity.registry.as_ref() {
            Some(RequestRegistry::Loaded(registry)) => Ok(Arc::clone(registry)),
            Some(RequestRegistry::Failed(error)) => Err(error.to_string()),
            None => self.registry_without_request_snapshot(),
        }
    }

    pub(super) fn request_actor<'a>(
        &self,
        identity: &RequestIdentity,
        registry: &'a AccessRegistry,
    ) -> Result<&'a Actor, String> {
        let actor_id = identity
            .actor_id
            .as_deref()
            .or(self.default_actor_id.as_deref())
            .ok_or_else(|| "ACCESS_DENIED: отсутствует проверенная идентичность".to_owned())?;
        registry
            .actor(actor_id)
            .map_err(|error| config_error(&error))
    }
}
