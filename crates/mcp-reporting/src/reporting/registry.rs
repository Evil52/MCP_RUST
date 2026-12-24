//! Read-only projection of an application's validated registry.
//! Reports need ownership and binding presence, never credential values.

/// The provider-specific bindings available for an account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportBinding {
    Missing,
    Ozon { performance: bool },
    Wildberries,
}

#[derive(Debug, Clone, Copy)]
pub struct ReportAccount<'a> {
    pub manager_id: &'a str,
    pub binding: ReportBinding,
}

pub trait ReportRegistry {
    /// Unknown actors are distinct from known actors with a different role.
    fn is_manager(&self, actor_id: &str) -> anyhow::Result<bool>;
    fn account(&self, account_id: &str) -> Option<ReportAccount<'_>>;
}
