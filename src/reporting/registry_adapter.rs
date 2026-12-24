//! Borrow the validated application registry without copying account records.

use mcp_reporting::registry::{ReportAccount, ReportBinding, ReportRegistry};

use crate::config::{AccessRegistry, Marketplace, Role};

impl ReportRegistry for AccessRegistry {
    fn is_manager(&self, actor_id: &str) -> anyhow::Result<bool> {
        self.actor(actor_id)
            .map(|actor| actor.role == Role::Manager)
    }

    fn account(&self, account_id: &str) -> Option<ReportAccount<'_>> {
        let account = self.accounts.iter().find(|item| item.id == account_id)?;
        let binding = match account.marketplace {
            Marketplace::Ozon => account
                .ozon
                .as_ref()
                .map_or(ReportBinding::Missing, |ozon| ReportBinding::Ozon {
                    performance: ozon.performance.is_some(),
                }),
            Marketplace::Wildberries if account.wildberries.is_some() => ReportBinding::Wildberries,
            Marketplace::Wildberries => ReportBinding::Missing,
        };
        Some(ReportAccount {
            manager_id: &account.manager_id,
            binding,
        })
    }
}

#[cfg(test)]
mod tests;
