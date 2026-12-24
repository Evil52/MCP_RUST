//! Credential-free preflight plan for daily-report source collection.
//!
//! It validates only registry metadata and report policy. It deliberately
//! never resolves credential environment variables or performs I/O.

use std::collections::BTreeSet;

use thiserror::Error;

use super::registry::{ReportBinding, ReportRegistry};

use super::{
    policy::DailyReportPolicy,
    snapshot::{Marketplace, SnapshotSource},
};

const MAX_COLLECTION_TARGETS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionTarget {
    pub account_id: String,
    pub marketplace: Marketplace,
    pub sources: Vec<SnapshotSource>,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CollectionPlanError {
    #[error("daily report collection target count exceeds the supported limit")]
    TooManyTargets,
    #[error("report policy references an unknown account")]
    UnknownAccount,
    #[error("report account has no read-only marketplace binding")]
    MissingMarketplaceBinding,
    #[error("Ozon report account has no Performance read binding for advertising")]
    MissingAdvertisingBinding,
}

/// Builds the exact account/source inventory that a future collector must
/// complete before a report can be generated.
///
/// Every marketplace-specific
/// source is mandatory: missing data is a preflight error, not a silently
/// zero-valued KPI.
pub fn build_collection_plan(
    policy: &DailyReportPolicy,
    registry: &impl ReportRegistry,
) -> Result<Vec<CollectionTarget>, CollectionPlanError> {
    let account_ids = policy
        .audiences
        .iter()
        .flat_map(|audience| &audience.managers)
        .flat_map(|manager| &manager.account_ids)
        .map(String::as_str);
    plan_for_ids(account_ids, registry)
}

/// Builds the same source inventory without depending on mail routing.
pub fn build_collection_plan_for_accounts(
    account_ids: &[String],
    registry: &impl ReportRegistry,
) -> Result<Vec<CollectionTarget>, CollectionPlanError> {
    if account_ids.len() > MAX_COLLECTION_TARGETS {
        return Err(CollectionPlanError::TooManyTargets);
    }
    plan_for_ids(account_ids.iter().map(String::as_str), registry)
}

fn plan_for_ids<'a>(
    ids: impl Iterator<Item = &'a str>,
    registry: &impl ReportRegistry,
) -> Result<Vec<CollectionTarget>, CollectionPlanError> {
    let ids = ids.collect::<BTreeSet<_>>();
    if ids.len() > MAX_COLLECTION_TARGETS {
        return Err(CollectionPlanError::TooManyTargets);
    }
    ids.into_iter()
        .map(|account_id| {
            let account = registry
                .account(account_id)
                .ok_or(CollectionPlanError::UnknownAccount)?;
            let marketplace = match account.binding {
                ReportBinding::Missing => {
                    return Err(CollectionPlanError::MissingMarketplaceBinding);
                }
                ReportBinding::Ozon { performance: false } => {
                    return Err(CollectionPlanError::MissingAdvertisingBinding);
                }
                ReportBinding::Ozon { performance: true } => Marketplace::Ozon,
                ReportBinding::Wildberries => Marketplace::Wildberries,
            };
            Ok(CollectionTarget {
                account_id: account_id.to_owned(),
                marketplace,
                sources: SnapshotSource::required_for(marketplace).to_vec(),
            })
        })
        .collect()
}
