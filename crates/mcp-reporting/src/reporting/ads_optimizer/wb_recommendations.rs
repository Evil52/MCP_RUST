//! Daily, read-only WB proposals from freshly reread history and pinned snapshots.
//! CPC search proposals are separate from the offline Ozon budget allocator.
mod context;
mod model;
pub use model::*;

use std::collections::{BTreeMap, BTreeSet};

use chrono::{Datelike as _, Duration, NaiveDate};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use super::{MAX_INPUT_BYTES, OptimizerError};
use crate::reporting::advertising_history::normalize_statistics;
use context::{campaigns, fresh, number, snapshot_totals};

pub fn recommend_export(bytes: &[u8]) -> Result<RecommendationReport, OptimizerError> {
    if bytes.len() > MAX_INPUT_BYTES {
        return Err(OptimizerError::LimitExceeded);
    }
    recommend(serde_json::from_slice(bytes).map_err(|_| OptimizerError::InvalidInput)?)
}

fn build_windows(
    input: &RecommendationEvidence,
    campaign_days: &[&Value],
    sku: Option<u64>,
) -> Result<Vec<Window>, OptimizerError> {
    let total_days = (input.date_to - input.date_from).num_days() + 1;
    [7, 14, 30]
        .into_iter()
        .filter(|&n| i64::from(n) <= total_days)
        .map(|n| window(input, campaign_days, sku, n))
        .collect()
}

fn select_decision_window(windows: &[Window]) -> Result<&Window, OptimizerError> {
    windows
        .iter()
        .find(|w| w.days == 14)
        .or_else(|| windows.last())
        .ok_or(OptimizerError::InvalidInput)
}

fn collect_campaign_skus(
    campaign: &context::Campaign<'_>,
    campaign_days: &[&Value],
) -> Result<BTreeSet<u64>, OptimizerError> {
    let mut skus: BTreeSet<_> = campaign.bids.keys().copied().collect();
    for day in campaign_days {
        for product in day["products"]
            .as_array()
            .ok_or(OptimizerError::InvalidInput)?
        {
            skus.insert(number(product, "sku")?);
        }
    }
    Ok(skus)
}

fn collect_sku_reasons(
    input: &RecommendationEvidence,
    campaign: &context::Campaign<'_>,
    sku: u64,
    selected: &Metrics,
    decision_metrics: &Metrics,
    fbw_units: Option<u64>,
) -> Vec<Reason> {
    let mut reasons = Vec::new();
    let checks = [
        (selected.missing_days > 0, Reason::MissingHistory),
        (selected.unallocated_days > 0, Reason::UnallocatedSkuHistory),
        (
            !fresh(input.statistics_observed_at, input.as_of, 60),
            Reason::StaleHistory,
        ),
        (
            !fresh(input.composition_observed_at, input.as_of, 30),
            Reason::StaleComposition,
        ),
        (!campaign.active, Reason::NotActive),
        (
            !campaign.bids.contains_key(&sku),
            Reason::OutsideCurrentComposition,
        ),
        (
            !campaign.supported
                || campaign
                    .bids
                    .get(&sku)
                    .copied()
                    .flatten()
                    .is_none_or(|bid| bid == 0),
            Reason::UnsupportedPlacementOrPricing,
        ),
        (input.target_drr_bps.is_none(), Reason::TargetDrrRequired),
    ];
    for (flagged, reason) in checks {
        if flagged {
            reasons.push(reason);
        }
    }
    match fbw_units {
        None => reasons.push(Reason::UnknownOrStaleFbwStock),
        Some(0) => reasons.push(Reason::FbwZeroCheckFbs),
        Some(_) => {}
    }
    if has_campaign_level_attribution_mismatch(campaign, selected, decision_metrics) {
        reasons.push(Reason::CampaignLevelAttribution);
    }
    reasons
}

fn has_campaign_level_attribution_mismatch(
    campaign: &context::Campaign<'_>,
    selected: &Metrics,
    decision_metrics: &Metrics,
) -> bool {
    campaign.bids.len() != 1
        || selected.spend_minor != decision_metrics.spend_minor
        || selected.orders != decision_metrics.orders
        || selected.revenue_minor != decision_metrics.revenue_minor
        || selected.clicks != decision_metrics.clicks
        || selected.observed_days != decision_metrics.observed_days
}

fn is_core_blocked(reasons: &[Reason]) -> bool {
    reasons.iter().any(|reason| {
        matches!(
            reason,
            Reason::MissingHistory
                | Reason::UnallocatedSkuHistory
                | Reason::StaleHistory
                | Reason::StaleComposition
                | Reason::NotActive
                | Reason::OutsideCurrentComposition
        )
    })
}

fn is_bid_context_blocked(reasons: &[Reason]) -> bool {
    reasons.iter().any(|reason| {
        matches!(
            reason,
            Reason::UnsupportedPlacementOrPricing
                | Reason::CampaignLevelAttribution
                | Reason::UnknownOrStaleFbwStock
                | Reason::FbwZeroCheckFbs
        )
    })
}

fn apply_increase_buffer_guard(
    input: &RecommendationEvidence,
    sales: &BTreeMap<u64, u64>,
    sku: u64,
    fbw_units: Option<u64>,
    reasons: &mut Vec<Reason>,
    action: &mut Action,
    step: &mut Option<i32>,
) {
    if *action != Action::TestIncrease {
        return;
    }
    let daily_sales = context::timestamp(&input.sales["period_start"])
        .zip(context::timestamp(&input.sales["period_end"]))
        .filter(|(start, end)| {
            *end - *start == Duration::days(1)
                && *end <= input.as_of
                && input.as_of - *end <= Duration::hours(36)
        })
        .and_then(|_| sales.get(&sku).copied());
    let blocked = daily_sales.map_or(Some(Reason::UnknownSalesForIncrease), |units| {
        (u128::from(fbw_units.unwrap_or(0)) < u128::from(units) * 3).then_some(Reason::LowFbwBuffer)
    });
    if let Some(reason) = blocked {
        reasons.push(reason);
        *action = Action::Hold;
        *step = None;
    }
}

struct CampaignContext<'a> {
    input: &'a RecommendationEvidence,
    campaign: &'a context::Campaign<'a>,
    campaign_days: &'a [&'a Value],
    campaign_windows: &'a [Window],
    decision_metrics: &'a Metrics,
    stocks: &'a BTreeMap<u64, u64>,
    sales: &'a BTreeMap<u64, u64>,
}

fn build_sku_recommendation(
    ctx: &CampaignContext<'_>,
    sku: u64,
) -> Result<ProductRecommendation, OptimizerError> {
    let windows = build_windows(ctx.input, ctx.campaign_days, Some(sku))?;
    let selected = select_decision_window(&windows)?;
    let fbw_units = ctx.stocks.get(&sku).copied();
    let mut reasons = collect_sku_reasons(
        ctx.input,
        ctx.campaign,
        sku,
        &selected.metrics,
        ctx.decision_metrics,
        fbw_units,
    );
    let (mut action, mut step) = if is_core_blocked(&reasons) {
        (Action::Hold, None)
    } else {
        decide(
            ctx.decision_metrics,
            ctx.input.target_drr_bps.unwrap_or(0),
            &mut reasons,
        )
    };
    // Aggregate inefficiency can justify review, never a mixed-placement search bid.
    if is_bid_context_blocked(&reasons) {
        step = None;
        if action == Action::TestIncrease {
            action = Action::Hold;
        }
    }
    apply_increase_buffer_guard(
        ctx.input,
        ctx.sales,
        sku,
        fbw_units,
        &mut reasons,
        &mut action,
        &mut step,
    );
    Ok(ProductRecommendation {
        campaign_id: ctx.campaign.id,
        campaign_name: ctx.campaign.name.to_owned(),
        sku,
        current_search_bid_minor: ctx.campaign.bids.get(&sku).copied().flatten(),
        suggested_step_bps: step,
        action,
        explanations: reasons.iter().map(|reason| reason.explanation()).collect(),
        reasons,
        fbw_units,
        recent_store_ordered_units: ctx.sales.get(&sku).copied(),
        windows,
        campaign_windows: ctx.campaign_windows.to_vec(),
    })
}

pub fn recommend(input: RecommendationEvidence) -> Result<RecommendationReport, OptimizerError> {
    validate(&input)?;
    let bytes = serde_json::to_vec(&input).map_err(|_| OptimizerError::InvalidInput)?;
    if bytes.len() > MAX_INPUT_BYTES {
        return Err(OptimizerError::LimitExceeded);
    }
    let days = normalize_statistics(
        &input.statistics,
        &input.campaign_ids,
        input.date_from,
        input.date_to,
    )
    .map_err(|_| OptimizerError::InvalidInput)?;
    let rows = days.as_array().ok_or(OptimizerError::InvalidInput)?;
    let stocks = snapshot_totals(&input, "stocks")?;
    let sales = snapshot_totals(&input, "sales")?;
    let mut recommendations = Vec::new();
    for campaign in campaigns(&input)? {
        let campaign_days: Vec<_> = rows
            .iter()
            .filter(|row| row["campaign_id"].as_u64() == Some(campaign.id))
            .collect();
        let campaign_windows = build_windows(&input, &campaign_days, None)?;
        let decision_metrics = &select_decision_window(&campaign_windows)?.metrics;
        let ctx = CampaignContext {
            input: &input,
            campaign: &campaign,
            campaign_days: &campaign_days,
            campaign_windows: &campaign_windows,
            decision_metrics,
            stocks: &stocks,
            sales: &sales,
        };
        for sku in collect_campaign_skus(&campaign, &campaign_days)? {
            recommendations.push(build_sku_recommendation(&ctx, sku)?);
        }
    }
    if recommendations.len() > 10_000 {
        return Err(OptimizerError::LimitExceeded);
    }
    recommendations.sort_by_key(|row| {
        (
            match row.action {
                Action::ReviewDecrease => 0,
                Action::TestIncrease => 1,
                Action::Hold => 2,
            },
            std::cmp::Reverse(
                row.windows
                    .iter()
                    .find(|window| window.days == 14)
                    .or_else(|| row.windows.last())
                    .map_or(0, |window| window.metrics.spend_minor),
            ),
            row.campaign_id,
            row.sku,
        )
    });
    Ok(RecommendationReport {
        version: 1,
        mode: "review_only",
        account_id: input.account_id,
        as_of: input.as_of,
        calendar: "Europe/Moscow",
        currency: "RUB",
        revenue_basis: "attributed_orders_including_associated_conversions",
        decision_basis: "campaign_totals",
        target_drr_bps: input.target_drr_bps,
        attribution_lag_days: 3,
        attribution_finality_verified: false,
        auto_apply_allowed: false,
        causal_effect_verified: false,
        source_sha256: Sha256::digest(bytes).iter().fold(
            String::with_capacity(64),
            |mut hash, byte| {
                use std::fmt::Write as _;
                write!(hash, "{byte:02x}").expect("writing to String cannot fail");
                hash
            },
        ),
        data_classification: "untrusted_external_marketplace_data",
        total_recommendations: recommendations.len(),
        truncated: false,
        stock_snapshot_id: input.stocks["snapshot_id"].as_str().map(str::to_owned),
        sales_snapshot_id: input.sales["snapshot_id"].as_str().map(str::to_owned),
        sales_period_start: input.sales["period_start"].as_str().map(str::to_owned),
        sales_period_end: input.sales["period_end"].as_str().map(str::to_owned),
        recommendations,
    })
}

fn validate(input: &RecommendationEvidence) -> Result<(), OptimizerError> {
    if !(2010..=2200).contains(&input.as_of.year()) {
        return Err(OptimizerError::InvalidInput);
    }
    let ids: BTreeSet<_> = input.campaign_ids.iter().collect();
    let closed = (input.as_of + Duration::hours(3)).date_naive() - Duration::days(1);
    if input.version != 1
        || !crate::identifiers::is_account_id(&input.account_id)
        || input.campaign_ids.is_empty()
        || input.campaign_ids.len() > 10
        || ids.len() != input.campaign_ids.len()
        || input.campaign_ids.contains(&0)
        || input.campaign_ids.iter().any(|id| *id > i64::MAX as u64)
        || ![7, 14, 30].contains(&((input.date_to - input.date_from).num_days() + 1))
        || input.date_to != closed
        || input.date_from
            < NaiveDate::from_ymd_opt(2010, 1, 1).ok_or(OptimizerError::InvalidInput)?
        || input.statistics_observed_at > input.as_of
        || input.composition_observed_at > input.as_of
        || input
            .target_drr_bps
            .is_some_and(|target| target == 0 || target > 10_000)
    {
        return Err(OptimizerError::InvalidInput);
    }
    Ok(())
}

fn accumulate_observed_day(
    day: &Value,
    sku: Option<u64>,
    metrics: &mut Metrics,
) -> Result<(), OptimizerError> {
    let m = if let Some(sku) = sku {
        day["products"]
            .as_array()
            .ok_or(OptimizerError::InvalidInput)?
            .iter()
            .find(|row| row["sku"].as_u64() == Some(sku))
            .map(|product| &product["metrics"])
    } else {
        Some(&day["metrics"])
    };
    let Some(m) = m else {
        return Ok(());
    };
    metrics.observed_days += 1;
    metrics.spend_minor = add(metrics.spend_minor, number(m, "spend_minor")?)?;
    metrics.clicks = add(metrics.clicks, number(m, "clicks")?)?;
    metrics.orders = add(metrics.orders, number(m, "orders")?)?;
    metrics.revenue_minor = add(metrics.revenue_minor, number(m, "revenue_minor")?)?;
    Ok(())
}

fn window(
    input: &RecommendationEvidence,
    days: &[&Value],
    sku: Option<u64>,
    n: u32,
) -> Result<Window, OptimizerError> {
    let from = input.date_to - Duration::days(i64::from(n) - 1);
    let mut metrics = Metrics::default();
    for day in days {
        let date = day["business_date"]
            .as_str()
            .ok_or(OptimizerError::InvalidInput)?
            .parse::<NaiveDate>()
            .map_err(|_| OptimizerError::InvalidInput)?;
        if date < from {
            continue;
        }
        // Use the actual time of rereading WB, not the time an old file is replayed.
        let mature_at = (date + Duration::days(4))
            .and_hms_opt(0, 0, 0)
            .ok_or(OptimizerError::InvalidInput)?
            .and_utc()
            - Duration::hours(3);
        if input.statistics_observed_at < mature_at {
            metrics.excluded_recent_days += 1;
            continue;
        }
        match day["state"].as_str() {
            Some("missing") => metrics.missing_days += 1,
            Some("no_data") => metrics.no_data_days += 1,
            Some("observed") if sku.is_some() && day["sku_reconciled"].as_bool() != Some(true) => {
                metrics.unallocated_days += 1;
            }
            Some("observed") => accumulate_observed_day(day, sku, &mut metrics)?,
            _ => return Err(OptimizerError::InvalidInput),
        }
    }
    metrics.drr_bps = if metrics.revenue_minor == 0 {
        None
    } else {
        Some(
            u64::try_from(
                u128::from(metrics.spend_minor) * 10_000 / u128::from(metrics.revenue_minor),
            )
            .map_err(|_| OptimizerError::Overflow)?,
        )
    };
    metrics.cpo_minor = (metrics.orders > 0).then(|| metrics.spend_minor / metrics.orders);
    Ok(Window {
        days: n,
        date_from: from,
        date_to: input.date_to,
        metrics,
    })
}

fn add(a: u64, b: u64) -> Result<u64, OptimizerError> {
    a.checked_add(b).ok_or(OptimizerError::Overflow)
}

fn decide(m: &Metrics, target: u32, reasons: &mut Vec<Reason>) -> (Action, Option<i32>) {
    if m.observed_days < 3
        || m.clicks < 30
        || (m.orders < 3 && !(m.orders == 0 && m.clicks >= 100 && m.spend_minor > 0))
    {
        reasons.push(Reason::InsufficientMatureObservations);
        return (Action::Hold, None);
    }
    if m.orders == 0 {
        reasons.push(Reason::SpendWithoutOrders);
        return (Action::ReviewDecrease, None);
    }
    if m.revenue_minor == 0 {
        reasons.push(Reason::InsufficientMatureObservations);
        return (Action::Hold, None);
    }
    if target == 0 {
        return (Action::Hold, None);
    }
    let spend = u128::from(m.spend_minor) * 10_000 * 10;
    let revenue_target = u128::from(m.revenue_minor) * u128::from(target);
    if spend > revenue_target * 11 {
        reasons.push(Reason::AboveTargetDrr);
        (Action::ReviewDecrease, Some(-500))
    } else if m.spend_minor > 0 && spend < revenue_target * 9 {
        reasons.push(Reason::BelowTargetDrr);
        (Action::TestIncrease, Some(500))
    } else {
        reasons.push(Reason::WithinTargetBand);
        (Action::Hold, None)
    }
}

#[cfg(test)]
mod tests;
