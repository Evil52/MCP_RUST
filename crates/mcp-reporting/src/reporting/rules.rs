use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

const MAX_RULE_INPUTS: usize = 10_000;
const MAX_ACTIONS: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    Yellow,
    Red,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ProblemKind {
    AdvertisedWithoutStock,
    Stockout,
    LowStockCover,
    SpendWithoutOrders,
    HighDrr,
    WbFbwStockout,
    WbFbwStockoutWithAdSpend,
    WbFbwLowStockCover,
}

/// The warehouses observed by the stock input, never inferred from ad spend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StockScope {
    AllObservedWarehouses,
    WbFbw,
    /// Legacy mixed WB inventory cannot support an FBW-only stock decision.
    Unknown,
}

/// Server-side thresholds, never supplied by a tool caller. Each missing
/// threshold disables only the rule that needs it.
#[derive(Debug, Default)]
pub struct ReportRules(BTreeMap<String, AccountRules>);

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AccountRules {
    account_id: String,
    pub lead_time_days: Option<std::num::NonZeroU16>,
    pub target_drr_bps: Option<std::num::NonZeroU64>,
    pub target_cpo_minor: Option<std::num::NonZeroU64>,
    pub store_min_ad_spend_minor: Option<std::num::NonZeroU64>,
}

#[derive(Debug, thiserror::Error)]
#[error("MCP_REPORT_RULES must contain unique account IDs and positive integer thresholds")]
pub struct InvalidReportRules;

impl ReportRules {
    pub fn parse(json: &str) -> Result<Self, InvalidReportRules> {
        let entries: Vec<AccountRules> =
            serde_json::from_str(json).map_err(|_| InvalidReportRules)?;
        let mut rules = Self::default();
        for entry in entries {
            if !valid_account_id(&entry.account_id)
                || rules.0.insert(entry.account_id.clone(), entry).is_some()
            {
                return Err(InvalidReportRules);
            }
        }
        Ok(rules)
    }

    pub(super) fn for_account(&self, account_id: &str) -> Option<&AccountRules> {
        self.0.get(account_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleInput {
    pub account_id: String,
    pub sku: u64,
    pub sellable_stock: Option<u64>,
    pub stock_scope: StockScope,
    pub sold_units: u64,
    pub sales_window_days: u8,
    pub sales_gmv_minor: u64,
    pub lead_time_days: Option<u16>,
    pub ad_clicks: u64,
    pub ad_spend_minor: u64,
    pub attributed_orders: u64,
    pub attributed_revenue_minor: u64,
    pub store_min_ad_spend_minor: Option<u64>,
    pub target_cpo_minor: Option<u64>,
    pub target_drr_bps: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorityProblem {
    pub account_id: String,
    pub sku: u64,
    pub kind: ProblemKind,
    pub severity: Severity,
    pub observed: u64,
    pub threshold: u64,
    pub impact_minor: u64,
}

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum RuleError {
    #[error("daily report rule input is invalid")]
    InvalidInput,
    #[error("daily report rule input contains a duplicate account/SKU pair")]
    DuplicateSku,
}

pub fn priority_problems(
    inputs: &[RuleInput],
    recommendations_allowed: bool,
) -> Result<Vec<PriorityProblem>, RuleError> {
    if inputs.len() > MAX_RULE_INPUTS {
        return Err(RuleError::InvalidInput);
    }
    if !recommendations_allowed {
        return Ok(Vec::new());
    }
    let mut seen = BTreeSet::new();
    let mut problems = Vec::new();
    for input in inputs {
        validate(input)?;
        if !seen.insert((input.account_id.as_str(), input.sku)) {
            return Err(RuleError::DuplicateSku);
        }
        if let Some(item) = stock_problem(input) {
            problems.push(item);
        }
        if let Some(item) = spend_without_orders(input) {
            problems.push(item);
        }
        if let Some(item) = high_drr(input) {
            problems.push(item);
        }
    }
    problems.sort_by_key(|problem| {
        (
            Reverse(problem.severity),
            Reverse(problem.impact_minor),
            problem.account_id.clone(),
            problem.sku,
            problem.kind,
        )
    });
    problems.truncate(MAX_ACTIONS);
    Ok(problems)
}

fn validate(input: &RuleInput) -> Result<(), RuleError> {
    if !valid_account_id(&input.account_id)
        || input.sku == 0
        || !(1..=31).contains(&input.sales_window_days)
        || input.lead_time_days == Some(0)
        || input.store_min_ad_spend_minor == Some(0)
        || input.target_cpo_minor == Some(0)
        || input.target_drr_bps == Some(0)
    {
        Err(RuleError::InvalidInput)
    } else {
        Ok(())
    }
}

fn valid_account_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn stock_problem(input: &RuleInput) -> Option<PriorityProblem> {
    if input.stock_scope == StockScope::Unknown {
        return None;
    }
    let stock = input.sellable_stock?;
    if stock == 0 && input.sold_units >= 3 {
        let kind = match (input.stock_scope, input.ad_spend_minor > 0) {
            (StockScope::WbFbw, true) => ProblemKind::WbFbwStockoutWithAdSpend,
            (StockScope::WbFbw, false) => ProblemKind::WbFbwStockout,
            (_, true) => ProblemKind::AdvertisedWithoutStock,
            (_, false) => ProblemKind::Stockout,
        };
        return Some(PriorityProblem {
            account_id: input.account_id.clone(),
            sku: input.sku,
            kind,
            severity: Severity::Red,
            observed: 0,
            threshold: 1,
            impact_minor: input.sales_gmv_minor.max(input.ad_spend_minor),
        });
    }
    if stock == 0 || input.sold_units == 0 {
        return None;
    }
    let lead_time = u128::from(input.lead_time_days?);
    let cover_left = u128::from(stock) * u128::from(input.sales_window_days);
    let red_limit = u128::from(input.sold_units) * lead_time;
    let yellow_limit = u128::from(input.sold_units) * (lead_time + 3);
    let severity = if cover_left <= red_limit {
        Severity::Red
    } else if cover_left <= yellow_limit {
        Severity::Yellow
    } else {
        return None;
    };
    Some(PriorityProblem {
        account_id: input.account_id.clone(),
        sku: input.sku,
        kind: if input.stock_scope == StockScope::WbFbw {
            ProblemKind::WbFbwLowStockCover
        } else {
            ProblemKind::LowStockCover
        },
        severity,
        observed: u64::try_from(
            ((cover_left * 10) / u128::from(input.sold_units)).min(u128::from(u64::MAX)),
        )
        .expect("stock cover is clamped to u64"),
        threshold: u64::from(input.lead_time_days?) * 10,
        impact_minor: input.sales_gmv_minor,
    })
}

fn spend_without_orders(input: &RuleInput) -> Option<PriorityProblem> {
    let minimum = input.store_min_ad_spend_minor?;
    if input.attributed_orders != 0 {
        return None;
    }
    // Without an approved target CPO there is no "twice the target" level, so
    // the store minimum is the only defensible red threshold; the click count
    // still separates red from yellow. Overflow saturates upward so a huge
    // target can never lower the bar.
    let red_spend = input
        .target_cpo_minor
        .map_or(minimum, |target| target.saturating_mul(2).max(minimum));
    let severity = if input.ad_clicks >= 20 && input.ad_spend_minor >= red_spend {
        Severity::Red
    } else if input.ad_clicks >= 10 && input.ad_spend_minor >= minimum {
        Severity::Yellow
    } else {
        return None;
    };
    Some(PriorityProblem {
        account_id: input.account_id.clone(),
        sku: input.sku,
        kind: ProblemKind::SpendWithoutOrders,
        severity,
        observed: input.ad_spend_minor,
        threshold: if severity == Severity::Red {
            red_spend
        } else {
            minimum
        },
        impact_minor: input.ad_spend_minor,
    })
}

fn high_drr(input: &RuleInput) -> Option<PriorityProblem> {
    let target = input.target_drr_bps?;
    if input.attributed_revenue_minor == 0 {
        return None;
    }
    // Rounded exactly like `kpi::percentage`, so the DRR printed in the report
    // and the DRR this rule compares against a threshold can never differ.
    let revenue = u128::from(input.attributed_revenue_minor);
    let current = u64::try_from(
        ((u128::from(input.ad_spend_minor) * 10_000 + revenue / 2) / revenue)
            .min(u128::from(u64::MAX)),
    )
    .expect("DRR is clamped to u64");
    let severity = if u128::from(current) * 2 > u128::from(target) * 3
        && current >= target.saturating_add(500)
    {
        Severity::Red
    } else if u128::from(current) * 5 > u128::from(target) * 6
        && current >= target.saturating_add(300)
    {
        Severity::Yellow
    } else {
        return None;
    };
    Some(PriorityProblem {
        account_id: input.account_id.clone(),
        sku: input.sku,
        kind: ProblemKind::HighDrr,
        severity,
        observed: current,
        threshold: target,
        impact_minor: input.ad_spend_minor,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(sku: u64) -> RuleInput {
        RuleInput {
            account_id: "ozon_store".to_owned(),
            sku,
            sellable_stock: Some(100),
            stock_scope: StockScope::AllObservedWarehouses,
            sold_units: 10,
            sales_window_days: 14,
            sales_gmv_minor: 100_000,
            lead_time_days: Some(3),
            ad_clicks: 0,
            ad_spend_minor: 0,
            attributed_orders: 0,
            attributed_revenue_minor: 0,
            store_min_ad_spend_minor: Some(500),
            target_cpo_minor: Some(1_000),
            target_drr_bps: Some(1_000),
        }
    }

    #[test]
    fn rules_prioritize_at_most_five_actions_and_keep_numeric_evidence() {
        let mut values = (1..=7).map(input).collect::<Vec<_>>();
        for (index, value) in values.iter_mut().enumerate() {
            value.sellable_stock = Some(0);
            value.sold_units = 3;
            value.sales_gmv_minor = 0;
            value.ad_spend_minor = (index as u64 + 1) * 1_000;
        }
        let problems = priority_problems(&values, true).unwrap();
        assert_eq!(problems.len(), 5);
        assert_eq!(problems[0].sku, 7);
        assert_eq!(problems[0].account_id, "ozon_store");
        assert_eq!(problems[0].kind, ProblemKind::AdvertisedWithoutStock);
        assert_eq!(problems[0].severity, Severity::Red);
        assert_eq!(problems[0].observed, 0);
        assert_eq!(problems[0].threshold, 1);
    }

    #[test]
    fn no_lead_time_means_no_implicit_cover_threshold() {
        let mut row = input(1);
        row.sellable_stock = Some(1);
        row.lead_time_days = None;
        assert!(priority_problems(&[row], true).unwrap().is_empty());
    }

    #[test]
    fn stock_advertising_and_drr_boundaries_are_exact() {
        let mut stock = input(1);
        stock.sellable_stock = Some(3);
        stock.sold_units = 14;
        let mut ads = input(2);
        ads.ad_clicks = 20;
        ads.ad_spend_minor = 2_000;
        let mut drr = input(3);
        drr.ad_spend_minor = 1_600;
        drr.attributed_orders = 1;
        drr.ad_clicks = 1;
        drr.attributed_revenue_minor = 10_000;
        let problems = priority_problems(&[stock, ads, drr], true).unwrap();
        assert!(
            problems
                .iter()
                .any(|p| p.kind == ProblemKind::LowStockCover && p.severity == Severity::Red)
        );
        assert!(
            problems
                .iter()
                .any(|p| p.kind == ProblemKind::SpendWithoutOrders && p.severity == Severity::Red)
        );
        assert!(
            problems
                .iter()
                .any(|p| p.kind == ProblemKind::HighDrr && p.severity == Severity::Red)
        );

        let mut yellow = input(4);
        yellow.sellable_stock = Some(5);
        yellow.sold_units = 14;
        yellow.ad_clicks = 10;
        yellow.ad_spend_minor = 500;
        yellow.attributed_revenue_minor = 5_000;
        let yellow_problems = priority_problems(&[yellow], true).unwrap();
        assert!(
            yellow_problems
                .iter()
                .any(|p| p.severity == Severity::Yellow)
        );

        let mut plain_stockout = input(5);
        plain_stockout.sellable_stock = Some(0);
        plain_stockout.sold_units = 3;
        let mut yellow_drr = input(6);
        yellow_drr.ad_clicks = 1;
        yellow_drr.ad_spend_minor = 1_301;
        yellow_drr.attributed_orders = 1;
        yellow_drr.attributed_revenue_minor = 10_000;
        let boundary_problems = priority_problems(&[plain_stockout, yellow_drr], true).unwrap();
        assert!(boundary_problems.iter().any(|problem| {
            problem.kind == ProblemKind::Stockout && problem.severity == Severity::Red
        }));
        assert!(boundary_problems.iter().any(|problem| {
            problem.kind == ProblemKind::HighDrr && problem.severity == Severity::Yellow
        }));
    }

    #[test]
    fn incomplete_data_and_invalid_or_duplicate_inputs_fail_closed() {
        assert!(priority_problems(&[input(1)], false).unwrap().is_empty());
        assert_eq!(
            priority_problems(&[input(1), input(1)], true),
            Err(RuleError::DuplicateSku)
        );
        let same_sku_different_account = RuleInput {
            account_id: "second_store".to_owned(),
            ..input(1)
        };
        assert_eq!(
            priority_problems(&[input(1), same_sku_different_account], true)
                .unwrap()
                .len(),
            0
        );
        for invalid in [
            RuleInput {
                account_id: "bad account".to_owned(),
                ..input(1)
            },
            RuleInput { sku: 0, ..input(1) },
            RuleInput {
                sales_window_days: 0,
                ..input(1)
            },
            RuleInput {
                lead_time_days: Some(0),
                ..input(1)
            },
            RuleInput {
                target_cpo_minor: Some(0),
                ..input(1)
            },
            RuleInput {
                target_drr_bps: Some(0),
                ..input(1)
            },
        ] {
            assert_eq!(
                priority_problems(&[invalid], true),
                Err(RuleError::InvalidInput)
            );
        }
        assert_eq!(
            priority_problems(&vec![input(1); MAX_RULE_INPUTS + 1], true),
            Err(RuleError::InvalidInput)
        );
    }

    #[test]
    fn attributed_orders_above_clicks_do_not_block_stock_recommendations() {
        // Published Ozon attribution may include multiple orders per click
        // or orders whose click falls outside the selected reporting day.
        let mut sold_out = input(2_892_296_920);
        sold_out.sellable_stock = Some(0);
        sold_out.sold_units = 4;
        sold_out.ad_clicks = 0;
        sold_out.attributed_orders = 4;
        let problems = priority_problems(&[sold_out], true).unwrap();
        assert_eq!(problems.len(), 1);
        assert_eq!(problems[0].kind, ProblemKind::Stockout);
    }

    /// Without an approved target CPO the store minimum is the red threshold.
    /// Falling back to `u64::MAX` instead made red unreachable, so a product
    /// burning ad spend with no attributed order could only ever be yellow.
    #[test]
    fn spend_without_orders_stays_gradable_without_a_target_cpo() {
        let mut without_target = input(1);
        without_target.target_cpo_minor = None;
        without_target.ad_clicks = 20;
        without_target.ad_spend_minor = 500;
        let problems = priority_problems(&[without_target.clone()], true).unwrap();
        assert_eq!(problems.len(), 1);
        assert_eq!(problems[0].kind, ProblemKind::SpendWithoutOrders);
        assert_eq!(problems[0].severity, Severity::Red);
        assert_eq!(problems[0].threshold, 500);

        let mut yellow = without_target.clone();
        yellow.ad_clicks = 10;
        let problems = priority_problems(&[yellow], true).unwrap();
        assert_eq!(problems[0].severity, Severity::Yellow);

        // A target CPO whose doubling overflows must never lower the bar.
        let mut overflowing = without_target;
        overflowing.target_cpo_minor = Some(u64::MAX);
        assert!(
            priority_problems(&[overflowing], true)
                .unwrap()
                .iter()
                .all(|problem| problem.severity != Severity::Red)
        );
    }

    /// The rule must compare the same rounded DRR the report prints, otherwise
    /// a report can show the threshold while the rule silently stayed below it.
    #[test]
    fn high_drr_rounds_exactly_like_the_report_kpi() {
        let mut input = input(1);
        input.target_drr_bps = Some(1_000);
        input.ad_clicks = 1;
        input.attributed_orders = 1;
        // 1499 / 10000 = 14.99% floored to 1499 bps, rounded to 1500 bps.
        input.ad_spend_minor = 1_499;
        input.attributed_revenue_minor = 10_000;
        let problems = priority_problems(&[input], true).unwrap();
        assert_eq!(problems[0].kind, ProblemKind::HighDrr);
        assert_eq!(problems[0].observed, 1_499);
    }

    #[test]
    fn quiet_products_do_not_generate_actions() {
        let mut quiet = input(1);
        quiet.sold_units = 0;
        quiet.sellable_stock = Some(0);
        quiet.target_cpo_minor = None;
        quiet.target_drr_bps = None;
        assert!(priority_problems(&[quiet], true).unwrap().is_empty());
    }
}
