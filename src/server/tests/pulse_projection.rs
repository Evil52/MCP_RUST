use super::*;
use crate::reporting::{
    kpi::calculate_kpis,
    mcp_read::{ActionSeverity, DataCompletenessResult, ManagerActionKind},
};

fn action(sku: u64) -> ManagerAction {
    ManagerAction {
        sku: sku.to_string(),
        kind: ManagerActionKind::HighDrr,
        severity: if sku == 1 {
            ActionSeverity::Red
        } else {
            ActionSeverity::Yellow
        },
        observed: 2500,
        threshold: 1000,
        impact_minor: sku,
    }
}

#[test]
fn ranking_is_global_severity_first_and_ties_use_numeric_sku() {
    let mut actions = (1..=7)
        .map(|sku| RankedAction {
            account_id: format!("store_{sku}"),
            marketplace: ReportingMarketplace::Ozon,
            action: action(sku),
        })
        .collect::<Vec<_>>();
    actions.push(RankedAction {
        account_id: "store_7".into(),
        marketplace: ReportingMarketplace::Ozon,
        action: ManagerAction {
            sku: "10".into(),
            ..action(7)
        },
    });
    rank(&mut actions);
    assert_eq!(
        actions
            .iter()
            .map(|row| row.action.sku.as_str())
            .collect::<Vec<_>>(),
        ["1", "7", "10", "6", "5"]
    );
}

#[test]
fn incomplete_or_cross_account_publications_never_contribute_actions() {
    let cutoff = "2026-08-20T03:00:00Z".parse::<DateTime<Utc>>().unwrap();
    let scope = AccountScope::new("one".into(), ReportingMarketplace::Ozon).unwrap();
    let snapshot = |account: &str, state, allowed, units| {
        let mut kpis = KpiValues::from(calculate_kpis(&[], &[]).unwrap());
        kpis.ordered_units = units;
        MorningSnapshot {
            completeness: DataCompletenessResult {
                account_id: account.to_owned(),
                marketplace: scope.marketplace().into(),
                cutoff_at: Some(cutoff.to_rfc3339()),
                state,
                recommendations_allowed: allowed,
                sources: vec![],
            },
            kpis: Some(kpis),
            actions: vec![action(1)],
        }
    };
    let mut actions = vec![];
    let mut project = |snap| project_day(&scope, cutoff, Some(snap), Some(&mut actions));
    assert!(matches!(
        project(snapshot("other", DataState::Complete, true, 1)),
        Err(ReportingReadError::InvalidPublishedData)
    ));
    for state in [DataState::Partial, DataState::Unavailable] {
        let row = project(snapshot("one", state, true, 1)).unwrap();
        assert!(row.kpis.is_none() && !row.recommendations_allowed);
    }
    let today = project(snapshot("one", DataState::Complete, false, 2)).unwrap();
    let prior = project(snapshot("one", DataState::Complete, false, 5)).unwrap();
    assert!(actions.is_empty());
    let delta = Delta::between(&today, &prior).unwrap();
    assert_eq!(delta.ordered_units, Some(-3));
    assert_eq!(delta.drr_bps, None);
    assert_eq!(difference(u64::MAX, 0), None);
}
