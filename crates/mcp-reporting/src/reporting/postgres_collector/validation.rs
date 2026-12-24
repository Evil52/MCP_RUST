//! Validate all facts before publishing a snapshot.

use super::{
    CollectedAdvertisingExpenseFact, CollectedFacts, PostgresCollectorError, ensure_unique,
    fits_i32, fits_i64, replenishment, sales_validation, seller_stocks,
};

pub(super) fn validate_facts(facts: &CollectedFacts) -> Result<(), PostgresCollectorError> {
    match facts {
        CollectedFacts::Sales(facts) => sales_validation::validate(facts),
        CollectedFacts::Advertising(facts) => ensure_unique(
            facts,
            |fact| (fact.business_date, fact.campaign_id, fact.sku),
            |fact| {
                fact.campaign_id > 0
                    && fits_i64(fact.campaign_id)
                    && fits_i64(fact.sku)
                    && fits_i64(fact.impressions)
                    && fits_i64(fact.clicks)
                    && fact.clicks <= fact.impressions
                    && fits_i64(fact.spend_minor)
                    && fits_i32(fact.attributed_orders)
                    && fits_i64(fact.attributed_revenue_minor)
                    && fits_i64(fact.basket_additions)
                    && fits_i32(fact.model_attributed_orders)
                    && fits_i64(fact.model_attributed_revenue_minor)
                    && fits_i64(fact.product_price_minor)
                    && fact.average_cpc_minor.is_none_or(fits_i64)
                    && fact.cpm_minor.is_none_or(fits_i64)
                    && fact.cpl_minor.is_none_or(fits_i64)
            },
        ),
        CollectedFacts::Finance(facts) => ensure_unique(
            facts,
            |fact| (fact.business_date, fact.sku, fact.category),
            |fact| {
                fact.sku.is_none_or(|sku| sku > 0)
                    && fact.line_count > 0
                    && fact.unknown_type_count <= fact.line_count
            },
        ),
        CollectedFacts::SellerStocks(facts) => seller_stocks::validate(facts),
        CollectedFacts::ClusterStocks(facts) => replenishment::validate_clusters(facts),
        CollectedFacts::PostingMovement(facts) => replenishment::validate_postings(facts),
        CollectedFacts::Stocks(facts) => ensure_unique(
            facts,
            |fact| (fact.sku, fact.warehouse_id.as_str()),
            |fact| {
                fact.sku > 0
                    && fits_i64(fact.sku)
                    && fits_i32(fact.sellable_units)
                    && fact.present_units.is_none_or(fits_i32)
                    && fact.reserved_units.is_none_or(fits_i32)
                    && fact.reserved_units.is_none_or(|reserved| {
                        fact.present_units
                            .is_some_and(|present| reserved <= present)
                    })
                    && !fact.warehouse_id.is_empty()
                    && fact.warehouse_id.len() <= 128
                    && fact.warehouse_id.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-')
                    })
            },
        ),
        CollectedFacts::Prices(facts) => ensure_unique(
            facts,
            |fact| fact.sku,
            |fact| {
                fact.sku > 0
                    && fits_i64(fact.sku)
                    && fits_i64(fact.price_minor)
                    && fact
                        .old_price_minor
                        .is_none_or(|old| old >= fact.price_minor && fits_i64(old))
            },
        ),
    }
}

pub(super) fn validate_advertising_expenses(
    facts: &[CollectedAdvertisingExpenseFact],
) -> Result<(), PostgresCollectorError> {
    ensure_unique(
        facts,
        |fact| (fact.business_date, fact.campaign_id),
        |fact| {
            fact.campaign_id > 0
                && fits_i64(fact.campaign_id)
                && fits_i64(fact.money_spent_minor)
                && fits_i64(fact.bonus_spent_minor)
                && fits_i64(fact.prepayment_spent_minor)
        },
    )
}
