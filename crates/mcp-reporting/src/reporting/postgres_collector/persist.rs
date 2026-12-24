//! Insert a claimed snapshot and its facts in the caller’s transaction.

use super::{
    CollectedAdvertisingExpenseFact, CollectedAdvertisingFact, CollectedFacts,
    CollectedFinanceFact, CollectedPriceFact, CollectedSalesFact, CollectedSnapshot,
    CollectionClaim, PostgresCollectorError, SnapshotStatus, Transaction, as_i32, as_i64,
    collect_i64, collect_optional_i64, map_snapshot_insert_error, marketplace_name, replenishment,
    seller_stocks, sha256, snapshot_source_name,
};

pub(super) async fn persist_in_transaction(
    transaction: &Transaction<'_>,
    claim: &CollectionClaim,
    snapshot: &CollectedSnapshot,
) -> Result<i64, PostgresCollectorError> {
    let snapshot_id = insert_snapshot(transaction, claim, snapshot).await?;
    persist_snapshot_contents(transaction, snapshot_id, snapshot).await
}

pub(super) async fn persist_snapshot_contents(
    transaction: &Transaction<'_>,
    snapshot_id: i64,
    snapshot: &CollectedSnapshot,
) -> Result<i64, PostgresCollectorError> {
    let payload = serde_json::to_vec(snapshot).map_err(|_| PostgresCollectorError::InvalidInput)?;
    let payload_sha256 = sha256(&payload);
    let row_count =
        i32::try_from(snapshot.facts.len()).map_err(|_| PostgresCollectorError::InvalidInput)?;
    insert_facts(transaction, snapshot_id, &snapshot.facts).await?;
    insert_advertising_expenses(transaction, snapshot_id, &snapshot.advertising_expenses).await?;
    let status = match snapshot.status {
        SnapshotStatus::Succeeded => "succeeded",
        SnapshotStatus::Partial => "partial",
    };
    transaction
        .query_one(
            "UPDATE daily_reporting.source_snapshots \
                 SET status = $2, pagination_complete = $3, row_count = $4, \
                     payload_sha256 = $5, finished_at = clock_timestamp() \
                 WHERE id = $1 AND status = 'running' \
                 RETURNING id",
            &[
                &snapshot_id,
                &status,
                &snapshot.pagination_complete,
                &row_count,
                &payload_sha256,
            ],
        )
        .await
        .map_err(|_| PostgresCollectorError::Unavailable)?;
    Ok(snapshot_id)
}

async fn insert_advertising_expenses(
    transaction: &Transaction<'_>,
    snapshot_id: i64,
    facts: &[CollectedAdvertisingExpenseFact],
) -> Result<(), PostgresCollectorError> {
    if facts.is_empty() {
        return Ok(());
    }
    let business_dates = facts
        .iter()
        .map(|fact| fact.business_date)
        .collect::<Vec<_>>();
    let campaign_ids = facts
        .iter()
        .map(|fact| as_i64(fact.campaign_id))
        .collect::<Result<Vec<_>, _>>()?;
    let money_spent = facts
        .iter()
        .map(|fact| as_i64(fact.money_spent_minor))
        .collect::<Result<Vec<_>, _>>()?;
    let bonus_spent = facts
        .iter()
        .map(|fact| as_i64(fact.bonus_spent_minor))
        .collect::<Result<Vec<_>, _>>()?;
    let prepayment_spent = facts
        .iter()
        .map(|fact| as_i64(fact.prepayment_spent_minor))
        .collect::<Result<Vec<_>, _>>()?;
    transaction
        .execute(
            "INSERT INTO daily_reporting.advertising_expense_facts \
             (snapshot_id, business_date, campaign_id, money_spent_minor, \
              bonus_spent_minor, prepayment_spent_minor) \
             SELECT $1, batch.business_date, batch.campaign_id, batch.money_spent_minor, \
                    batch.bonus_spent_minor, batch.prepayment_spent_minor \
             FROM unnest($2::date[], $3::bigint[], $4::bigint[], $5::bigint[], \
                         $6::bigint[]) \
                  AS batch(business_date, campaign_id, money_spent_minor, \
                           bonus_spent_minor, prepayment_spent_minor)",
            &[
                &snapshot_id,
                &business_dates,
                &campaign_ids,
                &money_spent,
                &bonus_spent,
                &prepayment_spent,
            ],
        )
        .await
        .map_err(|_| PostgresCollectorError::Unavailable)?;
    Ok(())
}

async fn insert_snapshot(
    transaction: &Transaction<'_>,
    claim: &CollectionClaim,
    snapshot: &CollectedSnapshot,
) -> Result<i64, PostgresCollectorError> {
    let marketplace = marketplace_name(snapshot.marketplace);
    let source = snapshot_source_name(snapshot.facts.source());
    let row = transaction
        .query_opt(
            "INSERT INTO daily_reporting.source_snapshots \
                (account_id, marketplace, source, cutoff_at, source_as_of, \
                 period_start, period_end, collector_version, claim_id, claim_generation) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             ON CONFLICT (account_id, marketplace, source, cutoff_at) DO NOTHING \
             RETURNING id",
            &[
                &snapshot.account_id,
                &marketplace,
                &source,
                &snapshot.cutoff_at,
                &snapshot.source_as_of,
                &snapshot.period_start,
                &snapshot.period_end,
                &snapshot.collector_version,
                &claim.id,
                &claim.generation,
            ],
        )
        .await
        .map_err(|error| map_snapshot_insert_error(&error))?;
    row.map(|row| row.get(0))
        .ok_or(PostgresCollectorError::Conflict)
}

async fn insert_facts(
    transaction: &Transaction<'_>,
    snapshot_id: i64,
    facts: &CollectedFacts,
) -> Result<(), PostgresCollectorError> {
    match facts {
        CollectedFacts::Sales(facts) => insert_sales_facts(transaction, snapshot_id, facts).await?,
        CollectedFacts::Advertising(facts) => {
            insert_advertising_facts(transaction, snapshot_id, facts).await?;
        }
        CollectedFacts::Finance(facts) => {
            insert_finance_facts(transaction, snapshot_id, facts).await?;
        }
        CollectedFacts::Stocks(facts) => {
            seller_stocks::insert_fbw(transaction, snapshot_id, facts).await?;
        }
        CollectedFacts::SellerStocks(facts) => {
            seller_stocks::insert(transaction, snapshot_id, facts).await?;
        }
        CollectedFacts::ClusterStocks(facts) => {
            replenishment::insert_clusters(transaction, snapshot_id, facts).await?;
        }
        CollectedFacts::PostingMovement(facts) => {
            replenishment::insert_postings(transaction, snapshot_id, facts).await?;
        }
        CollectedFacts::Prices(facts) => {
            insert_price_facts(transaction, snapshot_id, facts).await?;
        }
    }
    Ok(())
}

async fn insert_sales_facts(
    transaction: &Transaction<'_>,
    snapshot_id: i64,
    facts: &[CollectedSalesFact],
) -> Result<(), PostgresCollectorError> {
    if facts.is_empty() {
        return Ok(());
    }
    let business_dates = facts
        .iter()
        .map(|fact| fact.business_date)
        .collect::<Vec<_>>();
    let skus = facts
        .iter()
        .map(|fact| as_i64(fact.sku))
        .collect::<Result<Vec<_>, _>>()?;
    let ordered_units = facts
        .iter()
        .map(|fact| as_i32(fact.ordered_units))
        .collect::<Result<Vec<_>, _>>()?;
    let operational_gmv = facts
        .iter()
        .map(|fact| as_i64(fact.operational_gmv_minor))
        .collect::<Result<Vec<_>, _>>()?;
    let cancelled_units = facts
        .iter()
        .map(|fact| fact.cancelled_units.map(as_i32).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    let returned_units = facts
        .iter()
        .map(|fact| fact.returned_units.map(as_i32).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    transaction
        .execute(
            "INSERT INTO daily_reporting.sales_facts \
             (snapshot_id, business_date, sku, ordered_units, operational_gmv_minor, \
              cancelled_units, returned_units) \
             SELECT $1, batch.business_date, batch.sku, batch.ordered_units, \
                    batch.operational_gmv_minor, batch.cancelled_units, batch.returned_units \
             FROM unnest($2::date[], $3::bigint[], $4::integer[], $5::bigint[], \
                         $6::integer[], $7::integer[]) \
                  AS batch(business_date, sku, ordered_units, operational_gmv_minor, \
                           cancelled_units, returned_units)",
            &[
                &snapshot_id,
                &business_dates,
                &skus,
                &ordered_units,
                &operational_gmv,
                &cancelled_units,
                &returned_units,
            ],
        )
        .await
        .map_err(|_| PostgresCollectorError::Unavailable)?;
    Ok(())
}

async fn insert_advertising_facts(
    transaction: &Transaction<'_>,
    snapshot_id: i64,
    facts: &[CollectedAdvertisingFact],
) -> Result<(), PostgresCollectorError> {
    if facts.is_empty() {
        return Ok(());
    }
    let business_dates = facts
        .iter()
        .map(|fact| fact.business_date)
        .collect::<Vec<_>>();
    let campaign_ids = collect_i64(facts.iter().map(|fact| fact.campaign_id))?;
    let skus = collect_i64(facts.iter().map(|fact| fact.sku))?;
    let impressions = collect_i64(facts.iter().map(|fact| fact.impressions))?;
    let clicks = collect_i64(facts.iter().map(|fact| fact.clicks))?;
    let spend = collect_i64(facts.iter().map(|fact| fact.spend_minor))?;
    let attributed_orders = facts
        .iter()
        .map(|fact| as_i32(fact.attributed_orders))
        .collect::<Result<Vec<_>, _>>()?;
    let attributed_revenue = collect_i64(facts.iter().map(|fact| fact.attributed_revenue_minor))?;
    let basket_additions = facts
        .iter()
        .map(|fact| as_i32(fact.basket_additions))
        .collect::<Result<Vec<_>, _>>()?;
    let model_orders = facts
        .iter()
        .map(|fact| as_i32(fact.model_attributed_orders))
        .collect::<Result<Vec<_>, _>>()?;
    let model_revenue = collect_i64(facts.iter().map(|fact| fact.model_attributed_revenue_minor))?;
    let product_prices = collect_i64(facts.iter().map(|fact| fact.product_price_minor))?;
    let average_cpc = collect_optional_i64(facts.iter().map(|fact| fact.average_cpc_minor))?;
    let cpm = collect_optional_i64(facts.iter().map(|fact| fact.cpm_minor))?;
    let cpl = collect_optional_i64(facts.iter().map(|fact| fact.cpl_minor))?;
    transaction
        .execute(
            "INSERT INTO daily_reporting.advertising_facts \
             (snapshot_id, business_date, campaign_id, sku, impressions, clicks, spend_minor, \
              attributed_orders, attributed_revenue_minor, basket_additions, \
              model_attributed_orders, model_attributed_revenue_minor, product_price_minor, \
              average_cpc_minor, cpm_minor, cpl_minor) \
             SELECT $1, batch.* \
             FROM unnest($2::date[], $3::bigint[], $4::bigint[], $5::bigint[], \
                         $6::bigint[], $7::bigint[], $8::integer[], $9::bigint[], \
                         $10::integer[], $11::integer[], $12::bigint[], $13::bigint[], \
                         $14::bigint[], $15::bigint[], $16::bigint[]) AS batch",
            &[
                &snapshot_id,
                &business_dates,
                &campaign_ids,
                &skus,
                &impressions,
                &clicks,
                &spend,
                &attributed_orders,
                &attributed_revenue,
                &basket_additions,
                &model_orders,
                &model_revenue,
                &product_prices,
                &average_cpc,
                &cpm,
                &cpl,
            ],
        )
        .await
        .map_err(|_| PostgresCollectorError::Unavailable)?;
    Ok(())
}

async fn insert_finance_facts(
    transaction: &Transaction<'_>,
    snapshot_id: i64,
    facts: &[CollectedFinanceFact],
) -> Result<(), PostgresCollectorError> {
    if facts.is_empty() {
        return Ok(());
    }
    let business_dates = facts
        .iter()
        .map(|fact| fact.business_date)
        .collect::<Vec<_>>();
    let skus = collect_optional_i64(facts.iter().map(|fact| fact.sku))?;
    let categories = facts
        .iter()
        .map(|fact| fact.category.as_str().to_owned())
        .collect::<Vec<_>>();
    let amounts = facts
        .iter()
        .map(|fact| fact.amount_minor)
        .collect::<Vec<_>>();
    let line_counts = facts
        .iter()
        .map(|fact| {
            i32::try_from(fact.line_count).map_err(|_| PostgresCollectorError::InvalidInput)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let unknown_counts = facts
        .iter()
        .map(|fact| {
            i32::try_from(fact.unknown_type_count).map_err(|_| PostgresCollectorError::InvalidInput)
        })
        .collect::<Result<Vec<_>, _>>()?;
    transaction
        .execute(
            "INSERT INTO daily_reporting.finance_facts \
             (snapshot_id, business_date, sku, category, amount_minor, line_count, \
              unknown_type_count) \
             SELECT $1, batch.* \
             FROM unnest($2::date[], $3::bigint[], $4::text[], $5::bigint[], \
                         $6::integer[], $7::integer[]) AS batch",
            &[
                &snapshot_id,
                &business_dates,
                &skus,
                &categories,
                &amounts,
                &line_counts,
                &unknown_counts,
            ],
        )
        .await
        .map_err(|_| PostgresCollectorError::Unavailable)?;
    Ok(())
}

async fn insert_price_facts(
    transaction: &Transaction<'_>,
    snapshot_id: i64,
    facts: &[CollectedPriceFact],
) -> Result<(), PostgresCollectorError> {
    if facts.is_empty() {
        return Ok(());
    }
    let skus = collect_i64(facts.iter().map(|fact| fact.sku))?;
    let prices = collect_i64(facts.iter().map(|fact| fact.price_minor))?;
    let old_prices = collect_optional_i64(facts.iter().map(|fact| fact.old_price_minor))?;
    transaction
        .execute(
            "INSERT INTO daily_reporting.price_facts \
             (snapshot_id, sku, price_minor, old_price_minor) \
             SELECT $1, batch.* \
             FROM unnest($2::bigint[], $3::bigint[], $4::bigint[]) AS batch",
            &[&snapshot_id, &skus, &prices, &old_prices],
        )
        .await
        .map_err(|_| PostgresCollectorError::Unavailable)?;
    Ok(())
}
