//! Strict WB Fullstats normalization and per-SKU counter diagnostics.
use std::collections::BTreeMap;

use chrono::NaiveDate;
use serde_json::{Map, Value};

use super::{
    MAX_ROWS, WbReportParseError, array, campaign_day::campaign_day_product_rows, date,
    ensure_positive, field, minor, object, optional_unsigned, unsigned,
};
use crate::reporting::postgres_collector::CollectedAdvertisingFact;

pub fn parse_promotion_stats(
    response: &Value,
) -> Result<Vec<CollectedAdvertisingFact>, WbReportParseError> {
    // WB returns a JSON `null` body for a successful fullstats request when
    // none of the requested campaigns has statistics in the selected period.
    if response.is_null() {
        return Ok(Vec::new());
    }
    let mut totals = BTreeMap::new();
    if let Some(rows) = response.get("rows") {
        parse_flat_rows(array(rows)?, &mut totals)?;
    } else {
        parse_archived_campaigns(array(response)?, &mut totals)?;
    }
    if totals.len() > MAX_ROWS {
        return Err(WbReportParseError::TooManyRows);
    }
    totals
        .into_iter()
        .map(|((business_date, campaign_id, sku), value)| {
            if value.clicks > value.impressions {
                tracing::warn!(
                    %business_date,
                    campaign_id,
                    sku,
                    impressions = value.impressions,
                    clicks = value.clicks,
                    "WB promotion counters are inconsistent"
                );
                return Err(WbReportParseError::InconsistentAdvertisingCounts);
            }
            Ok(CollectedAdvertisingFact {
                business_date,
                campaign_id,
                sku,
                impressions: value.impressions,
                clicks: value.clicks,
                spend_minor: value.spend_minor,
                attributed_orders: value.orders,
                attributed_revenue_minor: value.revenue_minor,
                basket_additions: 0,
                model_attributed_orders: 0,
                model_attributed_revenue_minor: 0,
                product_price_minor: 0,
                average_cpc_minor: None,
                cpm_minor: None,
                cpl_minor: None,
            })
        })
        .collect()
}

#[derive(Default, PartialEq, Eq)]
struct AdvertisingTotals {
    impressions: u64,
    clicks: u64,
    spend_minor: u64,
    orders: u64,
    revenue_minor: u64,
}

fn parse_campaign_day(
    day: &Map<String, Value>,
    campaign_id: u64,
    totals: &mut BTreeMap<(NaiveDate, u64, u64), AdvertisingTotals>,
) -> Result<(), WbReportParseError> {
    let product_rows = campaign_day_product_rows(day)?;
    if product_rows.is_empty() {
        add_advertising_row(day, campaign_id, 0, totals)
    } else {
        let mut products = BTreeMap::new();
        for row in product_rows {
            let sku = unsigned(field(row, "nmId")?)?;
            ensure_positive(sku)?;
            add_advertising_row_with_date(
                row,
                field(day, "date")?,
                campaign_id,
                sku,
                &mut products,
            )?;
        }
        if products
            .values()
            .any(|value| value.clicks > value.impressions)
        {
            // Retain a campaign total only when all additive counters reconcile.
            // sku=0 means unallocated; SKU optimizers already reject it.
            let mut campaign = BTreeMap::new();
            add_advertising_row(day, campaign_id, 0, &mut campaign)
                .map_err(|_| WbReportParseError::InconsistentAdvertisingCounts)?;
            let authoritative = campaign.values().next().ok_or(WbReportParseError::Shape)?;
            let mut sum = AdvertisingTotals::default();
            for value in products.values() {
                sum.merge(value)?;
            }
            if authoritative.clicks > authoritative.impressions || sum != *authoritative {
                return Err(WbReportParseError::InconsistentAdvertisingCounts);
            }
            tracing::warn!(campaign_id, business_date = ?field(day, "date")?,
                "WB inconsistent SKU counters reconciled as unallocated campaign-day totals");
            products = campaign;
        }
        for (key, value) in products {
            totals.entry(key).or_default().merge(&value)?;
        }
        Ok(())
    }
}

fn add_advertising_row(
    row: &Map<String, Value>,
    campaign_id: u64,
    sku: u64,
    totals: &mut BTreeMap<(NaiveDate, u64, u64), AdvertisingTotals>,
) -> Result<(), WbReportParseError> {
    add_advertising_row_with_date(row, field(row, "date")?, campaign_id, sku, totals)
}

fn add_advertising_row_with_date(
    row: &Map<String, Value>,
    date_value: &Value,
    campaign_id: u64,
    sku: u64,
    totals: &mut BTreeMap<(NaiveDate, u64, u64), AdvertisingTotals>,
) -> Result<(), WbReportParseError> {
    let key = (date(date_value)?, campaign_id, sku);
    let value = totals.entry(key).or_default();
    value.impressions = checked_add(value.impressions, unsigned(field(row, "views")?)?)?;
    value.clicks = checked_add(value.clicks, unsigned(field(row, "clicks")?)?)?;
    value.spend_minor = checked_add(value.spend_minor, minor(field(row, "sum")?)?)?;
    value.orders = checked_add(value.orders, unsigned(field(row, "orders")?)?)?;
    let revenue = match row.get("sum_price") {
        Some(value) => value,
        None => field(row, "sumPrice")?,
    };
    value.revenue_minor = checked_add(value.revenue_minor, minor(revenue)?)?;
    Ok(())
}

fn checked_add(left: u64, right: u64) -> Result<u64, WbReportParseError> {
    left.checked_add(right).ok_or(WbReportParseError::Value)
}

impl AdvertisingTotals {
    fn merge(&mut self, value: &Self) -> Result<(), WbReportParseError> {
        self.impressions = checked_add(self.impressions, value.impressions)?;
        self.clicks = checked_add(self.clicks, value.clicks)?;
        self.spend_minor = checked_add(self.spend_minor, value.spend_minor)?;
        self.orders = checked_add(self.orders, value.orders)?;
        self.revenue_minor = checked_add(self.revenue_minor, value.revenue_minor)?;
        Ok(())
    }
}

type ProductTotals = BTreeMap<(NaiveDate, u64, u64), AdvertisingTotals>;

/// Offline evidence and previously stored observations may contain nested days.
/// This parser never makes a request to a retired API.
fn parse_archived_campaigns(
    campaigns: &[Value],
    totals: &mut ProductTotals,
) -> Result<(), WbReportParseError> {
    for campaign in campaigns {
        let campaign = object(campaign)?;
        let campaign_id = unsigned(
            campaign
                .get("advertId")
                .or_else(|| campaign.get("advert_id"))
                .ok_or(WbReportParseError::Shape)?,
        )?;
        ensure_positive(campaign_id)?;
        if let Some(days) = campaign.get("days") {
            for day in array(days)? {
                parse_campaign_day(object(day)?, campaign_id, totals)?;
            }
        } else if let Some(stats) = campaign.get("stats") {
            for row in array(stats)? {
                let row = object(row)?;
                let sku = optional_unsigned(row.get("nm_id"))?.unwrap_or(0);
                add_advertising_row(row, campaign_id, sku, totals)?;
            }
        } else {
            return Err(WbReportParseError::Shape);
        }
    }
    Ok(())
}

fn parse_flat_rows(rows: &[Value], totals: &mut ProductTotals) -> Result<(), WbReportParseError> {
    use WbReportParseError::Value as Invalid;
    if rows.len() > MAX_ROWS {
        return Err(WbReportParseError::TooManyRows);
    }
    let mut seen = std::collections::BTreeSet::new();
    for row in rows {
        let row = object(row)?;
        let campaign = unsigned(field(row, "advertId")?)?;
        let sku = unsigned(field(row, "nmId")?)?;
        ensure_positive(campaign)?;
        ensure_positive(sku)?;
        let day = field(row, "date")?;
        let key = (date(day)?, campaign, sku);
        let placement = field(row, "placement")?.as_str().ok_or(Invalid)?;
        let conversion = field(row, "conversionType")?.as_str().ok_or(Invalid)?;
        if field(row, "currency")? != "RUB"
            || day.as_str().is_none_or(|s| s.len() != 10)
            || placement.trim().is_empty()
            || !seen.insert((key, placement, conversion))
        {
            return Err(Invalid);
        }
        let mut delta = AdvertisingTotals {
            orders: unsigned(field(row, "orders")?)?,
            revenue_minor: minor(field(row, "sumPrice")?)?,
            ..Default::default()
        };
        match conversion {
            "direct" => {
                delta.impressions = unsigned(field(row, "views")?)?;
                delta.clicks = unsigned(field(row, "clicks")?)?;
                delta.spend_minor = minor(field(row, "sum")?)?;
            }
            // Indirect conversions contribute orders and revenue only.
            "associated" | "multicard" => {}
            _ => return Err(Invalid),
        }
        totals.entry(key).or_default().merge(&delta)?;
    }
    Ok(())
}
