//! Strict normalization of the read-only Ozon Seller responses used by daily
//! reports.
//!
//! This module parses only fixed read-only contracts whose response envelopes
//! have been verified against bounded live reads: sales analytics, real
//! warehouse stock, current prices and Performance SKU statistics. It performs
//! no I/O and never resolves credentials; the network adapter must pass its
//! responses through these functions before a snapshot can be persisted.

mod sales;
mod warehouses;
pub(super) use sales::parse_sales_control_totals;
pub use sales::sales_request;
pub use warehouses::{next_warehouse_stock_cursor, parse_warehouse_stock_page};

use chrono::NaiveDate;
use serde_json::Value;
use thiserror::Error;

use super::postgres_collector::{
    CollectedAdvertisingExpenseFact, CollectedAdvertisingFact, CollectedPriceFact,
    CollectedSalesFact, CollectedStockFact,
};

const MAX_PAGE_ROWS: usize = 1_000;
// SKU statistics are returned as one non-paginated campaign×SKU dataset.
// The Performance client already enforces a 2 MiB decoded-body ceiling; this
// higher parser guard keeps direct callers bounded without rejecting normal
// stores that legitimately have more than 1,000 advertised SKUs.
const MAX_PERFORMANCE_SKU_ROWS: usize = 20_000;
// Product stocks and prices may include a much larger nested structure than
// analytics rows. Keep their requested page small enough that a legitimate
// response remains well below the client's 2 MiB decoded-body ceiling.
const PRODUCT_PAGE_ROWS: usize = 100;
const MAX_CURSOR_BYTES: usize = 4_096;
const MAX_CAMPAIGN_TITLE_BYTES: usize = 512;

pub mod stocks;
pub use stocks::parse_stock_page;

#[cfg(test)]
mod stock_tests;

/// One campaign-day aggregate from the verified Ozon Performance daily
/// statistics response.
///
/// This is deliberately not a `CollectedAdvertisingFact`:
/// the endpoint has no SKU dimension, so treating a campaign aggregate as a
/// per-SKU fact would produce a false attribution in a manager report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OzonPerformanceDailyCampaignFact {
    pub business_date: NaiveDate,
    pub campaign_id: u64,
    pub campaign_title: String,
    pub impressions: u64,
    pub clicks: u64,
    pub spend_minor: u64,
    pub attributed_orders: u64,
    pub attributed_revenue_minor: u64,
}

/// One exact Seller API request approved for the daily-report Ozon source.
///
/// The network runtime must submit it through [`crate::ozon::OzonClient`],
/// whose fixed read-only allowlist is the final egress control.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OzonReportRequest {
    pub path: &'static str,
    pub payload: Value,
}

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum OzonReportParseError {
    #[error("Ozon report response has an unsupported shape")]
    Shape,
    #[error("Ozon report response has an invalid value")]
    Value,
    #[error("Ozon report response is too large")]
    TooManyRows,
    #[error("Ozon report response has an unsupported currency")]
    Currency,
}

/// Builds one cursor page for the two warehouse-granular stock sources.
///
/// The endpoint is selected from a fixed pair so callers cannot use this
/// helper to smuggle an arbitrary Seller API path through the report source.
///
/// # Panics
///
/// Panics if the statically constructed request payload is not a JSON object.
pub fn warehouse_stock_page_request(
    path: &'static str,
    cursor: Option<&str>,
) -> Result<OzonReportRequest, OzonReportParseError> {
    if !matches!(
        path,
        "/v1/product/info/stocks-by-warehouse/fbo" | "/v2/product/info/stocks-by-warehouse/fbs"
    ) || cursor.is_some_and(invalid_cursor)
    {
        return Err(OzonReportParseError::Value);
    }
    let mut payload = serde_json::json!({
        "cursor": cursor.unwrap_or_default(),
        "limit": PRODUCT_PAGE_ROWS,
    });
    let object = payload
        .as_object_mut()
        .expect("warehouse stock request payload is an object");
    if path.ends_with("/fbo") {
        object.insert("offer_ids".to_owned(), serde_json::json!([]));
        object.insert("skus".to_owned(), serde_json::json!([]));
    } else {
        object.insert("offer_id".to_owned(), serde_json::json!([]));
        object.insert("sku".to_owned(), serde_json::json!([]));
    }
    Ok(OzonReportRequest { path, payload })
}

/// Builds the shared product-page request for current stocks or prices.
pub fn product_page_request(
    path: &'static str,
    cursor: Option<&str>,
) -> Result<OzonReportRequest, OzonReportParseError> {
    if !matches!(path, "/v4/product/info/stocks" | "/v5/product/info/prices")
        || cursor.is_some_and(invalid_cursor)
    {
        return Err(OzonReportParseError::Value);
    }
    Ok(OzonReportRequest {
        path,
        payload: serde_json::json!({
            "cursor": cursor.unwrap_or_default(),
            "filter": {"offer_id": [], "product_id": [], "visibility": "ALL"},
            "limit": PRODUCT_PAGE_ROWS,
        }),
    })
}

/// Normalizes `/v1/analytics/data` for dimensions `["sku", "day"]` and
/// metrics `["revenue", "ordered_units"]`.
///
/// The metric order is part of this local contract. A different query must
/// not be parsed by this function because positional metric arrays otherwise
/// permit silent swaps between revenue and counts.
pub fn parse_sales_page(response: &Value) -> Result<Vec<CollectedSalesFact>, OzonReportParseError> {
    let result = object_field(response, "result")?;
    let data = array_field_value(result.get("data"))?;
    if data.len() > MAX_PAGE_ROWS {
        return Err(OzonReportParseError::TooManyRows);
    }
    let mut facts = Vec::with_capacity(data.len());
    for row in data {
        let row = row.as_object().ok_or(OzonReportParseError::Shape)?;
        let dimensions = array_field_value(row.get("dimensions"))?;
        if dimensions.len() != 2 {
            return Err(OzonReportParseError::Shape);
        }
        let sku = parse_u64(field(dimensions[0].as_object(), "id")?)?;
        let business_date = parse_date(field(dimensions[1].as_object(), "id")?)?;
        let metrics = array_field_value(row.get("metrics"))?;
        if metrics.len() != 2 {
            return Err(OzonReportParseError::Shape);
        }
        facts.push(CollectedSalesFact {
            business_date,
            sku,
            operational_gmv_minor: parse_minor(&metrics[0])?,
            ordered_units: parse_count(&metrics[1])?,
            // Ozon returns and cancellations require separate, differently
            // attributed sources. Never turn unavailable events into zeros.
            cancelled_units: None,
            returned_units: None,
        });
    }
    Ok(facts)
}

/// Normalizes one `/v5/product/info/prices` page.
///
/// Only RUB prices are accepted because report storage is denominated in
/// integer kopecks. `old_price` of zero denotes an absent before-price.
pub fn parse_price_page(response: &Value) -> Result<Vec<CollectedPriceFact>, OzonReportParseError> {
    let items = array_field(response, "items")?;
    if items.len() > PRODUCT_PAGE_ROWS {
        return Err(OzonReportParseError::TooManyRows);
    }
    let mut facts = Vec::with_capacity(items.len());
    for item in items {
        let item = item.as_object().ok_or(OzonReportParseError::Shape)?;
        let price = object_field_value(item.get("price"))?;
        if field(Some(price), "currency_code")?.as_str() != Some("RUB") {
            return Err(OzonReportParseError::Currency);
        }
        let old_price = parse_minor(field(Some(price), "old_price")?)?;
        facts.push(CollectedPriceFact {
            sku: parse_u64(field(Some(item), "product_id")?)?,
            price_minor: parse_minor(field(Some(price), "price")?)?,
            old_price_minor: (old_price != 0).then_some(old_price),
        });
    }
    Ok(facts)
}

/// Normalizes the observed `/api/client/statistics/daily` response.
///
/// Ozon Performance returns campaign-day aggregates, not SKU rows. This
/// parser therefore stays separate from the per-SKU advertising persistence
/// contract until a verified product-level report is added. Amounts use the
/// Russian decimal comma observed in the live read, while a decimal point is
/// also accepted for an equivalent API representation.
pub fn parse_performance_daily_campaigns(
    response: &Value,
) -> Result<Vec<OzonPerformanceDailyCampaignFact>, OzonReportParseError> {
    let rows = array_field(response, "rows")?;
    if rows.len() > MAX_PAGE_ROWS {
        return Err(OzonReportParseError::TooManyRows);
    }
    let mut facts = Vec::with_capacity(rows.len());
    for row in rows {
        let row = row.as_object().ok_or(OzonReportParseError::Shape)?;
        let impressions = parse_u64(field(Some(row), "views")?)?;
        let clicks = parse_u64(field(Some(row), "clicks")?)?;
        if clicks > impressions {
            return Err(OzonReportParseError::Value);
        }
        facts.push(OzonPerformanceDailyCampaignFact {
            business_date: parse_date(field(Some(row), "date")?)?,
            campaign_id: parse_u64(field(Some(row), "id")?)?,
            campaign_title: parse_campaign_title(field(Some(row), "title")?)?,
            impressions,
            clicks,
            spend_minor: parse_performance_minor(field(Some(row), "moneySpent")?)?,
            attributed_orders: parse_u64(field(Some(row), "orders")?)?,
            attributed_revenue_minor: parse_performance_minor(field(Some(row), "ordersMoney")?)?,
        });
    }
    Ok(facts)
}

/// Converts the verified campaign-level Performance response into the
/// persistence contract.
///
/// `sku = 0` is the explicit campaign-wide sentinel in
/// `daily_reporting.advertising_facts`; it must be rendered as unavailable,
/// never as a real product identifier.
pub fn parse_performance_daily_advertising(
    response: &Value,
) -> Result<Vec<CollectedAdvertisingFact>, OzonReportParseError> {
    parse_performance_daily_campaigns(response).map(|rows| {
        rows.into_iter()
            .map(|row| CollectedAdvertisingFact {
                business_date: row.business_date,
                campaign_id: row.campaign_id,
                sku: 0,
                impressions: row.impressions,
                clicks: row.clicks,
                spend_minor: row.spend_minor,
                attributed_orders: row.attributed_orders,
                attributed_revenue_minor: row.attributed_revenue_minor,
                basket_additions: 0,
                model_attributed_orders: 0,
                model_attributed_revenue_minor: 0,
                product_price_minor: 0,
                average_cpc_minor: None,
                cpm_minor: None,
                cpl_minor: None,
            })
            .collect()
    })
}

/// Normalizes the verified SKU-level Performance statistics response.
///
/// Unlike the legacy daily campaign aggregate, every row carries a real SKU,
/// so it can be persisted directly in `advertising_facts` without the `sku=0`
/// sentinel and joined to sales, prices and warehouse stock.
pub fn parse_performance_sku_advertising(
    response: &Value,
) -> Result<Vec<CollectedAdvertisingFact>, OzonReportParseError> {
    let rows = array_field(response, "rows")?;
    if rows.len() > MAX_PERFORMANCE_SKU_ROWS {
        return Err(OzonReportParseError::TooManyRows);
    }
    rows.iter()
        .map(|row| {
            let row = row.as_object().ok_or(OzonReportParseError::Shape)?;
            let campaign_id = parse_u64(field(Some(row), "campaignId")?)?;
            let sku = parse_u64(field(Some(row), "sku")?)?;
            let impressions = parse_u64(field(Some(row), "views")?)?;
            let clicks = parse_u64(field(Some(row), "clicks")?)?;
            let spend_minor = parse_performance_minor(field(Some(row), "expense")?)?;
            let basket_additions = parse_u64(field(Some(row), "toCart")?)?;
            if campaign_id == 0 || sku == 0 || clicks > impressions {
                return Err(OzonReportParseError::Value);
            }
            Ok(CollectedAdvertisingFact {
                business_date: parse_date(field(Some(row), "date")?)?,
                campaign_id,
                sku,
                impressions,
                clicks,
                spend_minor,
                attributed_orders: parse_u64(field(Some(row), "orders")?)?,
                attributed_revenue_minor: parse_performance_minor(field(Some(row), "sales")?)?,
                basket_additions,
                model_attributed_orders: parse_u64(field(Some(row), "modelOrders")?)?,
                model_attributed_revenue_minor: parse_performance_minor(field(
                    Some(row),
                    "modelSales",
                )?)?,
                // Ozon emits an empty string when the campaign row has no
                // observable product price. The persistence contract already
                // uses zero as the explicit "unavailable" sentinel for this
                // field; keep every other malformed monetary value fail-closed.
                product_price_minor: parse_optional_performance_price(field(Some(row), "price")?)?,
                average_cpc_minor: Some(parse_performance_minor(field(Some(row), "avgCpc")?)?),
                cpm_minor: per_thousand(spend_minor, impressions)?,
                cpl_minor: per_event(spend_minor, basket_additions)?,
            })
        })
        .collect()
}

pub fn parse_performance_expenses(
    response: &Value,
) -> Result<Vec<CollectedAdvertisingExpenseFact>, OzonReportParseError> {
    let rows = array_field(response, "rows")?;
    if rows.len() > MAX_PERFORMANCE_SKU_ROWS {
        return Err(OzonReportParseError::TooManyRows);
    }
    rows.iter()
        .map(|row| {
            let row = row.as_object().ok_or(OzonReportParseError::Shape)?;
            let campaign_id = parse_u64(field(Some(row), "id")?)?;
            if campaign_id == 0 {
                return Err(OzonReportParseError::Value);
            }
            Ok(CollectedAdvertisingExpenseFact {
                business_date: parse_date(field(Some(row), "date")?)?,
                campaign_id,
                money_spent_minor: parse_performance_minor(field(Some(row), "moneySpent")?)?,
                bonus_spent_minor: parse_performance_minor(field(Some(row), "bonusSpent")?)?,
                prepayment_spent_minor: parse_performance_minor(field(
                    Some(row),
                    "prepaymentSpent",
                )?)?,
            })
        })
        .collect()
}

fn per_thousand(amount_minor: u64, events: u64) -> Result<Option<u64>, OzonReportParseError> {
    if events == 0 {
        return Ok(None);
    }
    let value = u128::from(amount_minor)
        .checked_mul(1_000)
        .and_then(|value| value.checked_add(u128::from(events / 2)))
        .ok_or(OzonReportParseError::Value)?
        / u128::from(events);
    u64::try_from(value)
        .map(Some)
        .map_err(|_| OzonReportParseError::Value)
}

fn per_event(amount_minor: u64, events: u64) -> Result<Option<u64>, OzonReportParseError> {
    if events == 0 {
        return Ok(None);
    }
    let value = (u128::from(amount_minor) + u128::from(events / 2)) / u128::from(events);
    u64::try_from(value)
        .map(Some)
        .map_err(|_| OzonReportParseError::Value)
}

fn invalid_cursor(cursor: &str) -> bool {
    cursor.is_empty()
        || cursor.len() > MAX_CURSOR_BYTES
        || cursor.bytes().any(|byte| byte.is_ascii_control())
}

fn object_field<'a>(
    value: &'a Value,
    name: &str,
) -> Result<&'a serde_json::Map<String, Value>, OzonReportParseError> {
    object_field_value(value.get(name))
}

fn object_field_value(
    value: Option<&Value>,
) -> Result<&serde_json::Map<String, Value>, OzonReportParseError> {
    value
        .and_then(Value::as_object)
        .ok_or(OzonReportParseError::Shape)
}

fn array_field<'a>(value: &'a Value, name: &str) -> Result<&'a Vec<Value>, OzonReportParseError> {
    array_field_value(value.get(name))
}

fn array_field_value(value: Option<&Value>) -> Result<&Vec<Value>, OzonReportParseError> {
    value
        .and_then(Value::as_array)
        .ok_or(OzonReportParseError::Shape)
}

fn field<'a>(
    object: Option<&'a serde_json::Map<String, Value>>,
    name: &str,
) -> Result<&'a Value, OzonReportParseError> {
    object
        .and_then(|object| object.get(name))
        .ok_or(OzonReportParseError::Shape)
}

fn parse_date(value: &Value) -> Result<NaiveDate, OzonReportParseError> {
    NaiveDate::parse_from_str(
        value.as_str().ok_or(OzonReportParseError::Value)?,
        "%Y-%m-%d",
    )
    .map_err(|_| OzonReportParseError::Value)
}

fn parse_u64(value: &Value) -> Result<u64, OzonReportParseError> {
    match value {
        Value::Number(number) => number.as_u64().ok_or(OzonReportParseError::Value),
        Value::String(value) => value.parse().map_err(|_| OzonReportParseError::Value),
        _ => Err(OzonReportParseError::Value),
    }
}

/// Ozon documents analytics `metrics` as doubles, including count metrics.
/// A count may therefore arrive as `5.0`, but never as a fractional or
/// negative value in this reporting contract.
fn parse_count(value: &Value) -> Result<u64, OzonReportParseError> {
    match value {
        Value::Number(number) => {
            if let Some(value) = number.as_u64() {
                return Ok(value);
            }
            let value = number.as_f64().ok_or(OzonReportParseError::Value)?;
            if !value.is_finite() || value.is_sign_negative() || value.fract() != 0.0 {
                return Err(OzonReportParseError::Value);
            }
            format!("{value:.0}")
                .parse()
                .map_err(|_| OzonReportParseError::Value)
        }
        Value::String(_) => parse_u64(value),
        _ => Err(OzonReportParseError::Value),
    }
}

fn parse_campaign_title(value: &Value) -> Result<String, OzonReportParseError> {
    let value = value.as_str().ok_or(OzonReportParseError::Value)?;
    if value.is_empty()
        || value.len() > MAX_CAMPAIGN_TITLE_BYTES
        || value.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(OzonReportParseError::Value);
    }
    Ok(value.to_owned())
}

fn parse_performance_minor(value: &Value) -> Result<u64, OzonReportParseError> {
    let Value::String(value) = value else {
        return parse_minor(value);
    };
    if value.matches(',').count() > 1 || value.contains(',') && value.contains('.') {
        return Err(OzonReportParseError::Value);
    }
    parse_minor(&Value::String(value.replace(',', ".")))
}

fn parse_optional_performance_price(value: &Value) -> Result<u64, OzonReportParseError> {
    if value.as_str() == Some("") {
        Ok(0)
    } else {
        parse_performance_minor(value)
    }
}

fn parse_minor(value: &Value) -> Result<u64, OzonReportParseError> {
    let source = match value {
        Value::Number(number) => number.to_string(),
        Value::String(value) => value.to_owned(),
        _ => return Err(OzonReportParseError::Value),
    };
    let (whole, fraction) = source
        .split_once('.')
        .map_or((source.as_str(), ""), |(whole, fraction)| (whole, fraction));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.len() > 2
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(OzonReportParseError::Value);
    }
    let whole = whole
        .parse::<u64>()
        .map_err(|_| OzonReportParseError::Value)?;
    let fraction_bytes = fraction.as_bytes();
    let fraction = fraction_bytes
        .first()
        .map_or(0, |digit| u64::from(*digit - b'0') * 10)
        + fraction_bytes
            .get(1)
            .map_or(0, |digit| u64::from(*digit - b'0'));
    whole
        .checked_mul(100)
        .and_then(|minor| minor.checked_add(fraction))
        .ok_or(OzonReportParseError::Value)
}

#[cfg(test)]
mod tests;
