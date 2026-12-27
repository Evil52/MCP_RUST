use super::*;

fn flat_row(sku: u64, zone: &str, conversion: &str) -> Value {
    json!({"advertId":7,"nmId":sku,"date":"2026-12-01",
        "placement":zone,"conversionType":conversion,"currency":"RUB",
        "views":10,"clicks":2,"sum":"4.15","orders":1,"sumPrice":"105.01"})
}

#[test]
fn v4_counts_every_conversion_but_only_direct_spend_across_placements() {
    let date = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
    let raw = json!({"rows":[
        flat_row(99,"search","direct"),
        flat_row(99,"recommendations","direct"),
        flat_row(99,"search","multicard"),
        flat_row(100,"search","associated")
    ]});
    let facts = parse_promotion_stats(&raw).unwrap();
    assert_eq!(facts.len(), 2);
    assert_eq!(facts[0].spend_minor, 830);
    assert_eq!(facts[0].attributed_orders, 3);
    assert_eq!(facts[1].spend_minor, 0);
    assert_eq!(facts[1].attributed_orders, 1);
    let days = normalize_statistics(&raw, &[7, 8], date, date).unwrap();
    assert_eq!(days[0]["state"], "observed");
    assert_eq!(days[0]["sku_reconciled"], true);
    assert_eq!(
        days[0]["metrics"],
        json!({
            "impressions":20,"clicks":4,"orders":4,"spend_minor":830,"revenue_minor":42004
        })
    );
    assert_eq!(days[1]["state"], "missing");
    assert!(normalize_statistics(&raw, &[8], date, date).is_err());
    assert!(
        normalize_statistics(
            &raw,
            &[7],
            date.succ_opt().unwrap(),
            date.succ_opt().unwrap()
        )
        .is_err()
    );
}

#[test]
fn v4_rejects_duplicate_dimensions_invalid_amounts_and_totals_overflow() {
    let row = flat_row(1, "search", "direct");
    assert!(parse_promotion_stats(&json!({"rows":[row,row]})).is_err());
    for (field, invalid) in [
        ("currency", json!("KZT")),
        ("conversionType", json!("unknown")),
        ("sum", json!("1.005")),
        ("nmId", json!(0)),
        ("clicks", json!(11)),
        ("advertId", json!(0)),
        ("date", json!("2026-02-31")),
    ] {
        let mut bad = flat_row(1, "search", "direct");
        bad[field] = invalid;
        assert!(
            parse_promotion_stats(&json!({"rows":[bad]})).is_err(),
            "{field}"
        );
    }
    let mut large = flat_row(2, "search", "direct");
    large["orders"] = json!(u64::MAX);
    let date = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
    assert!(normalize_statistics(&json!({"rows":[row,large]}), &[7], date, date).is_err());
}

#[test]
fn v3_creation_dates_are_bound_to_advert_ids() {
    let raw = json!({"adverts":[{"advertId":7,"timestamps":{"created":"2026-11-02T00:00:00Z"}}]});
    assert_eq!(
        normalize_details(&raw, &[7]).unwrap(),
        json!([{"campaign_id":7,"created_on":"2026-11-02"}])
    );
    assert!(normalize_details(&raw, &[8]).is_err());
}

fn day(spend: &Value) -> Value {
    json!({"date":"2023-10-09T00:00:00Z","sum":spend,"sum_price":1000,"orders":2,"views":20,"clicks":3,
        "apps":[{"nms":[{"nmId":99,"sum":spend,"sum_price":1000,"orders":2,"views":20,"clicks":3}]}]})
}

#[test]
fn old_dates_exact_kopecks_and_parent_child_totals_are_not_added_twice() {
    let date = NaiveDate::from_ymd_opt(2023, 10, 9).unwrap();
    let rows = normalize_statistics(
        &json!([{"advertId":7,"days":[day(&json!("7.01"))]}]),
        &[7, 8],
        date,
        date,
    )
    .unwrap();
    assert_eq!(rows[0]["metrics"]["spend_minor"], 701);
    assert_eq!(rows[0]["products"][0]["metrics"]["spend_minor"], 701);
    assert_eq!(rows[1]["state"], "missing");
    assert!(rows[1]["metrics"].is_null());
}

#[test]
fn mismatched_products_keep_parent_but_report_unallocated_breakdown() {
    let date = NaiveDate::from_ymd_opt(2023, 10, 9).unwrap();
    let mut value = day(&json!(7));
    value["apps"][0]["nms"][0]["sum"] = json!(6);
    let rows =
        normalize_statistics(&json!([{"advertId":7,"days":[value]}]), &[7], date, date).unwrap();
    assert_eq!(rows[0]["metrics"]["spend_minor"], 700);
    assert_eq!(rows[0]["sku_reconciled"], false);
    assert_eq!(rows[0]["products"], json!([]));
}

#[test]
fn inconsistent_parent_is_a_gap_without_discarding_other_campaign_days() {
    let date = NaiveDate::from_ymd_opt(2023, 10, 9).unwrap();
    let mut bad = day(&json!("8.15"));
    bad["views"] = json!(0);
    bad["clicks"] = json!(1);
    let mut next = day(&json!("7.01"));
    next["date"] = json!("2023-10-10T00:00:00Z");
    let rows = normalize_statistics(
        &json!([{"advertId":7,"days":[bad,next]}, {"advertId":8,"days":[day(&json!(2))]}]),
        &[7, 8],
        date,
        date + Duration::days(1),
    )
    .unwrap();
    assert_eq!(rows[0]["state"], "missing");
    assert!(rows[0]["metrics"].is_null());
    assert_eq!(rows[0]["products"], json!([]));
    assert_eq!(rows[1]["state"], "observed");
    assert_eq!(rows[1]["metrics"]["spend_minor"], 701);
    assert_eq!(rows[1]["sku_reconciled"], true);
    assert_eq!(rows[1]["products"][0]["metrics"]["spend_minor"], 701);
    assert_eq!(rows[2]["state"], "observed");
    assert_eq!(rows[2]["metrics"]["spend_minor"], 200);
    assert_eq!(rows[3]["state"], "no_data");
}

#[test]
fn malformed_money_or_outside_dates_cannot_be_hidden_as_counter_gaps() {
    let date = NaiveDate::from_ymd_opt(2023, 10, 9).unwrap();
    let mut bad_money = day(&json!(-1));
    bad_money["views"] = json!(0);
    bad_money["clicks"] = json!(1);
    assert!(
        normalize_statistics(
            &json!([{"advertId":7,"days":[bad_money]}]),
            &[7],
            date,
            date
        )
        .is_err()
    );
    let mut outside = day(&json!(1));
    outside["views"] = json!(0);
    outside["clicks"] = json!(1);
    assert!(
        normalize_statistics(
            &json!([{"advertId":7,"days":[outside]}]),
            &[7],
            date + Duration::days(1),
            date + Duration::days(1),
        )
        .is_err()
    );
}

#[test]
fn null_is_distinct_from_omitted_campaign_and_open_scope_is_rejected() {
    let date = NaiveDate::from_ymd_opt(2023, 10, 9).unwrap();
    assert_eq!(
        normalize_statistics(&Value::Null, &[7], date, date).unwrap()[0]["state"],
        "no_data"
    );
    assert_eq!(
        normalize_statistics(&json!([]), &[7], date, date).unwrap()[0]["state"],
        "missing"
    );
    assert!(normalize_statistics(&json!([{"advertId":8,"days":[]}]), &[7], date, date).is_err());
    assert!(normalize_statistics(&Value::Null, &[7], date, date + Duration::days(31)).is_err());
}

#[test]
fn inventory_is_exhaustive_bounded_and_preserves_unknown_start() {
    let value = json!({"all":2,"adverts":[{"status":7,"count":2,"advert_list":[{"advertId":1,"createTime":"2023-10-09T00:00:00Z"},{"advertId":2}]}]});
    let rows = normalize_inventory(&value).unwrap();
    assert_eq!(rows[0]["created_on"], "2023-10-09");
    assert!(rows[1]["created_on"].is_null());
    let mut truncated = value;
    truncated["all"] = json!(3);
    assert!(normalize_inventory(&truncated).is_err());
}

#[test]
fn discovery_uses_creation_not_last_change_or_restart_and_rejects_duplicate_days() {
    let raw = json!({"adverts":[{"id":7,"timestamps":{"created":"2023-10-09T09:00:00+03:00","started":"2026-10-01T12:00:00+03:00"}}]});
    assert_eq!(
        normalize_details(&raw, &[7]).unwrap()[0]["created_on"],
        "2023-10-09"
    );
    let count = json!({"all":1,"adverts":[{"status":9,"count":1,"advert_list":[{"advertId":7,"changeTime":"2026-10-01T12:00:00+03:00"}]}]});
    assert!(normalize_inventory(&count).unwrap()[0]["created_on"].is_null());
    let date = NaiveDate::from_ymd_opt(2023, 10, 9).unwrap();
    assert!(
        normalize_statistics(
            &json!([{"advertId":7,"days":[day(&json!(7)),day(&json!(7))]}]),
            &[7],
            date,
            date
        )
        .is_err()
    );
}
