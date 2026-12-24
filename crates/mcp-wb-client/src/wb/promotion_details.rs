//! WB adverts v3. Public reads retain the wire shape. Control and recommendations
//! require a complete, unambiguous placement and bid snapshot in kopecks.
use super::WbError;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn invalid() -> WbError {
    WbError::InvalidJson {
        request_id: None,
        source: serde::de::Error::custom("invalid or incomplete WB adverts v3 response"),
    }
}

pub(super) fn select(
    mut data: Value,
    ids: &[u64],
    statuses: &[i32],
    payment: Option<&str>,
) -> Result<Value, WbError> {
    if data.get("next").is_some_and(|v| v.as_str() != Some("")) {
        // A cursor cannot be combined with advertIds. Never accept a partial page.
        return Err(invalid());
    }
    let adverts = data
        .get_mut("adverts")
        .and_then(Value::as_array_mut)
        .ok_or_else(invalid)?;
    let mut seen = BTreeSet::new();
    for row in &*adverts {
        let id = row["advertId"].as_u64().ok_or_else(invalid)?;
        if !ids.contains(&id) || !seen.insert(id) {
            return Err(invalid());
        }
    }
    adverts.retain(|row| {
        (statuses.is_empty()
            || row["status"]
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .is_some_and(|n| statuses.contains(&n)))
            && payment.is_none_or(|value| row["settings"]["paymentType"] == value)
    });
    Ok(data)
}

pub(super) fn snapshot(mut data: Value, expected: usize) -> Result<Value, WbError> {
    let adverts = data
        .get_mut("adverts")
        .and_then(Value::as_array_mut)
        .ok_or_else(invalid)?;
    if adverts.len() != expected {
        return Err(invalid());
    }
    for advert in adverts {
        *advert = campaign(advert)?;
    }
    Ok(data)
}

fn campaign(advert: &Value) -> Result<Value, WbError> {
    let settings = &advert["settings"];
    let placements = settings["placements"].as_array().ok_or_else(invalid)?;
    let zones = placements
        .iter()
        .filter_map(Value::as_str)
        .collect::<BTreeSet<_>>();
    let combined = zones.contains("combined");
    if advert["currency"] != "RUB"
        || !matches!(settings["paymentType"].as_str(), Some("cpc" | "cpm"))
        || zones.is_empty()
        || zones.len() != placements.len()
        || (combined && zones.len() != 1)
        || zones
            .iter()
            .any(|zone| !matches!(*zone, "combined" | "recommendations" | "search"))
    {
        return Err(invalid());
    }
    let mut skus = BTreeSet::new();
    let mut products = Vec::new();
    for product in advert["nms"].as_array().ok_or_else(invalid)? {
        let id = product["nmId"].as_u64().ok_or_else(invalid)?;
        if id == 0 || !skus.insert(id) {
            return Err(invalid());
        }
        let mut bids = BTreeMap::new();
        for bid in product["bids"].as_array().ok_or_else(invalid)? {
            let zone = bid["type"].as_str().ok_or_else(invalid)?;
            let value = bid["value"].as_u64().ok_or_else(invalid)?;
            if !zones.contains(zone) || bids.insert(zone, value).is_some() {
                return Err(invalid());
            }
        }
        if bids.len() != zones.len() {
            return Err(invalid());
        }
        // Only a disabled placement can have an implicit zero. A combined bid
        // covers both zones and is checked as a single unified bid by Control.
        let amount = |zone: &str| {
            bids.get("combined")
                .or_else(|| bids.get(zone))
                .copied()
                .unwrap_or(0)
        };
        products.push(json!({"nm_id":id,"bids_kopecks":{
            "search":amount("search"),"recommendations":amount("recommendations")
        }}));
    }
    Ok(json!({
        "id":advert["advertId"],"status":advert["status"],"currency":"RUB",
        "bid_type":if combined {"unified"} else {"manual"},
        "settings":{"name":settings["name"],"payment_type":settings["paymentType"],
            "placements":{"search":combined || zones.contains("search"),
                          "recommendations":combined || zones.contains("recommendations")}},
        "nm_settings":products
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example() -> Value {
        json!({"adverts":[{"advertId":7,"currency":"RUB","status":9,
            "settings":{"name":"Example","paymentType":"cpm","placements":["combined"]},
            "nms":[{"nmId":8,"bids":[{"type":"combined","value":65000}]}]}],"next":""})
    }

    #[test]
    fn v3_filters_locally_and_maps_combined_to_a_single_unified_bid() {
        let filtered = select(example(), &[7], &[9], Some("cpc")).unwrap();
        assert_eq!(filtered["adverts"], json!([]));
        assert_eq!(
            select(example(), &[7], &[11], None).unwrap()["adverts"],
            json!([])
        );
        let raw = select(example(), &[7], &[9], Some("cpm")).unwrap();
        assert_eq!(raw, example());
        let mapped = snapshot(raw, 1).unwrap();
        let row = &mapped["adverts"][0];
        assert_eq!(row["bid_type"], "unified");
        assert_eq!(
            row["nm_settings"][0]["bids_kopecks"],
            json!({"search":65000,"recommendations":65000})
        );
    }

    #[test]
    fn incomplete_overlapping_or_foreign_campaigns_cannot_reach_control() {
        assert!(select(example(), &[8], &[], None).is_err());
        assert!(snapshot(example(), 2).is_err());
        let mut page = example();
        page["next"] = json!("more");
        assert!(select(page, &[7], &[], None).is_err());
        let mut duplicate = example();
        duplicate["adverts"]
            .as_array_mut()
            .unwrap()
            .push(example()["adverts"][0].take());
        assert!(select(duplicate, &[7], &[], None).is_err());
        for (path, bad) in [
            ("/currency", json!("KZT")),
            ("/settings/placements", json!(["combined", "search"])),
            ("/nms/0/bids", json!([])),
            (
                "/nms/0/bids",
                json!([{"type":"combined","value":2},{"type":"combined","value":3}]),
            ),
            ("/nms/0/bids/0/value", json!(-10)),
        ] {
            let mut raw = example();
            *raw["adverts"][0].pointer_mut(path).unwrap() = bad;
            assert!(snapshot(raw, 1).is_err(), "{path}");
        }
    }
}
