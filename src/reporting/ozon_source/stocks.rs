//! Native warehouse collection and the versioned SKU fulfillment fallback.

use super::{
    BTreeSet, CollectedStockFact, MAX_PRODUCT_PAGES, OzonErrorKind, OzonReportSource,
    OzonReportSourceError, OzonReportTransport, checkpointed, json, rejected_stock_response,
};
use crate::reporting::ozon_adapter::{
    next_warehouse_stock_cursor, parse_stock_page, parse_warehouse_stock_page,
    warehouse_stock_page_request,
};

impl<T: OzonReportTransport> OzonReportSource<T> {
    /// Enumerate actual fulfillment SKUs before warehouse reads: Ozon rejects
    /// an unfiltered FBO warehouse request for otherwise fully authorized keys.
    /// Every page is checkpointed and the requested IDs are part of its key.
    pub async fn collect_detailed_stock_pages(
        &self,
    ) -> Result<Vec<CollectedStockFact>, OzonReportSourceError> {
        let catalog = self
            .collect_product_pages(
                "/v4/product/info/stocks",
                parse_stock_page,
                OzonReportSourceError::InvalidStocksResponse,
            )
            .await?;
        validate_stock_rows(&catalog)?;
        let (mut fbo, mut fbs, mut rfbs) = (Vec::new(), Vec::new(), Vec::new());
        for row in catalog {
            match row.warehouse_id.as_str() {
                "sku-fulfillment-v2:fbo" => fbo.push(row),
                "sku-fulfillment-v2:fbs" => fbs.push(row),
                "sku-fulfillment-v2:rfbs" => rfbs.push(row),
                _ => return Err(OzonReportSourceError::InvalidStocksResponse),
            }
        }
        let mut facts = Vec::new();
        for (scheme, path, selected) in [
            ("fbo", "/v1/product/info/stocks-by-warehouse/fbo", fbo),
            ("fbs", "/v2/product/info/stocks-by-warehouse/fbs", fbs),
        ] {
            let skus = selected.iter().map(|r| r.sku).collect::<Vec<_>>();
            let mut warehouse = Vec::new();
            let mut unsupported = false;
            for ids in skus.chunks(100) {
                match self
                    .collect_filtered_warehouse_pages(path, scheme, ids)
                    .await
                {
                    Ok(rows) => warehouse.extend(rows),
                    Err(OzonReportSourceError::Upstream(
                        OzonErrorKind::Http | OzonErrorKind::NotFound,
                    )) => {
                        unsupported = true;
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            if unsupported {
                tracing::warn!(
                    endpoint = path,
                    "filtered warehouse stock source rejected; preserving explicitly scoped fulfillment totals"
                );
                facts.extend(selected);
            } else {
                // Native FBS may expose free_stock without reserved. Do not
                // discard the catalog's explicit scheme reserve or infer a
                // reserve by subtraction. Physical availability is published
                // separately by cluster_stocks.
                let preserve_totals = incomplete_reserves(&selected, &warehouse);
                warehouse.retain(|r| !preserve_totals.contains(&r.sku));
                let returned = warehouse.iter().map(|r| r.sku).collect::<BTreeSet<_>>();
                // A missing warehouse row is not a synthetic local zero. Retain
                // its known scheme total under the fulfillment-only dimension.
                facts.extend(selected.into_iter().filter(|r| !returned.contains(&r.sku)));
                facts.extend(warehouse);
            }
        }
        facts.extend(rfbs);
        validate_stock_rows(&facts)?;
        Ok(facts)
    }

    async fn fetch_filtered_warehouse_page(
        &self,
        path: &'static str,
        scheme: &'static str,
        ids: &[u64],
        cursor: Option<&str>,
    ) -> Result<Option<(Vec<CollectedStockFact>, Option<String>)>, OzonReportSourceError> {
        let mut request = warehouse_stock_page_request(path, cursor)
            .map_err(|_| OzonReportSourceError::InvalidResponse)?;
        request.payload[if scheme == "fbo" { "skus" } else { "sku" }] = json!(ids);
        checkpointed(
            &self.checkpoints,
            json!(["ozon-warehouse-reserves-v3", request.path, request.payload]),
            || async {
                let response = match self.transport.post(request).await {
                    Ok(response) => response,
                    Err(OzonReportSourceError::Upstream(
                        OzonErrorKind::Http | OzonErrorKind::NotFound,
                    )) => return Ok(None),
                    Err(error) => return Err(error),
                };
                let rows = parse_warehouse_stock_page(&response, scheme)
                    .map_err(|error| rejected_stock_response(path, "facts", error, &response))?;
                if rows.iter().any(|r| !ids.contains(&r.sku)) {
                    return Err(OzonReportSourceError::InvalidStocksResponse);
                }
                let next = next_warehouse_stock_cursor(&response)
                    .map_err(|error| rejected_stock_response(path, "cursor", error, &response))?;
                Ok(Some((rows, next)))
            },
        )
        .await
    }

    async fn collect_filtered_warehouse_pages(
        &self,
        path: &'static str,
        scheme: &'static str,
        ids: &[u64],
    ) -> Result<Vec<CollectedStockFact>, OzonReportSourceError> {
        let mut cursor = None;
        let mut cursors = BTreeSet::new();
        let mut facts = Vec::new();
        for _ in 0..MAX_PRODUCT_PAGES {
            let page = self
                .fetch_filtered_warehouse_page(path, scheme, ids, cursor.as_deref())
                .await?;
            let (rows, next) =
                page.ok_or(OzonReportSourceError::Upstream(OzonErrorKind::NotFound))?;
            facts.extend(rows);
            if facts.len() > 25_000 {
                return Err(OzonReportSourceError::PaginationLimit);
            }
            cursor = next;
            if cursor.as_ref().is_some_and(|c| !cursors.insert(c.clone())) {
                return Err(OzonReportSourceError::InvalidStocksResponse);
            }
            if cursor.is_none() {
                return Ok(facts);
            }
        }
        Err(OzonReportSourceError::PaginationLimit)
    }

    /// Collects real warehouse-granular FBO and FBS stock pages when the
    /// legacy warehouse endpoints remain available.
    ///
    /// Ozon has retired the legacy FBO route for some accounts. Only an HTTP
    /// rejection or an explicit not-found response from that first route may
    /// fall back to the already allowlisted `/v4/product/info/stocks` source.
    /// The normalized fallback exposes fulfillment-level, not physical-
    /// warehouse-level, inventory. Versioned `sku-fulfillment-v2:*` identifiers
    /// mark real SKU identities and quantities after subtracting reserves. Authentication, quota, server, and transport failures
    /// remain fail-closed and are never hidden by the fallback.
    pub async fn collect_stock_pages(
        &self,
    ) -> Result<Vec<CollectedStockFact>, OzonReportSourceError> {
        let fbo = self
            .collect_warehouse_stock_pages("/v1/product/info/stocks-by-warehouse/fbo", "fbo")
            .await;
        let mut facts = match fbo {
            Ok(facts) => facts,
            Err(OzonReportSourceError::Upstream(OzonErrorKind::Http | OzonErrorKind::NotFound)) => {
                tracing::warn!(
                    endpoint = "/v1/product/info/stocks-by-warehouse/fbo",
                    fallback = "/v4/product/info/stocks",
                    "legacy Ozon stock endpoint was rejected; using fulfillment-level fallback"
                );
                return self
                    .collect_product_pages(
                        "/v4/product/info/stocks",
                        parse_stock_page,
                        OzonReportSourceError::InvalidStocksResponse,
                    )
                    .await;
            }
            Err(error) => return Err(error),
        };
        facts.extend(
            self.collect_warehouse_stock_pages("/v2/product/info/stocks-by-warehouse/fbs", "fbs")
                .await?,
        );
        Ok(facts)
    }

    async fn collect_warehouse_stock_pages(
        &self,
        path: &'static str,
        scheme: &'static str,
    ) -> Result<Vec<CollectedStockFact>, OzonReportSourceError> {
        let mut cursor = None;
        let mut seen_cursors = BTreeSet::new();
        let mut facts = Vec::new();
        for _ in 0..MAX_PRODUCT_PAGES {
            let request = warehouse_stock_page_request(path, cursor.as_deref())
                .map_err(|_| OzonReportSourceError::InvalidResponse)?;
            let page: Option<(Vec<CollectedStockFact>, Option<String>)> = checkpointed(
                &self.checkpoints,
                json!([request.path, request.payload]),
                || async {
                    let response = match self.transport.post(request).await {
                        Ok(value) => value,
                        Err(OzonReportSourceError::Upstream(
                            OzonErrorKind::Http | OzonErrorKind::NotFound,
                        )) if scheme == "fbo" => return Ok(None),
                        Err(error) => return Err(error),
                    };
                    let rows = parse_warehouse_stock_page(&response, scheme).map_err(|error| {
                        rejected_stock_response(path, "facts", error, &response)
                    })?;
                    let next = next_warehouse_stock_cursor(&response).map_err(|error| {
                        rejected_stock_response(path, "cursor", error, &response)
                    })?;
                    Ok::<_, OzonReportSourceError>(Some((rows, next)))
                },
            )
            .await?;
            let (rows, next) =
                page.ok_or(OzonReportSourceError::Upstream(OzonErrorKind::NotFound))?;
            facts.extend(rows);
            cursor = next;
            if cursor
                .as_ref()
                .is_some_and(|cursor| !seen_cursors.insert(cursor.clone()))
            {
                return Err(OzonReportSourceError::InvalidStocksResponse);
            }
            if cursor.is_none() {
                return Ok(facts);
            }
        }
        Err(OzonReportSourceError::PaginationLimit)
    }
}

fn validate_stock_rows(rows: &[CollectedStockFact]) -> Result<(), OzonReportSourceError> {
    let mut keys = BTreeSet::new();
    if rows.len() > 25_000
        || rows
            .iter()
            .any(|r| !keys.insert((r.sku, r.warehouse_id.as_str())))
    {
        return Err(OzonReportSourceError::InvalidStocksResponse);
    }
    Ok(())
}

fn incomplete_reserves(
    selected: &[CollectedStockFact],
    warehouse: &[CollectedStockFact],
) -> BTreeSet<u64> {
    // Each warehouse page was checked against the requested SKUs, and
    // validate_stock_rows ensures one catalog row per SKU in this scheme.
    let mut missing: BTreeSet<_> = warehouse
        .iter()
        .filter(|row| row.reserved_units.is_none())
        .map(|row| row.sku)
        .collect();
    for row in selected.iter().filter(|row| row.reserved_units.is_none()) {
        missing.remove(&row.sku);
    }
    missing
}

#[cfg(test)]
fn stock_row(sku: u64, reserved_units: Option<u64>) -> CollectedStockFact {
    CollectedStockFact {
        sku,
        warehouse_id: "fbs:42".into(),
        sellable_units: 1,
        present_units: Some(1),
        reserved_units,
    }
}

#[test]
fn incomplete_reserves_need_an_explicit_catalog_reserve_and_any_missing_warehouse_reserve() {
    let catalog = [
        stock_row(1, Some(0)),
        stock_row(2, None),
        stock_row(3, Some(0)),
        stock_row(4, Some(0)),
    ];
    let warehouse = [
        stock_row(3, Some(0)),
        stock_row(1, Some(0)),
        stock_row(2, None),
        CollectedStockFact {
            warehouse_id: "fbs:43".into(),
            ..stock_row(1, None)
        },
    ];
    assert_eq!(
        incomplete_reserves(&catalog, &warehouse),
        BTreeSet::from([1])
    );
}

#[cfg(all(test, feature = "allocation-profiling"))]
#[test]
fn ownership_profile_reserves() {
    let catalog: Vec<_> = (1..=5_000).map(|sku| stock_row(sku, Some(0))).collect();
    let warehouse: Vec<_> = (1..=5_000)
        .map(|sku| stock_row(sku, (sku % 5 != 0).then_some(0)))
        .collect();
    crate::test_support::profile("Ozon 5000 SKUs", || {
        let missing = incomplete_reserves(std::hint::black_box(&catalog), &warehouse);
        assert_eq!(missing.len(), 1_000);
    });
}
