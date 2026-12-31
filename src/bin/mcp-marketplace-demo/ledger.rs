//! Deterministic fixtures. Each listing has one order per day in the demo week.
use schemars::JsonSchema;
use serde::Serialize;

#[derive(Clone, Copy)]
pub struct Ledger {
    pub tenant: &'static str,
    pub stores: &'static [Store],
}

#[derive(Serialize, JsonSchema)]
pub struct Store {
    pub account_id: &'static str,
    marketplace: &'static str,
    #[serde(skip)]
    listings: [Listing; 2],
}

#[derive(Clone, Copy)]
struct Listing {
    sku: &'static str,
    title: &'static str,
    price: i64,
    cost: i64,
    opening: i64,
    clicks: i64,
    per_day: [Status; 7],
}

#[derive(Clone, Copy, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Status {
    Sold,
    Returned,
    Cancelled,
}

use Status::{Cancelled, Returned, Sold};

const NORTH: Listing = Listing {
    sku: "N-101",
    title: "Термос",
    price: 150_000,
    cost: 72_000,
    opening: 8,
    clicks: 45,
    per_day: [Sold, Sold, Returned, Sold, Cancelled, Sold, Sold],
};
const MUG: Listing = Listing {
    sku: "N-202",
    title: "Кружка",
    price: 50_000,
    cost: 30_000,
    opening: 12,
    clicks: 105,
    per_day: [Returned, Cancelled, Sold, Sold, Sold, Returned, Sold],
};
const SOUTH: Listing = Listing {
    sku: "S-101",
    title: "Садовый фонарь",
    price: 120_000,
    cost: 56_000,
    opening: 7,
    clicks: 70,
    per_day: [Sold; 7],
};
const POTS: Listing = Listing {
    sku: "S-202",
    title: "Набор кашпо",
    price: 85_000,
    cost: 40_000,
    opening: 21,
    clicks: 15,
    per_day: [
        Returned, Cancelled, Returned, Cancelled, Cancelled, Cancelled, Cancelled,
    ],
};

impl Ledger {
    pub fn select(tenant: &str) -> Option<Self> {
        match tenant {
            "north" => Some(Self {
                tenant: "north",
                stores: &[
                    Store {
                        account_id: "north-ozon",
                        marketplace: "ozon",
                        listings: [NORTH, MUG],
                    },
                    Store {
                        account_id: "north-wb",
                        marketplace: "wildberries",
                        listings: [
                            Listing {
                                clicks: 20,
                                per_day: [Sold; 7],
                                ..NORTH
                            },
                            Listing {
                                clicks: 12,
                                per_day: NORTH.per_day,
                                ..MUG
                            },
                        ],
                    },
                ],
            }),
            "south" => Some(Self {
                tenant: "south",
                stores: &[
                    Store {
                        account_id: "south-ozon",
                        marketplace: "ozon",
                        listings: [SOUTH, POTS],
                    },
                    Store {
                        account_id: "south-wb",
                        marketplace: "wildberries",
                        listings: [
                            Listing {
                                clicks: 30,
                                per_day: MUG.per_day,
                                ..SOUTH
                            },
                            Listing {
                                clicks: 40,
                                per_day: [Sold; 7],
                                ..POTS
                            },
                        ],
                    },
                ],
            }),
            _ => None,
        }
    }
}

#[derive(Serialize, JsonSchema)]
pub struct Orders {
    account_id: &'static str,
    items: Vec<OrderLine>,
}

#[derive(Serialize, JsonSchema)]
struct OrderLine {
    order_id: String,
    date: String,
    sku: &'static str,
    status: Status,
    price_kopecks: i64,
}

#[derive(Default, Serialize, JsonSchema)]
struct Totals {
    orders: i64,
    sold: i64,
    returned: i64,
    cancelled: i64,
    opening_stock: i64,
    closing_stock: i64,
    revenue_kopecks: i64,
    refunded_kopecks: i64,
    cost_of_sales_kopecks: i64,
    commission_kopecks: i64,
    logistics_kopecks: i64,
    ad_clicks: i64,
    ad_spend_kopecks: i64,
    profit_kopecks: i64,
    margin_bps: Option<i64>,
    ad_cost_ratio_bps: Option<i64>,
}

#[derive(Serialize, JsonSchema)]
struct Product {
    sku: &'static str,
    title: &'static str,
    unit_cost_kopecks: i64,
    totals: Totals,
}

#[derive(Serialize, JsonSchema)]
pub struct Report {
    account_id: &'static str,
    marketplace: &'static str,
    products: Vec<Product>,
    totals: Totals,
}

impl Totals {
    // All values are bounded by the two static listings, never by client input.
    fn apply(&mut self, listing: &Listing) {
        self.opening_stock += listing.opening;
        self.ad_clicks += listing.clicks;
        self.ad_spend_kopecks += listing.clicks * 500;
        for status in listing.per_day {
            self.orders += 1;
            match status {
                Sold => {
                    self.sold += 1;
                    self.revenue_kopecks += listing.price;
                    self.cost_of_sales_kopecks += listing.cost;
                    self.commission_kopecks += listing.price * 15 / 100;
                    self.logistics_kopecks += 6_000;
                }
                Returned => {
                    self.returned += 1;
                    self.refunded_kopecks += listing.price;
                    self.logistics_kopecks += 9_000;
                }
                Cancelled => self.cancelled += 1,
            }
        }
        self.closing_stock = self.opening_stock - self.sold;
        self.profit_kopecks = self.revenue_kopecks
            - self.cost_of_sales_kopecks
            - self.commission_kopecks
            - self.logistics_kopecks
            - self.ad_spend_kopecks;
        self.margin_bps = (self.profit_kopecks * 10_000).checked_div(self.revenue_kopecks);
        self.ad_cost_ratio_bps = (self.ad_spend_kopecks * 10_000).checked_div(self.revenue_kopecks);
    }
}

impl Store {
    pub fn report(&self) -> Report {
        let mut totals = Totals::default();
        let products = self
            .listings
            .iter()
            .map(|listing| {
                totals.apply(listing);
                let mut item = Totals::default();
                item.apply(listing);
                Product {
                    sku: listing.sku,
                    title: listing.title,
                    unit_cost_kopecks: listing.cost,
                    totals: item,
                }
            })
            .collect();
        Report {
            account_id: self.account_id,
            marketplace: self.marketplace,
            products,
            totals,
        }
    }

    pub fn orders(&self) -> Orders {
        let mut items = Vec::new();
        for listing in &self.listings {
            for (index, status) in listing.per_day.iter().enumerate() {
                let day = index + 1;
                items.push(OrderLine {
                    order_id: format!("{}-{}-{day}", self.account_id, listing.sku),
                    date: format!("2026-01-{day:02}"),
                    sku: listing.sku,
                    status: *status,
                    price_kopecks: listing.price,
                });
            }
        }
        Orders {
            account_id: self.account_id,
            items,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_reconciles_every_store_to_its_orders() {
        for name in ["north", "south"] {
            for store in Ledger::select(name).unwrap().stores {
                let rows = store.orders().items;
                let report = store.report();
                let t = report.totals;
                assert_eq!(i64::try_from(rows.len()).unwrap(), t.orders);
                assert_eq!(t.sold + t.returned + t.cancelled, t.orders);
                assert_eq!(t.closing_stock, t.opening_stock - t.sold);
                assert_eq!(
                    rows.iter()
                        .filter(|o| matches!(o.status, Sold))
                        .map(|o| o.price_kopecks)
                        .sum::<i64>(),
                    t.revenue_kopecks
                );
                assert_eq!(
                    rows.iter()
                        .filter(|o| matches!(o.status, Returned))
                        .map(|o| o.price_kopecks)
                        .sum::<i64>(),
                    t.refunded_kopecks
                );
                assert_eq!(
                    report
                        .products
                        .iter()
                        .map(|item| item.totals.profit_kopecks)
                        .sum::<i64>(),
                    t.profit_kopecks
                );
                assert!(
                    report
                        .products
                        .iter()
                        .all(|item| item.totals.closing_stock >= 0)
                );
            }
        }
        assert!(Ledger::select("live").is_none());
    }

    #[test]
    fn margin_is_undefined_without_sales_and_returns_still_cost_money() {
        let mut totals = Totals::default();
        totals.apply(&POTS);
        assert_eq!(totals.sold, 0);
        assert_eq!(totals.profit_kopecks, -25_500);
        assert_eq!(totals.margin_bps, None);
        assert_eq!(totals.ad_cost_ratio_bps, None);
    }
}
