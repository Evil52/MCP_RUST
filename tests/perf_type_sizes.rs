use std::mem::{align_of, size_of};

use mcp_ozon::tool_telemetry::ToolCallReceipt;
use mcp_ozon_client::{ozon::OzonError, ozon_performance::PerformanceError};
use mcp_reporting::{
    ozon_source::OzonReportSourceError,
    postgres_collector::{
        CollectedAdvertisingFact, CollectedFinanceFact, CollectedPriceFact, CollectedSalesFact,
        CollectedStockFact,
    },
    snapshot::SnapshotDescriptor,
};
use mcp_transport::{
    bounded_body::BoundedBodyError,
    marketplace_quota::{QuotaError, QuotaKey},
};
use mcp_wb_client::wb::WbError;
use serde_json::Value;

#[test]
fn report_and_bound_hot_type_sizes() {
    let entries: &[(&str, usize, usize)] = &[
        ("OzonError", size_of::<OzonError>(), align_of::<OzonError>()),
        (
            "Result<Value, OzonError>",
            size_of::<Result<Value, OzonError>>(),
            align_of::<Result<Value, OzonError>>(),
        ),
        ("WbError", size_of::<WbError>(), align_of::<WbError>()),
        (
            "Result<Value, WbError>",
            size_of::<Result<Value, WbError>>(),
            align_of::<Result<Value, WbError>>(),
        ),
        (
            "PerformanceError",
            size_of::<PerformanceError>(),
            align_of::<PerformanceError>(),
        ),
        (
            "Result<(), PerformanceError>",
            size_of::<Result<(), PerformanceError>>(),
            align_of::<Result<(), PerformanceError>>(),
        ),
        (
            "OzonReportSourceError",
            size_of::<OzonReportSourceError>(),
            align_of::<OzonReportSourceError>(),
        ),
        (
            "BoundedBodyError",
            size_of::<BoundedBodyError>(),
            align_of::<BoundedBodyError>(),
        ),
        (
            "QuotaError",
            size_of::<QuotaError>(),
            align_of::<QuotaError>(),
        ),
        ("QuotaKey", size_of::<QuotaKey>(), align_of::<QuotaKey>()),
        (
            "ToolCallReceipt",
            size_of::<ToolCallReceipt>(),
            align_of::<ToolCallReceipt>(),
        ),
        (
            "Option<ToolCallReceipt>",
            size_of::<Option<ToolCallReceipt>>(),
            align_of::<Option<ToolCallReceipt>>(),
        ),
        (
            "CollectedFinanceFact",
            size_of::<CollectedFinanceFact>(),
            align_of::<CollectedFinanceFact>(),
        ),
        (
            "CollectedPriceFact",
            size_of::<CollectedPriceFact>(),
            align_of::<CollectedPriceFact>(),
        ),
        (
            "CollectedSalesFact",
            size_of::<CollectedSalesFact>(),
            align_of::<CollectedSalesFact>(),
        ),
        (
            "CollectedAdvertisingFact",
            size_of::<CollectedAdvertisingFact>(),
            align_of::<CollectedAdvertisingFact>(),
        ),
        (
            "CollectedStockFact",
            size_of::<CollectedStockFact>(),
            align_of::<CollectedStockFact>(),
        ),
        (
            "SnapshotDescriptor",
            size_of::<SnapshotDescriptor>(),
            align_of::<SnapshotDescriptor>(),
        ),
    ];

    for &(name, size, align) in entries {
        eprintln!("TYPE_SIZE {name}: size={size} align={align}");
    }

    // Architecture-aware 64-bit size budgets for hot-path errors, receipts, and results.
    #[cfg(target_pointer_width = "64")]
    {
        assert!(
            size_of::<OzonError>() <= 56,
            "OzonError={}",
            size_of::<OzonError>()
        );
        assert!(
            size_of::<Result<Value, OzonError>>() <= 56,
            "Result<Value, OzonError>={}",
            size_of::<Result<Value, OzonError>>()
        );
        assert!(
            size_of::<WbError>() <= 56,
            "WbError={}",
            size_of::<WbError>()
        );
        assert!(
            size_of::<PerformanceError>() <= 56,
            "PerformanceError={}",
            size_of::<PerformanceError>()
        );
        assert!(
            size_of::<OzonReportSourceError>() <= 16,
            "OzonReportSourceError={}",
            size_of::<OzonReportSourceError>()
        );
        assert!(size_of::<BoundedBodyError>() <= 16);
        assert!(size_of::<QuotaError>() <= 16);
        assert_eq!(size_of::<ToolCallReceipt>(), 8);
        assert_eq!(
            size_of::<Option<ToolCallReceipt>>(),
            8,
            "Option<ToolCallReceipt> should use NonZeroI64 niche"
        );
    }
}
