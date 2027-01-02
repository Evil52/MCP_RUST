#!/usr/bin/env bash
# Deterministic PR performance regression gate and scheduled release benchmark runner.
#
# --deterministic : runs zero-flakiness heap allocation budgets, type-size budgets,
#                   and concurrency/coalescing/resource-release invariants on every PR.
# --release-bench : runs release-mode statistical micro-benchmarks (10..10,000 billing
#                   buckets, RegistrySource, QuotaKey, tool_output, AnalyticsCache, WB)
#                   for scheduled/manual tracking without making shared PR runners flaky.
set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"

mode="${1:---deterministic}"
case "$mode" in
  --deterministic|--release-bench) ;;
  *)
    echo "usage: $0 [--deterministic|--release-bench]" >&2
    exit 64
    ;;
esac

report_file="${PERF_REPORT_PATH:-$project_root/target/perf-report.txt}"
mkdir -p "$(dirname "$report_file")"
: > "$report_file"

run_and_capture() {
  "$@" 2>&1 | tee -a "$report_file"
}

if [[ "$mode" == "--deterministic" ]]; then
  echo "==> Deterministic performance budgets (allocations, type sizes, concurrency)"
  run_and_capture cargo test --locked -p mcp-ozon --features allocation-profiling \
    --test perf_type_sizes --test perf_hot_paths -- --nocapture
  run_and_capture cargo test --locked -p mcp-ozon --features allocation-profiling --lib \
    -- commercial::billing::tests::perf::billing_reserve_at_1000_buckets_avoids_linear_heap_reallocation \
       commercial::billing::tests::perf::cached_ledger_serialization_matches_serde_json_byte_for_byte \
       config::registry_source::tests::load_async_coalesces_concurrent_waiters_and_reflects_revocation_linearizably \
       server::tool_output::tests::tool_output_json_avoids_repeated_growth_allocations \
    --nocapture
  run_and_capture cargo test --locked -p mcp-wb-client --features allocation-profiling --lib \
    wb::seller_stock_report::perf_tests::validate_items_1000x1000_avoids_btree_node_churn \
    -- --nocapture
  run_and_capture cargo test --locked -p mcp-transport --lib \
    meter::tests::active_reservation_releases_writer_before_settlement_and_reacquires_for_reversal \
    -- --nocapture
  run_and_capture cargo test --locked -p mcp-ozon-client --lib \
    seller_oauth::tests::versioned_token_store_caches_valid_tokens_and_invalidates_on_revoke \
    -- --nocapture
else
  echo "==> Release-mode statistical hot-path benchmarks"
  run_and_capture cargo test --locked --release -p mcp-wb-client --features allocation-profiling --lib \
    wb::seller_stock_report::perf_tests -- --nocapture
  run_and_capture cargo test --locked --release -p mcp-ozon-client --features allocation-profiling --lib \
    ozon::analytics_cache::tests::profile_analytics_cache_hot_path -- --nocapture
  run_and_capture cargo test --locked --release -p mcp-ozon --features allocation-profiling \
    --test perf_type_sizes --test perf_hot_paths -- --nocapture
  run_and_capture cargo test --locked --release -p mcp-ozon --features allocation-profiling --lib \
    -- commercial::billing::tests::perf:: \
       server::tool_output::tests::profile_tool_output_json_serialization \
    --nocapture
fi

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo "### Performance regression report (${mode#--})"
    echo '```text'
    grep -E '^(TYPE_SIZE|PERF|ALLOC) ' "$report_file" || true
    echo '```'
  } >> "$GITHUB_STEP_SUMMARY"
fi
