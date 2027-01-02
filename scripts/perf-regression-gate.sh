#!/usr/bin/env bash
# Deterministic PR performance regression gate and scheduled release benchmark runner.
#
# --deterministic : runs zero-flakiness heap allocation budgets, type-size budgets,
#                   and concurrency/coalescing/revocation invariants on every PR.
#                   Does NOT run noisy debug-mode timing loops.
# --release-bench : runs release-mode statistical micro-benchmarks (10..10,000 billing
#                   buckets, RegistrySource, QuotaKey, tool_output, AnalyticsCache, WB)
#                   and compares output against config/perf-baseline.json.
set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"

mode="${1:---deterministic}"
case "$mode" in
  --deterministic)
    default_report="$project_root/target/perf-deterministic-report.txt"
    ;;
  --release-bench)
    default_report="$project_root/target/perf-release-report.txt"
    ;;
  *)
    echo "usage: $0 [--deterministic|--release-bench]" >&2
    exit 64
    ;;
esac

report_file="${PERF_REPORT_PATH:-$default_report}"
mkdir -p "$(dirname "$report_file")"
: > "$report_file"

run_and_capture() {
  "$@" 2>&1 | tee -a "$report_file"
}

if [[ "$mode" == "--deterministic" ]]; then
  echo "==> Deterministic performance budgets (allocations, type sizes, concurrency)"
  run_and_capture cargo test --locked -p mcp-ozon --features allocation-profiling \
    --test perf_type_sizes -- --nocapture
  run_and_capture cargo test --locked -p mcp-ozon --features allocation-profiling \
    --test perf_hot_paths -- quota_key_construction_is_zero_allocation registry_load_unchanged_reuses_read_buffer --nocapture
  run_and_capture cargo test --locked -p mcp-ozon --features allocation-profiling --lib \
    -- commercial::billing::tests::perf::billing_reserve_at_1000_buckets_avoids_linear_heap_reallocation \
       commercial::billing::tests::perf::cached_ledger_serialization_matches_serde_json_byte_for_byte \
       config::registry_source::tests:: \
       server::tool_output::tests::tool_output_json_avoids_repeated_growth_allocations \
       server::tool_output::tests::oversized_typed_struct_is_rejected_before_full_traversal_in_json_mode \
    --nocapture
  run_and_capture cargo test --locked -p mcp-wb-client --features allocation-profiling --lib \
    wb::seller_stock_report::perf_tests::validate_items_1000x1000_avoids_btree_node_churn \
    -- --nocapture
  run_and_capture cargo test --locked -p mcp-ozon-client --lib \
    -- seller_oauth::tests::versioned_token_store_caches_valid_tokens_and_invalidates_on_revoke \
       seller_oauth::tests::issue_does_not_cache_token_when_concurrent_revocation_advances_version \
    --nocapture
  run_and_capture cargo test --locked -p mcp-transport --lib \
    marketplace_quota::tests::wb_quota_key_accepts_json_escaped_sid \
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

  if [[ -f "$project_root/config/perf-baseline.json" ]] && command -v python3 >/dev/null 2>&1; then
    echo "==> Comparing release measurements against config/perf-baseline.json" | tee -a "$report_file"
    python3 -B - "$project_root/config/perf-baseline.json" "$report_file" <<'PY' | tee -a "$report_file"
import json, re, sys

baseline = json.load(open(sys.argv[1], encoding="utf-8"))
report_text = open(sys.argv[2], encoding="utf-8").read()
ref = baseline.get("release_reference_metrics", {})

print("BASELINE_COMPARISON (reference:", baseline.get("reference_platform", "unknown"), ")")
for line in report_text.splitlines():
    m = re.match(r"^(PERF|ALLOC)\s+(\S+):\s+(.*)$", line)
    if not m:
        continue
    tag, name, rest = m.groups()
    if name in ref:
        print(f"  {tag} {name}: current=[{rest}] reference={json.dumps(ref[name], sort_keys=True)}")
PY
  fi
fi

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo "### Performance regression report (${mode#--})"
    echo '```text'
    if [[ "$mode" == "--deterministic" ]]; then
      grep -E '^(TYPE_SIZE|ALLOC) ' "$report_file" || true
    else
      grep -E '^(TYPE_SIZE|PERF|ALLOC|BASELINE_COMPARISON|  (PERF|ALLOC))' "$report_file" || true
    fi
    echo '```'
  } >> "$GITHUB_STEP_SUMMARY"
fi
