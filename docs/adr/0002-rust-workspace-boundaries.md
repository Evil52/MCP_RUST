# ADR 0002: Incremental Rust workspace boundaries

- Status: accepted, with storage, marketplace types, optimizer, transport, API clients and reporting extracted
- Date: 2026-09-09
- Scope: source organization, build/test coverage; no deployment change

## Decision

Start with a dependency leaf: private `mcp-storage` owns supervised PostgreSQL
sessions, transport bounds and contention measurements. It depends only on
Tokio, tokio-postgres and tracing, never on marketplace or control domains.
`mcp-ozon` depends on it; `mcp_ozon::postgres` remains a compatibility facade.
Repositories retain their SQL, role checks and transaction ownership. This is
not a generic storage repository crate or a pool migration.

Workspace lints are inherited by all internal crates. Default members and explicit
`--workspace` quality/coverage commands include every crate. Docker builders copy the
new crate, development watchers observe it and Sonar receives its sources.
No third-party version is upgraded by this extraction.

### Second boundary: marketplace value types

`mcp-marketplace-types` now owns `StoreId`, `Marketplace` and the three
credential containers. It has no application, HTTP, database or environment
dependency; only Serde and Schemars (plus JSON test support). Ozon clients
depend directly on these types, no longer on the large application `config`
module. Configuration also no longer imports credentials from the WB client.
Existing `mcp_ozon::config` and `mcp_ozon::wb::WbCredentials` paths re-export
the same types, preserving callers and wire contracts.

Credential loading/validation, registry authorization and secret lifetime are
unchanged. These containers redact `Debug` but do not claim zeroization or
cryptographic storage. Tests check serialization, schema shape and redaction.
All crates inherit the workspace quality policy.

### Third boundary — deterministic recommendations

`mcp-ads-optimizer` owns the Ozon evidence model, validation, evaluation,
integer budget allocation and the associated contract tests. Its inputs supply
the observation time. The crate has no database, async runtime, marketplace
client or Control dependency. Run `cargo test --locked -p mcp-ads-optimizer`
to check the engine independently.

`mcp_ozon::reporting::ads_optimizer` re-exports the engine. The reporting
crate owns snapshot preparation, published data, WB reports and the journal.
The application owns the CLI.

### Shared transport

`mcp-transport` owns bounded HTTP response reads, the retry policy and shared
quota coordination. All callers share one process-wide quota instance. The
database-backed coordinator uses `mcp-storage`. Credential selection, allowed
hosts and paths, request pacing and vendor-specific retry budgets stay with
the clients. The application preserves `mcp_ozon::marketplace_quota` for callers.
Loopback HTTP fixtures are enabled by dev-dependencies only.

### Ozon API clients

`mcp-ozon-client` owns the read-only Seller and Performance clients. Client
errors, allowlists, throttling, token refresh and bounded checkpoint attempts
travel with their tests. Reports own posting-sales aggregation and the
application owns guarded writes. The application re-exports the client APIs
through `ozon` and `ozon_performance`. Control can share the Performance pacing gate
without giving the read client an API for mutations.

### Wildberries API client

`mcp-wb-client` owns the Wildberries read client, endpoint and host policies,
request validation, pacing, quota handling and response decoding. Like the
Ozon client, it depends on `mcp-marketplace-types` and `mcp-transport`.
The client defines `WB_FINANCE_FIELDS` so it can validate requests without
a dependency on reporting. The application preserves `mcp_ozon::wb` and
the existing financial field import path.

Client tests exercise vendor contracts in each crate. Tests that coordinate
a client with an application report stay with the collector. The application
enables synthetic clients through the `test-support` dev-dependency feature.

### Reporting

`mcp-reporting` owns the calendar and schedule, source adapters, checkpoints,
snapshot validation and publication, financial reconciliation, KPI calculations,
MCP read models, HTML/XLSX rendering, outbox and mail delivery. It uses both
marketplace clients, shared transport, storage and the optimizer. It builds
independently of the application, the MCP SDK and Control.

`ReportRegistry` exposes the manager role, a borrowed account owner and the
presence of marketplace bindings. The application implements it for the
validated access registry. The collection planner sorts and deduplicates
borrowed account IDs before allocating an owned ID for each output target.
`mcp-marketplace-types::identifiers` supplies the same identifier grammar to
registry validation and reporting.

`mcp_ozon::reporting` preserves the old imports. The application still loads
registry files and marketplace credentials, authorizes cost imports, configures
workers and dispatches source and advertising history jobs. The HTTP readiness
test stays with the application and uses a preconnected test database session.
The test-only claim constructors and readiness fixture require `test-support`
in downstream crates. The application enables this through a dev-dependency.

Run the full reporting suite against a temporary PostgreSQL database with

```sh
./scripts/with-position-test-db.sh cargo test --locked -p mcp-reporting --lib \
  --features allocation-profiling -- --include-ignored --test-threads=1
```

## Remaining application boundaries

Authentication, runtime configuration, Control and the MCP server share application
interfaces. Extract further crates as their inputs and outputs become explicit.
Keep dependencies one-way and verify each boundary with its own contract tests.
Preserve existing type paths, tool names, schemas, access checks and the
separation between Analytics and Control. The application package still owns
the binaries and composes the services.

## Structural regression gate

`python3 -B scripts/check-rust-structure.py` counts physical lines in first-party
`src`, `crates` and `tests` Rust files, including comments, blank lines and tests.
New files have a 1,000-line ceiling. Larger existing files have explicit current
budgets in `config/rust-structure-budget.json`: growth fails, shrinkage requires
tightening/removing the exception. Budget increases require explicit review;
editing the baseline is not a routine way to make CI green.

This is a review-size guard, not an AST/cyclomatic-complexity metric. The legacy
Clippy `too_many_lines` allowance concerns function bodies, not whole files,
and remains separate debt. New code still inherits all other denied lints.

## Verification

Run workspace tests including PostgreSQL contracts, strict Clippy, rustdoc,
formatting, the structural gate and shared Docker-builder contract. Require
95.8% line and 95.5% function coverage for each package and the workspace.
Keep both thresholds when moving code. Production rollout requires separate
evidence.

Local CI and the required `Core library source lines` job share
`scripts/sonar-reports.sh --rust-ci`.
Collect profiles once with `cargo llvm-cov --workspace`. Version 0.8.7 accepts
`--workspace` during collection. Its `report` subcommand selects packages
via repeated `--package` arguments derived from `cargo metadata --no-deps`.
This keeps a regression in a small crate visible even when the total passes.
Exclude `test_support` and `test_files` from both report types. LCOV retains
the runtime entrypoints for SonarQube. The LLVM thresholds use the default
test filters and the existing entrypoint exclusions. Inline tests can still
contribute to counts.

Before the LLVM reports, `scripts/sonar-lcov-normalize.py` (Python 3.11+)
merges duplicate LCOV paths and checks the Sonar input separately. It reads
the child members from `Cargo.toml` and requires 95.8% line coverage in each
member's `src/` directory, including test modules retained in LCOV. Missing
or empty member coverage fails the job.

The Semgrep and zizmor jobs validate their SARIF reports and keep the original
artifacts for inspection even when validation fails. Findings, missing runs,
failed invocations and error notifications block the gate. Before contacting
the scanner, the Sonar job rechecks both artifacts from the same workflow run.
