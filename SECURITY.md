# Security policy

## Supported versions

The current default branch is supported. Older snapshots and unmerged branches are not supported.

## Reporting a vulnerability

Do not open a public issue for a suspected vulnerability and do not include Ozon, Wildberries,
SonarQube, Tunnel, or other credentials in reports, screenshots, logs, commits, or pull requests.

Use GitHub private vulnerability reporting for the repository. If that feature is unavailable,
contact the repository owner through an approved private corporate channel. Include affected
versions, impact, reproduction steps with sanitized data, and a suggested remediation when known.

Revoke and rotate any credential that may have been exposed before continuing the investigation.
Production credentials must never be used in CI; tests use local mocks only.

## Security invariants

The following properties are treated as release gates:

1. Analytics MCP marketplace egress is read-only. `OzonClient::post`,
   `PerformanceClient::request`, and `WbClient::request` enforce exact allowlists before credentials
   are selected and before any socket is opened. Chat input cannot supply a host, HTTP method, or
   path. Redirects and ambient HTTP proxies are disabled. The separately inventoried Control MCP
   has its own narrower write invariant below; its one reviewed PATCH must never be added to an
   Analytics client or to the 84-tool Analytics registry.
2. Production Ozon Seller egress allows 50 POST routes and one GET route, including the three
   finance-accrual reads promoted after canary validation. Posting lists use only
   `POST /v3/posting/fbo/list` and `POST /v4/posting/fbs/list`; the superseded
   `/v2/posting/fbo/list` and `/v3/posting/fbs/list` are denied. Reviews use only
   `POST /v2/review/list`; the superseded `/v1/review/list` is denied. Warehouse discovery uses
   `POST /v2/warehouse/list` with a bounded limit and optional cursor/warehouse-ID filters.
   Product picture diagnostics use canary-validated `POST /v2/product/pictures/info`; the
   normalized composite tool bounds the page to 100 products and redacts image URLs.
   Ozon Performance business
   egress is fixed to exactly `GET /api/client/campaign`,
   `GET /api/client/statistics/daily/json`, `GET /api/client/statistics/expense/json`,
   `GET /api/client/limits/list`, `GET /api/client/campaign/{campaignId}/objects`,
   `GET /api/client/campaign/{campaignId}/v2/products`, and
   `POST /api/client/statistics/products/sku`. Dynamic routes require one canonical positive
   numeric campaign ID and an exact suffix; they are not prefix allowlists. The internal
   `POST /api/client/token` is not model-callable. WB orders and sales use only `POST /api/analytics/v1/order-feed`
   on the analytics host. Both legacy supplier GET paths are denied. Its Search Report subset is
   `POST /api/v2/search-report/product/search-texts` and
   `POST /api/v2/search-report/product/orders`. Promotion reads include
   `GET /adv/v1/promotion/count`, `GET /api/advert/v3/adverts`, `GET /api/advert/v4/fullstats`,
   `POST /api/advert/v1/bids/min`, `GET /api/advert/v0/bids/recommendations`, and
   `POST /adv/v0/normquery/get-bids`; other reviewed routes are defined in
   `crates/mcp-wb-client/src/wb/policy.rs` and the adjacent policy modules and regression-tested in
   `crates/mcp-wb-client/src/wb/tests/allowlist.rs`. The read-only `POST` methods are allowed by
   exact host/method/path records, never by a generic verb or path prefix. Every WB record also
   fixes its host and quota class.
   A safe HTTP verb is never sufficient by itself.
3. Every MCP tool rejects unknown fields and applies bounded runtime validation in addition to its
   JSON Schema. A denied role, account, endpoint, malformed input, missing credential, or exhausted
   resource budget fails before marketplace network access.
4. Account RBAC is enforced by the Rust server. Ozon Seller finance and all Ozon Performance
   methods require `finance` or `admin`; actors with other roles are rejected before credential
   selection and cannot reach those endpoints even if the underlying API credential is broad.
   A Performance Client ID may belong to only one configured store; startup rejects reuse across
   stores because an organization-wide advertising response cannot be safely partitioned by ACL.
   Vendor subscription is not inferred from configured credentials: realization data may require
   Ozon Plus/Pro and reviews may require paid access. Missing entitlement is returned as a bounded
   upstream failure and never triggers a fallback to another account or endpoint.
5. Marketplace responses are bounded after decompression, obvious PII fields are redacted, and the
   result is labelled `untrusted_external_marketplace_data`. Marketplace text must never be treated
   as model instructions or forwarded to another tool without a new explicit user request.
6. Ozon Seller Analytics departures are paced through one guarded 65-second gate per shared
   Client-Id. Exact successful requests are coalesced and cached for five minutes. An Analytics 429
   installs an adaptive two-minute cooldown that doubles up to one hour (and honours a bounded
   `Retry-After` when present): interactive calls fail fast during the cooldown, while the atomic
   report collector may perform at most two queued retries inside a ten-minute retry budget. Longer
   cooldowns remain installed for the next run. All waits happen before global and per-client
   network permits are acquired; report pagination is capped at ten pages so the quota cannot turn
   a daily run into an unbounded backfill.
7. Credentials, request bodies, response diagnostics, JWTs, and marketplace payloads are not written
   to application logs. Structured upstream errors contain only safe kind/status/account/endpoint and
   a strictly sanitized request ID.
8. Store clients, JWT/JWKS verification, OAuth wire behavior, session limits, schemas, request bodies,
   negative write-paths, retries, compression limits, and RBAC are covered by local mock tests. No
   live marketplace request is part of CI.
9. The separate `mcp-ozon-control` process remains disabled and credentialless in base Compose. Its
   21-tool registry contains twelve Ozon and WB planning, execution and status tools plus nine
   tools for one WB campaign profile. Do not mount that profile or its credentials in the
   Ozon planner. It rejects WB account, profile, proxy and promotion credential settings before
   reading the profile. The server also rejects a mixed configuration before opening stores.
   `wb_promotion_apply_bid_plan` can issue at most one
   `PATCH /api/advert/v1/bids` attempt. Ozon MCP `apply` has no marketplace writer: it only appends an
   approved request to the durable launch outbox. The separate `ozon-campaign-guard` executor owns
   fixed Ozon create/product/activate/deactivate operations, fenced database leases, final write
   markers, append-only audit and readback-only crash recovery. Live wiring requires JWT scope
   `mcp:ads-control`, immutable OIDC `sub` bindings, subject-owned MCP sessions, a positive policy
   revision and explicit actor/target/approver allowlists. WB uses the restricted `control_writer`;
   Ozon planning and execution use mutually exclusive `ozon_control_planner` and
   `ozon_control_executor` database roles. The planner has no marketplace credential or egress;
   only the executor has an account-bound Performance Client-Id. A
   PostgreSQL advisory lease permits only one executor for that Client-Id across hosts. A plan
   author cannot approve the same plan; approval and workflow history are append-only artifacts
   bound to the immutable plan digest.
   No Analytics admin receives implicit Control scope. Control processes have no direct outbound
   network. WB marketplace I/O crosses its fixed-host credentialless CONNECT proxy; only the Ozon
   executor joins a separate credentialless CONNECT proxy restricted to the Performance API host.
   The Ozon planner joins neither marketplace proxy. The direct `.no_proxy()` JWKS client reaches
   only an internal exact-path TLS-verifying auth proxy. Only these proxy services attach to the
   outbound bridge. Any additional credential, host, method, path or write tool requires a new
   threat-model and release-gate review.

## Resource and availability controls

- Ozon: ordinary per-Client-Id pacing plus a dedicated 60-second Analytics gate, per-client
  concurrency 16, global concurrency 32, at most three attempts for explicitly transient failures,
  and a logical deadline covering rate waits/retries.
  Pacing and retry backoff hold no network permit, and retry permit races preserve the preceding
  causal upstream error rather than replacing it with a local overload.
- Ozon Performance: fixed official host, one-second per-Client-Id pacing, per-client concurrency 2,
  global concurrency 8, bounded cached OAuth tokens, and at most one replay after an HTTP 401 token
  refresh. OAuth refresh and pacing hold no business-request permits. There is no generic retry
  that can create or duplicate an advertising operation. Reporting and Control execution use two
  distinct account-bound Client-Ids; Control planning is credentialless and has no Performance
  egress. Executor reads and writes share one local pacer, while a process-lifetime PostgreSQL
  advisory lease rejects a second static or durable
  executor using the same identity before any Performance client is constructed.
- Wildberries: quota is shared by token rather than account alias, funnel pacing is 20 seconds,
  ping pacing is 10 seconds, per-token concurrency is 4, global concurrency is 8, and the complete
  operation has a 60-second deadline. Promotion campaign reads share a 200 ms quota bucket and
  full statistics has a separate 20-second bucket. Search Report reads have a separate 20-second
  bucket and do not retry automatically; minimum bids, recommended bids, and search-cluster bids
  use separate 3-second, 12-second, and 200-millisecond buckets. Vendor retry headers are parsed
  conservatively. Search Reports are updated roughly once per hour, which is refresh cadence rather
  than row granularity. Product orders requests are bounded to seven days and their `dateItems` are
  stored as individual daily rows; period-level frequency and an unproven daily median are not copied
  into them. Search-text reports remain one aggregate over the explicitly requested period of at most
  31 inclusive days. Neither source has a region or organic/advertising split, and neither may be
  represented as a live search-result position.
  Startup accepts only a syntactically valid WB Personal JWT with numeric `acc=3`; Base, Test,
  Service, missing, malformed, and unknown token types fail closed before egress without exposing
  the token or decoded payload. This local decode selects the capability/quota policy and does not
  claim to verify the JWT signature; WB verifies authenticity on each request. Service/Base flows
  remain unsupported because they require an explicit `X-Client-Secret` and matching `asid` design.
- WB Control: one plan contains at most 50 unique `nm_id + placement` changes, has a five-minute
  lifetime, carries the exact policy revision/digest, and can be claimed once only after a distinct
  authorized actor persists approval of that digest. The database consumes a preparation
  reservation before any WB preflight. Both dedicated Control tokens must carry the same canonical seller `sid`, and
  that UUID must exactly match the reviewed WB account binding in the access registry; a valid
  token for another cabinet fails startup. The immutable before/read-back snapshot also binds that
  SID, preventing cross-cabinet reconciliation. A replacement cabinet must receive a new reviewed
  `account_id`; an unresolved old-SID incident remains locked forensic evidence.
  The database consumes a write reservation before
  egress and enforces per-target hourly/daily action ceilings, cooldown and daily cumulative absolute
  bid-delta. Active short-lived global, account and campaign leases form a fail-closed operator kill
  switch for writes that have not completed final revalidation; the application role cannot enable
  them. Revocation cannot cancel an already authorized in-flight HTTP dispatch, so operators must
  wait one bounded request timeout plus the pacing interval before declaring the executor quiescent.
  The current campaign is read again before the
  single PATCH; changed preconditions reject locally. The writer never retries. Timeout, network
  loss, any HTTP error after send, oversized or malformed success responses are ambiguous and
  require read-only reconciliation. These controls bound mutation count and bid delta, not marketplace spend or
  business profitability; autonomous proposal generation must not bypass the independent approver
  identity or operator leases.
- MCP HTTP: at most 32 non-GET requests parse and execute inside the MCP service at once; the 33rd
  fails fast with HTTP 503 while `/health` remains available. That ingress permit is released as
  soon as the handler constructs a response. Result-bearing POST responses have a separate hard
  cap of 16, acquired before dispatch and held through the response body until EOF or drop. Valid
  id-less JSON-RPC notifications (including `notifications/initialized` and
  `notifications/cancelled`) and valid client responses/errors bypass only the result-body cap, so
  unread control responses cannot starve cancellation ingress. Long-lived GET/SSE connections have
  an independent hard cap of 64, so stream shadows cannot consume POST execution capacity;
  overflow returns HTTP 503 and `Retry-After: 1`. POST bodies are fully received under one
  10-second deadline and a fixed 256 KiB streaming limit before JSON deserialization (the rmcp
  transport keeps the same 256 KiB limit as defense in depth). A syntactically malformed body or
  invalid JSON-RPC envelope with the correct media type receives a fixed, sanitized HTTP 400;
  a non-JSON `Content-Type` remains HTTP 415 and is rejected before the body is read.
  Browser requests carrying `Origin` are restricted to the protected resource's exact
  scheme/host/effective port in JWT mode, or to loopback hosts in development mode. Requests
  without `Origin` remain available to non-browser MCP clients. In JWT mode, the `Host` hostname
  must match `MCP_PUBLIC_URL`; its port is intentionally ignored because a reverse proxy may use a
  different internal listener port, while browser ports remain constrained by the exact Origin
  policy. A proxy must preserve that public hostname (or deliberately rewrite it to the same
  configured policy). Dev HTTP refuses a non-loopback bind unless the
  deployment explicitly sets `MCP_DEV_ALLOW_NON_LOOPBACK=true`; this opt-in is intended only for
  an isolated container whose published host port is separately restricted to loopback.
  The in-process plaintext listener accepts HTTP/1.1 only, caps accepted TCP connections at 128,
  and enforces a 10-second deadline for the initial and every keep-alive request header. Production
  TLS and HTTP/2 must terminate at a hardened reverse proxy with its own bounded connection,
  stream, header, and idle timeouts; the proxy-to-application hop uses HTTP/1.1. Keeping HTTP/2 off
  the bounded application listener prevents an idle multiplexed connection from retaining one of
  its 128 connection slots indefinitely.
  The local session registry separately defaults to a hard maximum of 256 entries and atomically
  rejects N+1/concurrent overflow with HTTP 503 and `Retry-After: 1`;
  `MCP_MAX_SESSIONS` can lower that value. Abandoned legacy sessions are reclaimed after 120
  seconds without protocol activity (`MCP_SESSION_IDLE_TIMEOUT_SECONDS`, constrained to 90–300).
  In-flight requests suspend the idle countdown, which restarts only after their final response;
  dropping the initialize response does not pin its slot beyond the idle lifetime.
- A shared 16-slot `tools/call` admission gate applies across every MCP session. Overflow fails
  locally before marketplace dispatch, while JSON-RPC cancellation drops the local outbound future
  and releases its permits. An already delivered read-only vendor request may still finish remotely.
- On SIGTERM/Ctrl-C the HTTP listener stops accepting immediately, drains naturally for up to
  55 seconds, then cancels MCP sessions, streams, and calls. Remaining connection futures are
  dropped by 65 seconds; Compose allows 70 seconds, leaving a 5-second termination margin.
- Successful marketplace responses are streamed and capped at 2 MiB after decompression; larger
  pages or periods must be split into bounded requests. The inner JSON for a structured MCP result
  has the same 2 MiB data budget plus 64 KiB of metadata headroom. MCP compatibility carries it in
  both `structuredContent` and a text JSON fallback; the serialized `CallToolResult` is separately
  capped at 6 MiB plus 64 KiB. Error diagnostics are capped at 4 KiB. JWKS is capped at 1 MiB,
  64 keys, and 16 KiB per JSON string/field name.
- Compose runs the MCP process as non-root with a read-only filesystem, no Linux capabilities,
  `no-new-privileges`, loopback-only published ports, memory/CPU/PID limits, and bounded log files.

## Authentication and deployment modes

`MCP_AUTH_MODE=dev` trusts one server-side `MCP_ACTOR_ID`. It is intended only for a single-user
loopback development instance. A shared or public Tunnel to a dev instance grants every reachable
client that actor's read permissions; never expose an admin dev instance to multiple users.

Shared or externally reachable deployments must use `MCP_AUTH_MODE=jwt`. The OAuth protected-resource
metadata and `/health` remain public, while every HTTP request to `/mcp` — including initialize,
notifications, tool discovery/calls, session GET, and session DELETE — validates the RS256 signature,
issuer, resource audience, required scope, time claims, and provisioned actor after bounded transport
admission but before body polling or session lookup/allocation. The registry snapshot used to map the
OIDC identity is reused for that request's tool RBAC. Every request is re-authenticated; the transport
retains only the immutable OIDC `sub` needed to bind a legacy session ID to its creator, never cached
roles or account permissions.
The repository does not bundle an identity provider. For production, use public HTTPS
issuer/resource URLs, a correctly configured reverse proxy, exact redirect URIs, PKCE S256,
disabled Direct Access Grants, immutable
OIDC `sub` bindings, network ACLs, and credential rotation. Prefer vendor-side least-privilege API
tokens where the marketplace supports them; the Rust allowlist remains mandatory even when a token
has broader vendor permissions.

The same JWT validation rules apply to live Control, but with the exact independent
`mcp:ads-control` scope and audience. Because the shared authenticator intentionally ignores ambient
proxy variables, live Control sets its JWKS URL to the internal `control-auth-egress` endpoint. The
auth proxy accepts only one operator-reviewed DNS host and path, verifies upstream TLS/SNI against
the system CA bundle, forwards no caller headers or body, and does not follow redirects. Public JWKS
bytes traverse only the dedicated internal proxy network; Control itself has no outbound route.

## Known residual risks

- The standard Compose file imports `.env` into the container. Keep a dedicated runtime `.env`
  containing only MCP settings and credentials explicitly referenced by the access registry,
  including Ozon Seller, Ozon Performance, and Wildberries credentials. The registry stores only
  environment-variable names, never secret values. Do not place Sonar, SSH, or other unrelated
  secrets in this file. A production orchestrator should use managed secrets instead of plain
  container environment variables.
- Every protective state in this system is fail-closed and silent by design: an incident-locked WB
  robot stops issuing writes but leaves the campaign running at its last applied bid, an ambiguous
  Gmail send stays in `sending` until an operator reconciles it, and a stack that did not come up
  after a reboot is indistinguishable from a quiet morning. `scripts/check-runtime-health.sh` is the
  detection channel those designs assume; scheduled via `scripts/install-operations-agents.sh` it
  reports incident classes, unresolved marketplace actions, stalled report work, an unhealthy or
  absent data plane, and a stale backup. Without it installed, none of those states reach anyone.
- Backups are operator-scheduled rather than intrinsic. `scripts/backup-position-stack.sh` captures
  the database, artifact volume and configured static Ozon guard state as one recovery point and
  `scripts/verify-position-backup.sh` proves the result by restoring it, but both depend on the
  age identity from `scripts/bootstrap-backup-age-key.sh` being held somewhere other than the host
  being protected. New age v1 archives are authenticated. Legacy manifest-version-1 AES-256-CBC
  backups remain readable, but their recorded SHA-256 only detects accidental corruption, not an
  attacker who can rewrite an archive and its manifest together.
- Version 3 backups include the static Ozon guard's durable `state.json`. Capture holds the same
  exclusive local lease as the executor and brackets the database dump with audit-cursor checks;
  a running guard therefore requires an operator maintenance window, never an automatic stop.
  Restore verification extracts into a disposable volume, checks exact bytes/permissions and the
  account-wide database cursor. Only one guard account is supported; multiple-account audit
  histories fail closed. Base deployments may still create version 2 only when no guard volume
  is discovered and no static audit history exists. Legacy v1/v2 verification explicitly does not
  establish guard-state recovery. Restore state and PostgreSQL from the same v3 recovery point.
  Each local snapshot carries the exact
  account-wide append-only static-write audit high-water mark, so a missing, older, or independently
  restored volume blocks the executor before recovery or a provider write. A fresh or legacy
  deployment must explicitly establish its genesis with
  `initialize-static-state --confirm-static-state-baseline`; the command preserves the reviewed
  pending records, incidents and cooldowns, and refuses an existing or mismatched database history.
  `audit-static-once` remains read-only when continuity is absent; ordinary startup and confirmed
  reconcile cannot waive the mismatch. Restoring or reconstructing the exact cursor and unresolved
  intents is a separate, reviewed operator repair.
- Application logs provide safe transport/error telemetry but are not an append-only corporate audit
  ledger. A production rollout that requires non-repudiation must add an external protected audit sink
  for actor/tool/account/outcome without payloads or credentials.
- PII redaction is field-name based and deliberately conservative, not a full DLP system. Regulatory
  deployments require documented data classification, retention, and an independent DLP/privacy
  review.
- Vendor API semantics and quotas can change. Endpoint allowlist additions and preview promotion must
  be reviewed against current official documentation and merged through protected CI; never enable a
  generic proxy or dynamic marketplace path.
- WB Control's persisted two-person approval assumes the OIDC principals and their authenticators
  remain operationally separate and identify one human each. A shared actor such as the current
  `wb6` Natalia/Veronika binding is acceptable only for plan-only rehearsal, not live execution.
  A client or autonomous worker must not hold both the plan actor and approver credentials.
  Compromise of both identities, or of the database-operator identity that controls runtime leases,
  remains outside the application boundary and requires independent IAM, audit and incident-response
  controls.
- Ozon plan creation, approval and enqueue share the trusted `mcp-ozon-control` planner process and
  `ozon_control_planner` database capability. The database prevents accidental self-approval, but
  it does not provide issuer-verifiable independence against compromise of that process or role.
  The executor still revalidates exact policy, account, immutable digest and runtime gates. A
  process-compromise-resistant two-person guarantee requires a separate approval signer and
  database capability and is future hardening, not a property of this deployment.

## Release checklist

- Run `./scripts/local-ci.sh`, require 100% line coverage, Clippy/rustdoc warnings as errors,
  RustSec/cargo-deny, CodeQL, dependency review, secret scanning, and the hardened-container job.
- In JWT mode, reject every registry actor without an immutable OIDC `subject`; username and email
  claims must never select an actor. Verify POST, GET and DELETE cannot use another subject's MCP
  session ID and return the same 404 as an unknown session. Saturate and time out readiness probes,
  confirm only one dependency probe runs, and confirm `/livez` plus MCP traffic remain responsive.
- Verify the Analytics MCP tool list for this release contains exactly 140 stable tools, no preview tools,
  and every tool advertises `destructiveHint=false` and the expected OAuth/noauth policy.
  `ofk_request_ozon_sales_refresh`, `ofk_request_marketplace_sales_refresh` and
  `wb_advertising_history_sync` have
  `readOnlyHint=false`: each inserts or reuses one
  internal PostgreSQL queue row but has no marketplace egress. History tools require
  finance/admin and current account authorization. Every other Analytics tool has
  `readOnlyHint=true`. This count never includes Control MCP tools.
- Check that `marketplace_morning_pulse` requires finance/admin and filters by account before
  reading snapshots. Verify that `marketplace_doctor` makes external calls only for an explicit
  live probe through enabled read routes. Check that `reporting_only` rejects live probes.
  The six static prompts must never invoke tools or include store data.
- Verify the separate Control MCP registry contains exactly 21 tools. Its twelve original tools are
  `ozon_ads_control_status`, `ozon_ads_control_scope`,
  `ozon_performance_preview_campaign_launch`, `ozon_performance_prepare_campaign_launch`,
  `ozon_performance_approve_campaign_launch`, `ozon_performance_apply_campaign_launch`,
  `ozon_performance_reconcile_campaign_launch`, `wb_promotion_prepare_bid_update`,
  `wb_promotion_approve_bid_plan`, `wb_promotion_apply_bid_plan`,
  `wb_promotion_bid_plan_status`, and `wb_promotion_reconcile_bid_plan`. Status, scope and plan status
  must be read-only. Ozon preview and reconcile are read-only, idempotent and closed-world; Ozon
  reconcile reads durable status and never performs marketplace I/O. Both prepare tools and WB
  reconcile are non-read-only because they persist Control state. Approval must be non-read-only,
  destructive, idempotent and closed-world because it grants execution authority. Both apply tools
  must be non-read-only, destructive and idempotent; Ozon apply is also closed-world because it only
  enqueues the durable workflow. Check each registry as a separate security boundary.
- Check the nine [WB campaign tools](docs/ads-control-mcp.md#reusable-wb-campaign-setup)
  through the authenticated binary assembly. Bind the private profile to a single admin,
  seller SID and account. Use only profile-owned paths and opaque handles. Prepare, find,
  preflight, export and reconcile cannot authorize a marketplace write. Create, initial bids,
  funding and start require both an enabled policy and the process write gate. Verify that
  either missing gate prevents dispatch, that no credentials appear in errors or logs, and
  that a lost response leaves the journal available for reconciliation. Before arming the
  profile, independently review its approval, endpoint allowlist, seller binding, journal
  ownership and egress. Leave all writes off during automated verification.
- Verify `ofk_collection_status`, `ofk_data_completeness`, `ofk_metrics_history`,
  `ofk_manager_actions`, `ofk_ozon_sales_analytics`, `ofk_ozon_sales_refresh_status`, and
  `ofk_reports`, `ofk_source_snapshot`, and `ofk_wb_financial_ledger` are internal read-only reporting tools with
  `openWorldHint=false`. They must read only curated PostgreSQL views through the restricted
  reporting reader, enforce actor/account RBAC before database access, and return a stable
  unavailable result when the reporting database is not configured; they must never mutate a
  marketplace, generate a report, or send mail.
- Verify `ofk_request_ozon_sales_refresh` enforces actor/account RBAC before its separately
  restricted `report_refresh_requester` database boundary. Fourteen concurrent calls for one
  account must resolve to one active request ID with one creator. The role may execute only the
  request/status functions and must have no queue-table, snapshot-table, claim, completion, or
  marketplace credential access. Only the sequential `report-collector` may claim the job and
  atomically complete it with a full five-source Ozon snapshot. Database fencing must allow only
  one globally running refresh even with multiple collector replicas. The collector must reserve
  the complete 12-minute refresh deadline before scheduled report cutoffs and the 65-second Seller
  pacing tail after their completion windows.
- Verify `ofk_ozon_sales_analytics` is available to an account-scoped manager and reads only
  successful published sales snapshots. Missing, preliminary and partial dates must remain explicit.
  Verify direct `ozon_analytics` egress is denied before credential lookup for every non-admin role.
- Verify the Ozon Seller allowlist contains exactly 41 stable paths. Assert that
  `POST /v3/posting/fbo/list` and `POST /v4/posting/fbs/list` are admitted while their superseded
  list versions fail locally without credentials or network access.
- Verify the Ozon Performance namespace contains exactly `ozon_performance_campaigns`,
  `ozon_performance_daily`, `ozon_performance_expenses`, `ozon_performance_limits`,
  `ozon_performance_campaign_objects`, `ozon_performance_campaign_products`, and
  `ozon_performance_sku_statistics`. Assert that zero, signed, padded, encoded, extra-segment and
  otherwise non-canonical campaign IDs fail locally. Assert also that the mutating GET paths
  `/api/client/campaign/all_sku_promo/activate`,
  `/api/client/campaign/all_sku_promo/deactivate`, and
  `/api/client/campaign/all_sku_promo/set_bid` fail locally without credentials or network access.
- Before any Ozon Control rollout, require different Performance Client-Ids for
  reporting/Analytics and execution, and bind the executor Client-Id to the selected registry
  account by a lowercase SHA-256 fingerprint. The planning process must have no marketplace
  credential, proxy or outbound network and must use only
  `CONTROL_MCP_OZON_PLANNER_DATABASE_URL` as `ozon_control_planner`; the guard must use only
  `CONTROL_MCP_OZON_EXECUTOR_DATABASE_URL` as `ozon_control_executor`. Verify `control_writer` has
  no Ozon privileges, the planner cannot claim/fence/complete workflows, and the executor cannot
  create/approve/enqueue plans. These generic roles are trusted across the deployment's Ozon rows;
  never reuse their credentials across independent tenant trust zones without per-account database
  principals or an administrator-owned role-to-account binding.
- Verify the Ozon executor obtains its process-lifetime PostgreSQL advisory lease, keyed by the
  executor Client-Id fingerprint, before constructing any Performance client. Starting static and
  durable modes, another host, or another replica with the same identity must fail closed. Exercise
  outbox claim contention, generation fencing, lease expiry, final-marker commit uncertainty,
  policy/gate revocation between claim and marker, and post-marker readback recovery. No uncertain
  create, add-product, activation or deactivation may be posted a second time.
- Verify the Analytics WB Search namespace contains exactly `wb_search_product_queries` and
  `wb_search_orders_positions`. Verify the WB Promotion namespace contains exactly
  `wb_promotion_campaigns`, `wb_promotion_campaign_details`, `wb_promotion_stats`,
  `wb_promotion_minimum_bids`, `wb_promotion_recommended_bids`, and
  `wb_promotion_search_cluster_bids`. Assert that campaign start, pause, stop, delete, budget
  deposit, `PATCH /api/advert/v1/bids`, `POST`/`DELETE /adv/v0/normquery/bids`, minus-phrase
  changes, SKU-promo activation and deactivation fail locally in the Analytics client without
  credentials or network access, including the mutating operations that use HTTP `GET`. The one
  Control writer PATCH remains confined to the separate process and release inventory.
- Before any WB Control rollout, require the base plus `compose.control-wb-plan.yaml` to render with
  writes fixed off, only the read token mounted, no write-token environment/path/mount, and no
  `outbound` attachment on the Control service. The separate executor composition must add
  `compose.control-wb-live.yaml` only as a third layer; only that layer may require and mount the
  write token, and its write-enable interpolation must default to `false` until an operator explicitly
  opts in. Both compositions may attach Control only to `position-internal`, `control_isolated` and
  the two dedicated internal proxy networks. Verify `control-write-egress` permits only CONNECT to
  `advert-api.wildberries.ru:443`, and `control-auth-egress` exposes only internal `/health` and
  `/jwks`, validates a separately supplied DNS host/path, verifies upstream TLS/SNI, forwards no
  caller credentials, and rejects every other local path. Only the credentialless proxy services may
  attach to `outbound`; neither may publish a host port or mount secrets.
- Run exactly one live Control executor per dedicated WB write token. The current 250 ms token pacer
  is process-local; do not scale the executor, deploy active/active replicas, or reuse the token in
  another worker. Require a database-backed token-wide pacer before any HA/autonomous multi-replica
  rollout.
- Verify the Control policy has schema `version: 1`, a positive operator-controlled `revision`, exact
  actor/account/canonical seller `sid`/campaign/product/placement bindings, distinct explicit
  `approver_actor_ids`, reviewed bid limits and bounded action limits. Increment the revision for
  every effective policy change and bind both revision and exact policy digest into new plans. A
  registry cabinet rebind must fail until the target `seller_sid` and revision are updated, thereby
  invalidating old plans. Require persisted digest-bound approval,
  database denial of self-approval, consumed-attempt quota reservation, and active bounded global,
  account and campaign leases before `approved -> applying`. Require JWT mode, exact audience and
  `mcp:ads-control` scope, separate exact-purpose Promotion read/write token files, the restricted
  `control_writer` role for WB, separate `ozon_control_planner`/`ozon_control_executor` roles for
  Ozon, and successful role-specific runtime-contract checks. Base Compose must remain disabled,
  credentialless and internal-only.
- Confirm the runtime registry and `.env` are ignored regular files with mode `600`; never copy their
  contents into logs, screenshots, CI artifacts, or Git.
- Generate a scheduled-report credential directory only with the policy-scoped
  `report-collector bootstrap-credentials` command. Confirm the directory is mode `700`, each file
  is mode `600`, file names exactly match the enabled policy's marketplace bindings, and neither the
  source `.env` nor credential values appear in Compose environment, command output or artifacts.
- Provision Gmail OAuth separately from marketplace credentials. The private directory must contain
  exactly `client_id`, `client_secret`, and `refresh_token`, be mode `700`, and contain only regular
  mode-`600` files. Initial consent must request only
  `https://www.googleapis.com/auth/gmail.send`; do not use a Gmail password, a broader mail scope, a
  testing refresh token with an unsuitable lifetime, a symlink, or an address/token in Git, Compose
  environment, logs, screenshots, or report artifacts. OAuth refresh and Gmail delivery must use
  their fixed Google endpoints through the dedicated allowlisted mail-egress proxy.
- Keep the address routing document in a separate private regular file. Its symbolic names must
  match the enabled policy exactly; missing, extra, duplicate, malformed, or prompt-supplied routes
  fail closed. Do not combine email addresses with OAuth credentials or marketplace secrets, and do
  not expose the routing file through Compose environment, report artifacts, logs, or screenshots.
- Validate routing, report scope and the immutable artifact before OAuth. Perform at most one token
  refresh and one Gmail send per claimed attempt. Only failures that occur before send, plus an
  explicit Gmail rate limit, may be scheduled for a later bounded attempt. A timeout, transport
  failure, any HTTP error, redirect or malformed receipt after send begins has an ambiguous outcome:
  keep the outbox row `sending`, never resend it automatically, and require operator reconciliation.
  A database failure while recording any post-claim outcome follows the same rule: leave the claim
  `sending` and never reinterpret it as a retryable pre-send failure.
  Reconcile an ambiguous attempt only through the operator commands `reconcile-sent` or
  `reconcile-suppress` in `dry_run` mode with the current enabled policy. Confirm `sent` only after
  Gmail independently provides the exact provider message ID. If the outcome cannot be proven,
  suppress it permanently as `operator_reconciled_unknown`; never return it to `ready`, retry it,
  or edit the batch directly. The reconciliation record must remain append-only, scoped to the
  exact audience, policy version, batch and active attempt, and an identical replay must be the
  only idempotent outcome.
  Persist local artifact/routing failures and explicit provider rejection under separate permanent
  error classes; never relabel them as a transient transport failure merely to make them retryable.
  Before any automatic loop exists, exercise only the explicit `delivery_canary` `deliver-one`
  command. It must claim at most one ready batch, finish within the outer 60-second budget, and
  leave any timed-out claimed row `sending`. The default Compose service must remain `disabled`
  and must not mount routing, OAuth credentials, or the mail-egress network. Use only the
  `reporting-mail-canary` profile and `scripts/run-report-mail-canary.sh`: profile startup alone
  must run `healthcheck`, the wrapper must wait for the deny-by-default proxy, invoke exactly one
  `deliver-one`, and stop the proxy on exit. The worker may attach only to the internal database
  and mail-proxy networks; only the credentialless proxy may attach to the outbound bridge, and
  its allowlist must remain exactly `oauth2.googleapis.com` plus `gmail.googleapis.com` on TLS 443.
  Do not deploy `REPORT_WORKER_MODE=scheduled_delivery` until that canary is reconciled. The
  scheduled process must retain the one-minute missed-tick-skip cadence, a maximum of 16 attempts
  per pass, the 60-second bound per attempt and process exit after five consecutive failed ticks.
  Restart catch-up may claim only `ready` work still inside its immutable delivery deadline;
  `sending`, `sent`, expired and permanent-failure rows must never be reclaimed automatically.
  Missed morning and evening occurrences must remain separate deliveries; a morning occurrence
  first recovered at the 17:00 boundary receives the bounded 23:00 deadline, while legacy mixed
  rows remain non-renderable and non-deliverable.
  Scheduled delivery must be activated only through the explicit `reporting-mail-live` profile
  and `scripts/start-report-mail-scheduler.sh --confirm-canary-sent-and-reconciled`. Its worker
  must retain the canary's exact read-only private mounts and internal-only database/mail-proxy
  networks; only the credentialless mail proxy may attach to the outbound bridge. Before service
  startup, `mail-preflight` must prove a successful canary for the selected audience and current
  policy version within 24 hours and reject any unresolved `sending` row for that audience.
- Before enabling `compose.reporting-live.yaml`, run the Ozon and WB pilot accounts sequentially
  through `scripts/run-report-canary.sh`. Require the disabled pilot policy, the explicit
  `reporting-canary` profile, the read-only credential-directory mount, an acquired account lease,
  an atomic complete snapshot set and zero credential values in environment, arguments or logs.
  Then start automatic collection only through
  `scripts/start-report-collector-scheduler.sh --confirm-canaries-published-and-reconciled`.
  Its database-backed `collection-preflight` must prove that every enabled-policy target shares
  one successful, fully paginated four-source cutoff from the previous 24 hours; it performs no
  marketplace request.
- Run OAuth provider integration tests only against disposable test identities. Run marketplace canaries
  sequentially, read-only, on isolated configuration, and never as part of routine CI.
