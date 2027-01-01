# Shared marketplace quotas

The read MCP, reporting collector, WB automation and Ozon/WB write clients
coordinate departures through PostgreSQL. This bounds the combined traffic of
participating processes. It does not increase vendor quotas, change collection
frequency, or control another integration that uses the same seller account.

## Contract

- Apply the full migration sequence through the existing runner, including
  `032_marketplace_shared_quotas.sql`, `060_marketplace_quota_holds.sql` and
  `061_marketplace_quota_probes.sql`.
- `MCP_MARKETPLACE_QUOTA_DATABASE_URL` selects a restricted application identity
  on the shared position database. Never use an admin URL. The seven allowed
  roles have schema usage and execute access to `try_hold`, `release_hold`,
  `try_acquire` and `extend_cooldown`. Only `report_collector` and
  `position_collector` also execute `try_probe` and `confirm_probe`.
  Application roles cannot read or modify quota rows
  or columns directly. The functions run with definer rights and a fixed
  `pg_catalog` search path. The migration adds no business-data permissions.
- `MCP_MARKETPLACE_QUOTA_REQUIRED=true` makes a missing URL fail closed. A present
  malformed URL or an unavailable database never falls back to a local limiter.
  Both variables absent retain the legacy offline/development mode.
- The database-backed deployment Compose files require coordination. Custom
  launchers must pass the same settings. Partial deployment cannot guarantee
  coordination with an old binary or a process using legacy mode.
- Environment configuration is frozen on first use. One supervised quota
  connection is shared by all clients within each process. Credential/config
  rotation requires a process restart.

Keys are SHA-256 digests of vendor, stable account identity and method group.
Ozon Seller and Performance use their respective Client-Ids. WB uses the
canonical seller `sid` from the configured JWT, so reader/writer tokens and
rotated tokens share an allowance. A missing or malformed SID is rejected in
shared mode. Decoding this claim only groups traffic; it does not authenticate
the token or replace existing registry, scope, lease or approval validation.
Tokens, passwords and vendor payloads are never stored in the quota table.

The database checks its clock after acquiring the row lock. A vendor cooldown
extends the shared deadline monotonically and survives restarts.

### Metered departures

1. The client waits for the tenant's single ledger writer. A short transaction
   calls `try_hold` for each required key. Each free key gets a random ticket
   valid for six seconds. A conflict rolls back the entire set before billing.
2. The worker releases the connection and all row locks before writing the
   encrypted ledger. Readiness probes and vendor cooldown updates can use the
   connection during this write. A cancelled caller cannot stop an ongoing
   filesystem sync. The writer stays occupied until the blocking work ends.
3. A second short transaction calls `release_hold` for each ticket. An expired
   or replaced ticket prevents dispatch. A budget denial releases the holds
   without consuming a departure. On approval, `try_acquire` checks the current
   deadlines again. A conflict rolls back all tentative departures to a
   savepoint while keeping the releases. Only a successful commit allows
   dispatch, subject to the final local cooldown check.

Holds coordinate metered callers. An unmetered client uses `try_acquire`
directly and may depart during a hold. Its deadline or a late vendor cooldown
can block the metered caller at the second check. An abandoned hold expires
without moving the departure deadline. A confirmed conflict or an explicit
failure before the outer settlement commit reverses the persisted charge once.
This includes an error in the acquisition savepoint. Losing the commit
acknowledgement, a timeout, cancellation or a failed marketplace request
retains any persisted charge for reconciliation. See the
[billing rules](api-billing.md).

The ordinary shared gate caps stored provider cooldowns at 24 hours.
The [WB Finance collector](#wb-finance-probes) has a separate long-pause
policy. Larger delays in the ordinary gate are logged and counted by `mcp_marketplace_quota_capped_cooldowns_total`.
Later shorter cooldowns never reduce an existing deadline. Original vendor delays remain available to
callers; the source scheduler refuses automatic retries with delays exceeding
one day instead of silently shortening those retry instructions.

Existing endpoint-specific local guards still apply. The shared profiles add
conservative intervals: Seller general requests 100 ms plus Analytics 65 s;
Performance business requests 1 s and token requests 30 s; WB uses the existing
method-group policy and separate write-method groups. These are application
settings, not claims about current vendor allowances. A complete snapshot may
require many pages/requests. Measure full-account throughput and competing
traffic before increasing collection frequency.

The gate covers each explicit HTTP attempt, including read retries and OAuth.
Automatic protocol retries are disabled where they could bypass the gate.
Quota errors and vendor retry delays remain distinct from marketplace success.
Managers reading published PostgreSQL snapshots do not consume vendor quotas.

Writes run the existing final authorization before the departure reservation.
A quota refusal sends no marketplace bytes and never creates an automatic write
retry. Existing durable workflows may conservatively require reconciliation
after recording dispatch intent. Once a write has departed, failure to persist
a cooldown does not replace its actual vendor/ambiguous outcome.

### WB Finance probes

For a current Personal, read-only Finance credential the collector starts
with a 12-hour reservation. PostgreSQL issues a random ticket and stores
the credential's SHA-256 digest alongside the shared seller bucket. The
digest is sensitive correlation data. Only the matching ticket can confirm
this reservation, once, before it expires. A successfully decoded HTTP 200
or terminal 204 and a fresh local permission check are required. The
database then schedules the next departure at least 60 seconds after
confirmation. A provider deadline, even one hidden by the provisional
reservation, always takes precedence if later. A failed or interrupted probe
keeps the conservative reservation.

Only WB Finance uses `defer_probe` for supplier deadlines. It preserves
delays through 366 days, including explicit `Retry-After` on HTTP 200 or
204. A longer delay places the shared bucket at PostgreSQL `infinity` and
blocks this local client. A 24-hour recheck during quarantine does not grant
a departure. Investigate the warning `collector probe received an extended
vendor cooldown` and reconcile the bucket with the provider before resuming.
This can block collection on a malformed upstream response. The separate
file journal preserves a conservative reservation and recorded throttles.
The exact shared provider deadline remains in PostgreSQL, including when a
successful response returned no throttle error to the journal.

A fresh process using the same credential and seller bucket can continue
after that deadline. Rotation requires a new successful probe. Neither
a different key nor a different method in the same bucket can bypass the
current wait. The proof only selects an interval. It does not grant access
to a seller, waive per-attempt authorization or skip the billing check.
Other database roles retain the conservative interval. For the independent
on-disk gate see the [collector procedure](financial-ledger-operations.md).

## Local request reliability

The Performance reader also keeps per-account cooldowns in memory, including
when shared coordination is disabled. HTTP 429 uses `Retry-After`, or 30 seconds
when it is absent/unusable. HTTP 503 installs a cooldown when `Retry-After` is
present. API and OAuth cooldowns are separate, shared across client clones,
monotonic, and capped at 24 hours. A new call during a cooldown returns the
remaining delay immediately without sending a request. The reporting source
passes the original delay from both 429 and 503 to durable retry scheduling.
Local state does not survive restarts or coordinate separately built clients;
deployment-wide protection still requires the shared quota.

The reader allows eight concurrent business requests overall, two per account,
and one statistics request per account. OAuth has a separate limit of two
concurrent exchanges across accounts and single-flight refresh per account.
Waiters for an existing refresh do not occupy network capacity. Failed,
timed-out or cancelled refreshes suppress another attempt for 30 seconds;
a longer vendor cooldown takes precedence. Local OAuth overload returns
immediately without installing an account failure cooldown.

The configured logical timeout includes pacing, token acquisition, a single
401 refresh/replay, response headers and body decoding. Transient Performance
collection failures are retried by the durable source scheduler. Successfully
validated pages are checkpointed; an unsuccessful page is fetched again on
resume. Campaign totals, duplicate IDs, date scope and batch provenance must
all pass before a complete result can be returned. Intermediate pages cannot
be published as a successful snapshot.

WB preserves fractional seconds when a `Retry-After` HTTP date is converted to
a delay, so it cannot round down and retry before that date. See
[RFC 9110, Retry-After](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3).

## Verification and activation

Use `scripts/with-position-test-db.sh` for disposable PostgreSQL verification;
run the library and integration tests with `--include-ignored --test-threads=1`.
The tests exercise independent sessions/clients, same-seller token rotation,
cooldown persistence, invalid coordinator no-send behavior, lock-time clocks,
restricted ACLs and post-permit contention without real marketplace calls.
`scripts/test-position-schema.sh` checks new and existing database migrations.

### Upgrade and rollback

The `scripts/test-position-schema.sh` CI fixture exercises the transition on
disposable PostgreSQL. It runs the WB Control query as `control_writer`,
verifies that a pre-060 schema fails both that check and the baseline, and
that 060 alone still permits Control but fails the new image's baseline.
The runner applies the missing migrations and preserves existing deadlines.
A simulated image missing either 060 or 061 must refuse rollback.

For an existing database with a migration ledger, use this order during a
reviewed maintenance window. For a database without a ledger, first follow
the [one-time baseline procedure](../position-monitor/README.md#existing-volume-daily-reporting-migration).

1. Pause scheduling, drain requests and stop all quota clients, including
   readers, collectors, WB automation and Control. Verify the backup and
   the matching application recovery point. Keep live writes disabled.
2. From the release checkout, set `MCP_RELEASE_EVIDENCE` and
   `MCP_RELEASE_IMAGE_LOCK` to the verified release files. In Bash, verify
   the paired images and start only PostgreSQL. Wait for PostgreSQL to
   accept connections. Container health remains pending until migration.

   ```bash
   set -euo pipefail
   release_record="$(./scripts/verify-release-images.sh position-db control)"
   MCP_RELEASE_GIT_SHA="$(jq -er '.git_sha' <<<"$release_record")"
   MCP_POSITION_DB_IMAGE="$(jq -er '.images["position-db"]' <<<"$release_record")"
   MCP_CONTROL_IMAGE="$(jq -er '.images.control' <<<"$release_record")"
   export MCP_RELEASE_GIT_SHA MCP_POSITION_DB_IMAGE MCP_CONTROL_IMAGE
   db=(docker compose --env-file .position.env -f compose.position.yaml)
   "${db[@]}" up -d --no-build --no-deps position-db
   ```

3. In the same shell apply the outstanding migrations, verify the ledger
   and run the compiled-in WB Control contract query under its restricted
   database login. Verify that migration 061 is recorded. Stop on any
   error or a result other than `t` from the contract check.

   ```bash
   "${db[@]}" exec -T position-db migrate-position-db
   "${db[@]}" exec -T position-db position-db-healthcheck
   contract="$("${db[@]}" exec -T position-db sh -ec '
     PGPASSWORD="$CONTROL_WRITER_DB_PASSWORD" exec psql -XAtq -v ON_ERROR_STOP=1 \
       -h 127.0.0.1 -U control_writer -d "$POSTGRES_DB"
   ' < src/control/plan/verify_runtime_contract.sql)"
   test "$contract" = t
   ```

4. Validate the first WB Finance page on an authorized test profile with the
   collector role before resuming the schedule. On a 200 or 204 verify that a
   fresh collector observes the new wait and that longer provider cooldowns
   survive. If a prior 12-hour reservation exists, let it expire naturally.
5. Start matching clients from the same release, beginning with
   [planning-only Control](ads-control-mcp.md#postgresql-activation).
   Confirm quota preflight, WB Control startup and runtime readiness before
   resuming traffic. Keep write activation a separate operator decision.

- Migration 032 raises the `wb_automation_writer` connection limit from 2 to 4
  so overlapping runtimes can each hold a state session and a quota session.
  Earlier WB automation binaries require exactly 2.
- Migration 060 preserves existing deadlines and adds two functions. The old
  WB control contract rejects the expanded function list. The new contract
  requires all four signatures, and quota preflight checks execute access to
  all four. An older image also lacks the new migration in its manifest.
- Migration 061 keeps the four signatures available to existing clients and
  adds two functions only for the collectors. Control still requires exactly
  four. The database health check and isolated restore verifier validate both
  sets of privileges. Neither can infer whether a pre-061 deadline was a
  provider cooldown. No migration shortens existing reservations.

Keep scheduling paused if a check fails. Prefer a compatible forward fix.
An image from 060 refuses a migration ledger containing 061. Do not remove
ledger rows, functions or columns to force a downgrade. Verify a pre-061
archive on an isolated host with the restore scripts and schema checks from
the release that produced it. The 061 verifier requires the new columns and
permissions and rejects an older archive. Preserve each version's scripts
alongside its verified image manifest and recovery instructions.
For a full rollback, use a verified matching database and runtime recovery
point and reconcile any later dispatches, deadlines and ledger changes
before re-enabling traffic. Never clear quota rows to recover readiness.

Before activation, verify the immutable release and migration, every runtime's
required coordinator setting, common database identity, WB token SIDs and
database connection headroom. Run the existing canary and verify real per-source
publication, shared throttles and queue age. Keep API-frequency changes separate
from enabling coordination. Repository tests are not proof of live activation
or of sustainable freshness across fourteen accounts.
