# Immutable container delivery

## Status and fixed decisions

Release images use the public GitHub Container Registry package
`ghcr.io/evil52/mcp-rust-runtime`. The `Rust CI` workflow includes CodeQL
and the Production Readiness Gate on the pull request. After the protected
branch advances, `Release CD` verifies that the release tree matches the merged
pull request tree and that every required PR check succeeded. Production
never builds release images locally.

- The package visibility must match the repository visibility (`public` for a
  public repository, `private` for a private repository). Both the PR readiness
  gate and Release CD pass `--visibility` derived from
  `github.event.repository.private` to `scripts/check-release-package.sh` with
  `packages: read`, and Release CD re-checks visibility before and after each
  image push so a private repository can never accidentally publish to a public
  package (or vice versa).
- Release CD uses the automatic [`GITHUB_TOKEN`](https://docs.github.com/en/actions/tutorials/authenticate-with-github_token)
  through `github.token`. The `verify-tested-tree` job requests `packages: read`
  for package metadata. Only `publish-platform-images` and `verify-images`
  request `packages: write` to publish images and signatures. Both log in to
  GHCR with `github.actor` and the job token.
- For a **public** repository, production pulls immutable image digests
  anonymously and stores no GHCR credential (anyone can read public image
  layers and metadata). For a **private** repository and private GHCR package,
  deploy hosts authenticate with `gh auth setup-git` and `docker login ghcr.io`
  using a dedicated read-only token (`contents:read`, `actions:read`,
  `attestations:read`, `packages:read`). Supply runtime secrets only through
  protected environment files or bind mounts.
- GitHub-hosted AMD64 runners build and scan every image for `linux/amd64`.
  Trivy must pass for each digest. The server digest must also pass the
  two-tenant SaaS startup check. Only then does Release CD issue GitHub build
  provenance and sign that digest with keyless Cosign.
- Release evidence records the verified image digests for `linux/amd64`.
  The installer also accepts historical AMD64 and ARM64 locks for rollback.
- Discovery tags are mutable. Installers accept only references of the form
  `ghcr.io/evil52/mcp-rust-runtime@sha256:...`.
- GitHub Actions retains release evidence and image locks as artifacts for
  90 days. Rollback inputs that must outlive that window must be copied to the
  protected operator archive before expiry.

## Required release contract

1. PR CI runs once and tests the source tree that is allowed to enter the
   protected branch. Release CD rejects a direct or mismatched branch update.
2. Release CD checks public GHCR package visibility before compiling. It builds every
   shipped image for `linux/amd64` from the tested Git SHA and scans that digest.
3. Publication produces `release-images.json`, mapping every logical image to a
   pullable immutable digest. The schema rejects missing, extra or mutable image
   references.
4. `release.json` binds the Git SHA, source tree, successful `Release CD`
   workflow run and SHA-256 of `release-images.json`. Historical artifacts
   created by the former combined `Rust CI` workflow retain their evidence
   format. Both checks below also apply to historical images.
5. `scripts/verify-release-images.sh` revalidates both files and queries GitHub
   for the successful workflow. For every selected digest it requires
   [GitHub provenance](https://cli.github.com/manual/gh_attestation_verify)
   from a hosted runner and an independent
   [Cosign signature](https://github.com/sigstore/cosign/blob/v3.1.6/doc/cosign_verify.md)
   issued through GitHub Actions OIDC. The expected identity is the repository's
   recorded workflow on `refs/heads/master` at the release SHA. Only then does
   the verifier pull the digest and check `org.opencontainers.image.revision`.
   Installers invoke Compose with `--no-build`.
6. Canary and production consume the same digest lock. Rollback selects a
   previously retained lock without rebuilding an old checkout.
7. Production has anonymous, read-only registry access. CI's publish identity
   is separate and unavailable to the runtime.

The lock must contain exactly thirteen deployable image identities, including `server`,
`control`, `control-ingress`, `control-auth-egress`,
`control-ozon-write-egress`, `control-write-egress`, `mail-egress`,
`ozon-egress`, `position-db`, `position-collector`,
`report-collector`, `report-worker`, and `wb-automation`.

## Rust build cache topology

The six Rust runtime Dockerfiles have an identical `builder` stage. After the
required gates pass, `prime-rust-release-cache` compiles every Rust binary once
and exports the completed AMD64 layer to the shared GitHub Actions cache. The
image jobs import the layer and push immutable candidate digests. The verification
jobs check the manifest and image architecture, scan each digest, and record its
attestation and verified fragment.

Only the prime job writes the shared Rust scope. Every publisher writes its own
image-specific cache scope. The builder receives no credentials or runtime
configuration. Its inputs are the tested `Cargo.toml`, `Cargo.lock`, `vendor/`,
`crates/` and `src/`. `scripts/test-shared-rust-image-builder.sh` fails CI if a Dockerfile's
builder stage or expected runtime artifact drifts from this contract.

## One-time GitHub setup

1. Open **Package settings** for the existing `mcp-rust-runtime` container
   package owned by `Evil52`. Confirm that its visibility is **Public**.
   Release CD requires the package to exist before the first build.
2. Under **Manage Actions access**, check that `Evil52/MCP_RUST` has the
   **Write** role. If missing, use **Add repository** and select that role.
   [GitHub manages workflow access](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility#ensuring-workflow-access-to-your-package)
   separately from package visibility and the source repository link.
3. Keep the repository's default workflow permissions read-only. GitHub
   supplies the token for each job. No personal access token or publisher
   secret is required.

The metadata check confirms public visibility only. A successful read does
not prove write access. If GHCR denies an image or signature push, check both
the repository's **Write** role on the package and the publishing job's
`packages: write` permission.

GitHub CLI still needs an authenticated user able to read this repository
because installers execute `gh attestation verify`. That identity does not need
package read permission for the public registry object. Install Cosign 3.1.6
on each verifier host. Validate both candidate and fallback digests before
a deployment window. An archive of the evidence files alone cannot replace
access to GitHub, GHCR and Sigstore during preparation.

The Cosign certificate must identify the exact GitHub workflow on
`refs/heads/master`, the GitHub Actions OIDC issuer and the release commit.
The host-installed verifier applies these checks to the
candidate and rollback images before either is started. An unsigned historical
digest cannot be used for rollback.

## Deployment and rollback

The standalone JWT server can use the HTTPS Compose edge and the manual
staging and production environments described in the [deployment guide](deployment.md).
Those jobs promote the server digest from a completed Release CD run. The same
guide describes version tags, signed checksum attestations, and rollback from
the host's retained evidence. The existing installers cover the wider runtime
and data-plane profiles.

Download both files from the single release artifact and keep them together:

```bash
sha="$(git rev-parse HEAD)"
release_dir="$(mktemp -d /private/tmp/mcp-ozon-release.XXXXXX)"
gh run download --name "mcp-ozon-release-$sha" --dir "$release_dir"
export MCP_RELEASE_EVIDENCE="$release_dir/release.json"
export MCP_RELEASE_IMAGE_LOCK="$release_dir/release-images.json"
```

Run `scripts/canary-up.sh`, validate `/livez`, `/readyz`, `/health` and
`/metrics`, then run the relevant production installer. The installer rejects a
dirty checkout, a workflow run that is not successful, a mismatched lock hash,
an invalid attestation or signature, an unavailable platform digest, or a
revision-label mismatch.

For rollback, check out the exact historical Git SHA and supply its matching
retained `release.json` plus `release-images.json`. Repeat canary before the
production installer. Never edit a lock or replace its digest with a tag.
