# Immutable container delivery

## Status and fixed decisions

The repository implements the complete source-to-runtime identity chain. The
selected registry is the public GitHub Container Registry package
`ghcr.io/evil52/mcp-rust-runtime`. The `Rust CI` workflow includes CodeQL and the Production Readiness Gate on the pull
request, while `Release CD` runs after the protected branch advances. Release
CD first proves that the release tree is identical to the merged pull request
tree and that every required PR check succeeded. Production never builds
release images locally.

The fixed policy is:

- the package must remain `public`; CI checks visibility before and after every
  publish and fails closed if it cannot prove that state;
- CI uses a dedicated classic PAT scoped only to `write:packages`. It reads the
  repository Actions secret `GHCR_PUBLISH_TOKEN` and falls back to `NEW` while
  the rotated credential is stored under that name;
- production pulls immutable image digests anonymously and stores no GHCR
  credential;
- public visibility is irreversible in GitHub Packages: image layers,
  configuration and metadata are visible to anyone. Secrets must only enter at
  runtime through protected environment files or bind mounts and must never be
  baked into an image;
- every release image is built and scanned for `linux/amd64` on native AMD64
  GitHub-hosted runners and receives both a GitHub build-provenance attestation
  and a keyless Cosign signature.
- release evidence records the original verified image digests for `linux/amd64`;
  the installer also accepts historical AMD64 and ARM64 locks for rollback;
- discovery tags are mutable and cannot be deployment input; installers accept
  only references of the form `ghcr.io/evil52/mcp-rust-runtime@sha256:...`;
- release evidence and image locks are retained as GitHub Actions artifacts for
  90 days. Rollback inputs that must outlive that window must be copied to the
  protected operator archive before expiry.

The package is deliberately not associated with the source repository by an
OCI source label. Its public visibility is an explicit delivery decision rather
than an inherited repository permission.

## Required release contract

The implementation preserves these invariants:

1. PR CI runs once and tests the source tree that is allowed to enter the
   protected branch. Release CD rejects a direct or mismatched branch update.
2. Release CD checks GHCR publisher access before compiling. It builds every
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
   previously retained lock; it never rebuilds an old checkout.
7. Production has anonymous, read-only registry access. CI's publish identity
   is separate and unavailable to the runtime.

The lock contains the exact thirteen deployable image identities: `server`,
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
image-specific cache scope. The builder receives no credentials or runtime configuration;
its inputs are the tested `Cargo.toml`, `Cargo.lock`, `vendor/`, and `src/`
tree. `scripts/test-shared-rust-image-builder.sh` fails CI if a Dockerfile's
builder stage or expected runtime artifact drifts from this contract.

## One-time GitHub setup

1. Create a classic personal access token for the CI publisher with only
   `write:packages`. Do not grant repository scopes.
2. Store it as the repository Actions secret `GHCR_PUBLISH_TOKEN`.
3. After the first publish, open the package page, choose **Package settings**,
   then under **Danger Zone** choose **Change visibility** and `Public`. GitHub
   requires the package name as confirmation and does not allow a public package
   to be made private again.
4. Re-run `Release CD`. It checks `public` visibility before and after
   every publish, so a missing transition or later policy drift blocks releases.
5. Do not configure a production GHCR token. Public container packages support
   anonymous pulls.

GitHub CLI still needs an authenticated user able to read this repository
because installers execute `gh attestation verify`. That identity does not need
package read permission for the public registry object. Install Cosign 3.1.6
on each verifier host. Validate both candidate and fallback digests before
a deployment window. An archive of the evidence files alone cannot replace
access to GitHub, GHCR and Sigstore during preparation.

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
