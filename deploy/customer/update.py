#!/usr/bin/env python3
"""Install and update a standalone MCP server from verified stable releases."""

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.request import Request, urlopen


REPO = "Evil52/MCP_RUST"
SIGNER = f"{REPO}/.github/workflows/release.yml"
TAG = re.compile(r"v(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})")
IMAGE = re.compile(r"ghcr\.io/evil52/mcp-rust-runtime@sha256:[0-9a-f]{64}")
MANIFEST = "customer-release.json"
BUNDLE = "SHA256SUMS.sigstore.json"


class UpdateError(Exception):
    pass


def version(tag):
    match = TAG.fullmatch(tag) if isinstance(tag, str) else None
    if not match:
        raise UpdateError("Expected a stable tag of the form vMAJOR.MINOR.PATCH.")
    return tuple(map(int, match.groups()))


def validate_release(release):
    if not isinstance(release, dict) or set(release) != {
        "schema_version", "tag", "image", "git_sha"
    } or type(release["schema_version"]) is not int or release["schema_version"] != 1:
        raise UpdateError("Unsupported customer release manifest.")
    version(release["tag"])
    if not isinstance(release["image"], str) or not IMAGE.fullmatch(release["image"]):
        raise UpdateError("Invalid image digest in release manifest.")
    if not isinstance(release["git_sha"], str) or not re.fullmatch(
        r"[0-9a-f]{40}", release["git_sha"]
    ):
        raise UpdateError("Invalid source SHA in release manifest.")
    return release


def download(url):
    request = Request(url, headers={"User-Agent": "MCP-RUST-customer-updater"})
    with urlopen(request, timeout=30) as response:
        data = response.read(2_000_001)
    if len(data) > 2_000_000:
        raise UpdateError("Release metadata is too large.")
    return data


def run(command, description, *, env=None, timeout=120):
    try:
        result = subprocess.run(
            command, env=env, timeout=timeout, capture_output=True, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise UpdateError(f"{description}: {type(error).__name__}.") from error
    if result.returncode:
        raise UpdateError(f"{description}: exit code {result.returncode}.")
    return result.stdout


def get_release(tag=None):
    if tag is not None:
        version(tag)
    endpoint = "latest" if tag is None else f"tags/{tag}"
    metadata = json.loads(download(f"https://api.github.com/repos/{REPO}/releases/{endpoint}"))
    if metadata.get("draft") is not False or metadata.get("prerelease") is not False:
        raise UpdateError("Only published stable releases can be installed.")
    if tag is not None and tag != metadata.get("tag_name"):
        raise UpdateError("GitHub returned an unexpected release tag.")
    tag = metadata["tag_name"]
    version(tag)
    return tag


def verify_assets(checksums, raw, bundle, tag=None):
    release = validate_release(json.loads(raw))
    if tag is not None and release["tag"] != tag:
        raise UpdateError("Release tag differs from the signed manifest.")
    expected = hashlib.sha256(raw).hexdigest()
    entries = [
        line for line in checksums.decode("ascii").splitlines()
        if line.endswith(f"  {MANIFEST}")
    ]
    if entries != [f"{expected}  {MANIFEST}"]:
        raise UpdateError("Release manifest hash differs from SHA256SUMS.")
    with tempfile.TemporaryDirectory(prefix="mcp-release-") as temp:
        folder = Path(temp)
        (folder / "SHA256SUMS").write_bytes(checksums)
        (folder / BUNDLE).write_bytes(bundle)
        run(
            [
                "gh", "attestation", "verify", str(folder / "SHA256SUMS"),
                "--bundle", str(folder / BUNDLE), "--repo", REPO,
                "--signer-workflow", SIGNER, "--source-ref", "refs/heads/master",
                "--source-digest", release["git_sha"], "--deny-self-hosted-runners",
            ],
            "Release signature verification failed",
            env={**os.environ, "GH_PROMPT_DISABLED": "1"},
        )
    return release


def verify_release(tag):
    base = f"https://github.com/{REPO}/releases/download/{tag}"
    return verify_assets(
        download(f"{base}/SHA256SUMS"), download(f"{base}/{MANIFEST}"),
        download(f"{base}/{BUNDLE}"), tag,
    )


def verify_files(folder):
    return verify_assets(
        (folder / "SHA256SUMS").read_bytes(), (folder / MANIFEST).read_bytes(),
        (folder / BUNDLE).read_bytes(),
    )


@contextmanager
def locked(path):
    with path.open("a+b") as lock:
        try:
            if os.name == "nt":
                import msvcrt

                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise UpdateError("Another update is already running.") from error
        yield


def read_state(path):
    state = {"active": None, "previous": None, "pending": None, "watermark": None}
    if not path.exists():
        return state
    saved = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(saved, dict) or saved.keys() != state.keys():
        raise UpdateError("Invalid local update state.")
    for key in ("active", "previous", "pending"):
        if saved[key] is not None:
            validate_release(saved[key])
    if saved["watermark"] is not None:
        version(saved["watermark"])
    return saved


def save_state(path, state):
    out = tempfile.NamedTemporaryFile(dir=path.parent, delete=False)
    tmp = Path(out.name)
    try:
        with out:
            out.write((json.dumps(state, indent=2) + "\n").encode())
            out.flush()
            os.fsync(out.fileno())
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def prepare_image(release, *, pull):
    reference = release["image"]
    if pull:
        run(["docker", "pull", "--platform", "linux/amd64", reference],
            "Image pull failed", timeout=300)
    raw = run(["docker", "image", "inspect", reference], "Image is unavailable")
    image, = json.loads(raw)
    revision = image["Config"]["Labels"]["org.opencontainers.image.revision"]
    if (image["Os"], image["Architecture"], revision) != (
        "linux", "amd64", release["git_sha"]
    ):
        raise UpdateError("Image platform or source revision does not match the release.")


def require_local_engine():
    endpoint = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    if not endpoint:
        raw = run(
            ["docker", "context", "inspect", "--format", "{{json .Endpoints.docker.Host}}"],
            "Could not read the Docker context",
        )
        endpoint = json.loads(raw)
    if not endpoint.startswith(("unix:///", "npipe:////./pipe/")):
        raise UpdateError("Use a local Docker socket or Docker Desktop context.")
    raw = run(["docker", "version", "--format", "{{json .Server}}"], "Docker is unavailable")
    engine = json.loads(raw)
    major = int(engine["Version"].split(".", 1)[0])
    if (engine["Os"], engine["Arch"]) != ("linux", "amd64") or major < 28:
        raise UpdateError("Use Docker Engine 28 or newer with Linux amd64 containers.")


def compose(root, release, arguments, description):
    suffix = hashlib.sha256(os.fsencode(str(root))).hexdigest()[:10]
    command = [
        "docker", "compose", "--project-name", f"mcp-customer-{suffix}",
        "--project-directory", str(root), "--file", str(root / "compose.yaml"),
        "--env-file", str(root / "compose.env"),
    ]
    run(
        command + arguments, description,
        env={**os.environ, "MCP_CUSTOMER_IMAGE": release["image"]},
        timeout=210,
    )


def start(root, release, *, recreate=False):
    options = ["up", "--detach", "--no-build", "--pull", "never",
               "--wait", "--wait-timeout", "90"]
    if recreate:
        options.append("--force-recreate")
    compose(root, release, options + ["server"], "MCP failed the Docker readiness check")
    run(
        [
            sys.executable, "-B", str(root / "mcp-session-load-smoke.py"),
            "--url", "http://127.0.0.1:8787/mcp", "--mode", "schema",
            "--clients", "1", "--calls", "1", "--timeout-seconds", "5",
        ],
        "MCP protocol check failed", timeout=30,
    )


def recover(root, path, state):
    candidate = state["pending"]
    if state["active"] is None:
        compose(root, candidate, ["rm", "--stop", "--force", "server"],
                "Could not remove the failed first installation")
    else:
        start(root, state["active"])
    save_state(path, {**state, "pending": None})


def activate(root, path, state, candidate):
    watermark = state["watermark"]
    if watermark is None or version(candidate["tag"]) > version(watermark):
        watermark = candidate["tag"]
    transaction = {**state, "pending": candidate, "watermark": watermark}
    save_state(path, transaction)
    try:
        start(root, candidate)
        save_state(path, {
            "active": candidate, "previous": state["active"],
            "pending": None, "watermark": watermark,
        })
    except (OSError, UpdateError) as error:
        try:
            recover(root, path, transaction)
        except (OSError, UpdateError) as recovery_error:
            raise UpdateError(
                f"Activation failed. Recovery is pending: {recovery_error}"
            ) from error
        raise UpdateError(f"Activation failed. Previous state restored: {error}") from error
    print(f"Active release: {candidate['tag']}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["update", "install", "rollback", "restart", "status"])
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--tag", help="explicit published stable release for install")
    source.add_argument("--release-dir", type=Path, help="directory with signed pilot release files")
    args = parser.parse_args()
    if (args.tag or args.release_dir) and args.command != "install":
        parser.error("--tag and --release-dir require install")
    root = Path(__file__).resolve().parent
    path = root / ".update-state.json"
    with locked(root / ".update.lock"):
        state = read_state(path)
        if args.command == "status":
            print(json.dumps(state, indent=2))
            return
        for name in ("runtime.env", "access.json"):
            if not (root / "private" / name).is_file():
                raise UpdateError(f"Create private/{name} before using the updater.")
        require_local_engine()
        if state["pending"]:
            recover(root, path, state)
            raise UpdateError("Recovered an interrupted update. Run status to see active version.")
        active = state["active"]
        if args.command == "restart":
            if active is None:
                raise UpdateError("There is no installed version to restart.")
            start(root, active, recreate=True)
            return
        if args.command == "rollback":
            candidate = state["previous"]
            if candidate is None:
                raise UpdateError("There is no previous version to restore.")
            prepare_image(candidate, pull=False)
        else:
            if args.command == "update" and active is None:
                raise UpdateError("Run install before enabling scheduled updates.")
            candidate = verify_files(args.release_dir.resolve()) if args.release_dir else None
            tag = candidate["tag"] if candidate else get_release(args.tag)
            if active and tag == active["tag"]:
                print(f"Already running {tag}.")
                return
            if args.command == "update":
                if version(tag) <= version(state["watermark"]):
                    print(f"Release {tag} is at or below the update watermark.")
                    return
                if version(tag)[0] != version(active["tag"])[0]:
                    print(f"Major update {tag} requires an explicit install.")
                    return
            if candidate is None:
                candidate = verify_release(tag)
            prepare_image(candidate, pull=True)
        if active:
            prepare_image(active, pull=False)
        activate(root, path, state, candidate)


if __name__ == "__main__":
    try:
        main()
    except (KeyError, OSError, UnicodeError, ValueError, UpdateError) as error:
        print(f"Update stopped: {error}", file=sys.stderr)
        sys.exit(1)
