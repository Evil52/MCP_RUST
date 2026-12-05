#!/usr/bin/env python3
"""Package only the public client files and bind an image to a release tag."""

import argparse
import hashlib
import json
from pathlib import Path
import re
from zipfile import ZIP_DEFLATED, ZipFile


ROOT = Path(__file__).resolve().parents[1]
PACKAGE = "ghcr.io/evil52/mcp-rust-runtime"
CLIENT_FILES = (
    "README.md",
    "update.py",
    "compose.yaml",
    "compose.env",
    "access.ozon.example.json",
    "access.wb.example.json",
    "runtime.env.example",
    "mcp-customer-update.service",
    "mcp-customer-update.timer",
)


def package(directory, tag, sha):
    evidence = json.loads((directory / "release.json").read_text(encoding="utf-8"))
    raw_lock = (directory / "release-images.json").read_bytes()
    lock = json.loads(raw_lock)
    if (
        lock["repository"] != "Evil52/MCP_RUST"
        or evidence["repository"] != lock["repository"]
        or lock["git_sha"] != sha
        or evidence["git_sha"] != sha
        or evidence["image_lock_sha256"] != hashlib.sha256(raw_lock).hexdigest()
        or evidence["workflow_path"] != ".github/workflows/release.yml"
        or lock["platforms"] != ["linux/amd64"]
        or not re.fullmatch(r"[0-9a-f]{40}", sha)
        or not re.fullmatch(r"v(?:0|[1-9][0-9]{0,8})(?:\.(?:0|[1-9][0-9]{0,8})){2}", tag)
    ):
        raise ValueError("Invalid release identity for the customer package.")
    image = lock["images"]["server"]["reference"]
    if not re.fullmatch(re.escape(PACKAGE) + r"@sha256:[0-9a-f]{64}", image):
        raise ValueError("Expected the verified server image digest.")
    (directory / "customer-release.json").write_text(json.dumps({
        "schema_version": 1, "tag": tag, "image": image, "git_sha": sha,
    }, indent=2) + "\n", encoding="utf-8")
    with ZipFile(directory / "mcp-customer.zip", "w", ZIP_DEFLATED) as archive:
        for name in CLIENT_FILES:
            archive.write(ROOT / "deploy" / "customer" / name, name)
        archive.write(ROOT / "scripts" / "mcp-session-load-smoke.py", "mcp-session-load-smoke.py")
        archive.write(ROOT / "LICENSE", "LICENSE")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("tag")
    parser.add_argument("sha")
    args = parser.parse_args()
    package(args.directory, args.tag, args.sha)
