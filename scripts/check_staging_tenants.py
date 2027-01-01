#!/usr/bin/env python3
"""Verify two independent staging MCP endpoints. Only read OAuth metadata and tools/list."""

from __future__ import annotations

import argparse
from contextlib import ExitStack, closing
from dataclasses import dataclass, field
import http.client
import json
import os
from pathlib import Path
import re
import stat
import sys
from urllib.parse import urlsplit

PROTOCOL = "2025-06-18"
MAX_RESPONSE = 2 * 1024 * 1024


class CheckFailed(Exception):
    """Diagnostics must be static. Do not include tokens, response data or issuer URLs."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


@dataclass(frozen=True)
class Tenant:
    name: str
    audience: str
    issuer: str
    host: str
    port: int | None
    token: str = field(repr=False)


def read_token(path: Path) -> str:
    require(path.is_absolute() and os.name == "posix", "Use an absolute token path on a Unix host")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                and stat.S_IMODE(info.st_mode) in (0o400, 0o600) and info.st_size <= 16384,
                "Expected a private operator-owned token file with mode 0400 or 0600")
        value = stream.read(16385).decode("ascii").rstrip("\r\n")
    require(bool(re.fullmatch(r"[A-Za-z0-9._~-]{1,16384}", value)), "Invalid token file")
    return value


def load_tenant(profile: Path, token_path: Path) -> Tenant:
    config = json.loads(profile.read_bytes())
    name = config["tenant"]
    require(isinstance(name, str) and bool(re.fullmatch("[a-z0-9_-]{1,64}", name)),
            "Invalid tenant name")
    for key in ("issuer", "audience"):
        raw = config[key]
        require(isinstance(raw, str) and raw.isascii() and all(32 < ord(c) < 127 for c in raw),
                "Invalid profile URL")
        url = urlsplit(raw)
        require(url.scheme == "https" and url.hostname and url.username is None
                and url.password is None and "?" not in raw and "#" not in raw
                and "\\" not in raw and url.port != 0, "Invalid profile URL")
    audience = urlsplit(config["audience"])
    require(audience.path == f"/{name}/mcp", "Audience path does not match the tenant")
    # Match load_jwt_config in src/config.rs. The server canonicalizes the resource
    # URL, while the issuer is compared literally after removing trailing slashes.
    host = audience.hostname
    authority = f"[{host}]" if ":" in host else host
    if audience.port not in (443, None):
        authority += f":{audience.port}"
    resource = f"https://{authority}{audience.path}"
    return Tenant(name, resource, config["issuer"].rstrip("/"), host, audience.port,
                  read_token(token_path))


@dataclass(frozen=True, repr=False)
class Response:
    mime: str
    body: bytes
    session: str | None

    def result(self, request_id: int) -> dict:
        if self.mime == "text/event-stream":
            frames = self.body.decode().replace("\r\n", "\n").split("\n\n")
            events = ["\n".join(line[5:].lstrip() for line in frame.splitlines()
                                if line.startswith("data:")) for frame in frames]
            values = [json.loads(data) for data in events if data]
            replies = [v for v in values if isinstance(v, dict) and "id" in v]
            require(len(replies) == 1, "Expected one complete MCP reply")
            message = replies[0]
        else:
            require(self.mime == "application/json", "Unexpected MCP content type")
            message = json.loads(self.body)
        require(isinstance(message, dict) and message.get("jsonrpc") == "2.0"
                and type(message.get("id")) is int and message["id"] == request_id
                and "error" not in message and isinstance(message.get("result"), dict),
                "Invalid MCP reply")
        return message["result"]


def request(tenant: Tenant, method: str, statuses: tuple[int, ...],
            message: dict | None = None, session: str | None = None, *,
            cleanup: ExitStack | None = None) -> Response:
    path = "/.well-known/oauth-protected-resource"
    headers = {"Accept": "application/json"}
    if method != "GET":
        path = f"/{tenant.name}/mcp"
        headers.update({"Authorization": f"Bearer {tenant.token}",
                        "Accept": "application/json, text/event-stream",
                        "MCP-Protocol-Version": PROTOCOL})
    if session:
        headers["Mcp-Session-Id"] = session
    body = None
    if message:
        headers["Content-Type"] = "application/json"
        body = json.dumps({"jsonrpc": "2.0", **message}).encode()
    # HTTPSConnection uses system trust and hostname verification. No redirects.
    with closing(http.client.HTTPSConnection(tenant.host, tenant.port, timeout=10)) as conn:
        conn.request(method, path, body=body, headers=headers)
        reply = conn.getresponse()
        require(reply.status in statuses, "Unexpected HTTP status")
        session_id = reply.getheader("Mcp-Session-Id")
        if cleanup is not None:
            require(bool(re.fullmatch("[a-zA-Z0-9_-]{1,256}", session_id or "")),
                    "Invalid session identifier")
            # The server already allocated a session, even if the body never arrives.
            cleanup.callback(request, tenant, "DELETE", (200, 202, 204), session=session_id)
        mime = reply.getheader("Content-Type", "").partition(";")[0].strip().lower()
        data = reply.read(MAX_RESPONSE + 1)
        require(len(data) <= MAX_RESPONSE, "Response too large")
        return Response(mime, data, session_id)


def check(tenant: Tenant) -> None:
    public = request(tenant, "GET", (200,))
    metadata = json.loads(public.body)
    require(public.mime == "application/json" and isinstance(metadata, dict)
            and metadata.get("resource") == tenant.audience
            and metadata.get("authorization_servers") == [tenant.issuer]
            and metadata.get("bearer_methods_supported") == ["header"]
            and set(metadata.get("scopes_supported", [])) == {"mcp:tools", "mcp:local-model"},
            "OAuth metadata does not match the staging profile")

    with ExitStack() as cleanup:
        first = request(tenant, "POST", (200,), {
            "id": 1, "method": "initialize",
            "params": {"protocolVersion": PROTOCOL, "capabilities": {},
                       "clientInfo": {"name": "mcp-staging-check", "version": "1"}},
        }, cleanup=cleanup)
        session = first.session
        result = first.result(1)
        require(result.get("protocolVersion") == PROTOCOL and isinstance(result.get("serverInfo"), dict),
                "Unexpected MCP protocol")
        request(tenant, "POST", (200, 202, 204),
                {"method": "notifications/initialized", "params": {}}, session)
        listing = request(tenant, "POST", (200,),
                          {"id": 2, "method": "tools/list", "params": {}}, session)
        tools = listing.result(2).get("tools")
        require(isinstance(tools, list) and any(isinstance(t, dict) and t.get("name") == "list_members"
                                                for t in tools), "Unexpected MCP tool catalogue")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenant", action="append", nargs=2, type=Path,
                        metavar=("PROFILE", "TOKEN_FILE"), required=True)
    args = parser.parse_args(argv)
    try:
        require(len(args.tenant) == 2, "Specify two tenants")
        a, b = [load_tenant(*paths) for paths in args.tenant]
        require(a.name != b.name and a.host.rstrip(".") != b.host.rstrip(".") and a.token != b.token,
                "Use distinct staging profiles, hosts and access tokens")
        for tenant in (a, b):
            check(tenant)
    except CheckFailed as failure:
        print(failure, file=sys.stderr)
        return 1
    except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError, RecursionError):
        print("Staging check failed while reading configuration or exchanging HTTPS data", file=sys.stderr)
        return 1
    print("Both staging tenants passed OAuth metadata, authenticated MCP discovery and cleanup.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
