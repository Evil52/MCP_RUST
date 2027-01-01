"""Start two synthetic workers from a preloaded CI image or release digest.

Only the two disposable Docker volumes of each project contain fixture data.
No host credentials, registry service or marketplace network are available.
"""
import base64
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack, contextmanager

ROOT = Path(__file__).resolve().parents[1]
CONFIG = "/run/mcp-tenant"
STATE = "/var/lib/mcp-state"


def fixture(tenant, port):
    profile = json.loads((ROOT / "config/commercial.example.json").read_text())
    access = json.loads((ROOT / "config/access.commercial.example.json").read_text())
    account = access["accounts"].pop()
    account.update(id=f"{tenant}_wb", organization=tenant)
    account["wildberries"]["seller_sid"] = str(uuid.uuid4())
    access["accounts"] = [account]
    profile.update(
        tenant=tenant, bind=f"127.0.0.1:{port}", enabled=True, data_policy="LOCAL_ONLY",
        issuer=f"https://identity.example.org/realms/{tenant}", ozon=None,
        audience=f"https://{tenant}.example.org/{tenant}/mcp",
        state_dir=f"{STATE}/{tenant}", key_file=f"{CONFIG}/keyring", registry=f"{CONFIG}/access.json",
    )
    # Same non-functional local WB fixture as tests/commercial.rs.
    claims = {"acc": 1, "sid": account["wildberries"]["seller_sid"],
              "s": (1 << 30) | 0x3ffe, "t": False, "exp": 4_102_444_800}
    parts = [b'{"alg":"ES256","typ":"JWT"}', json.dumps(claims).encode(), bytes(64)]
    mock = b".".join(base64.urlsafe_b64encode(part).rstrip(b"=") for part in parts)
    return b"\n".join([json.dumps(profile).encode(), json.dumps(access).encode(),
                        base64.b64encode(secrets.token_bytes(32)), mock, b""])


@contextmanager
def worker(image, tenant, port):
    project = f"smoke-{tenant}-{secrets.token_hex(8)}"
    command = ["docker", "compose", "--env-file", "/dev/null", "-p", project,
               "-f", str(ROOT / "compose.saas.yaml"), "-f", str(ROOT / "tests/saas-image.yaml")]
    env = dict(os.environ, MCP_SERVER_IMAGE=image, MCP_TENANT_PORT=str(port),
               MCP_TENANT_CONFIG_HOST="/unused-profile", MCP_TENANT_STATE_HOST="/unused-state")

    def compose(*args, data=b"", expect_denial=None):
        result = subprocess.run(
            [*command, *args], env=env, input=data, timeout=100, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE if expect_denial else None, check=expect_denial is None,
        )
        if expect_denial:
            # BusyBox wget returns 1 for HTTP errors. Reject redirects or transport errors.
            statuses = [line.split()[1] for line in result.stderr.splitlines()
                        if line.strip().startswith(b"HTTP/1.1 ") and len(line.split()) >= 2]
            if result.returncode != 1 or statuses != [expect_denial]:
                raise RuntimeError("unexpected tenant access decision")
        return result.stdout

    try:
        # Docker initialises the volumes from the non-root image directories.
        # The operator's bootstrap job alone receives write access to the profile.
        compose("run", "--rm", "-T", "--no-deps", "bootstrap", "sh", "-ec", """
            umask 077
            mkdir "/var/lib/mcp-state/$1"
            cd /run/mcp-tenant
            for name in profile.json access.json keyring wb; do
                IFS= read -r line
                printf '%s' "$line" > "$name"
            done
            mcp-ozon tenant check
            mcp-ozon tenant init
            mcp-ozon tenant put wb-token "${1}_wb" wb
            rm wb
        """, "prepare", tenant, data=fixture(tenant, port))
        compose("up", "--pull", "never", "--wait", "--wait-timeout", "45", "worker")
        yield compose
    finally:
        compose("down", "--volumes", "--timeout", "10")


def verify(compose, tenant, other, port):
    base = f"http://127.0.0.1:{port}"
    wget = ("exec", "-T", "worker", "wget", "-q", "-T", "3")
    metadata = compose(*wget, "-O", "-", f"{base}/.well-known/oauth-protected-resource")
    if json.loads(metadata)["resource"] != f"https://{tenant}.example.org/{tenant}/mcp":
        raise RuntimeError("incorrect tenant resource")
    for host, expected in ((other, b"403"), (tenant, b"401")):
        compose(*wget, "-S", "-O", "/dev/null", "--header", f"Host: {host}.example.org",
                "--header", "Accept: application/json, text/event-stream",
                "--header", "Content-Type: application/json", "--post-data", "{}",
                f"{base}/mcp", expect_denial=expected)


def verify_standby_stop(compose):
    """Keep the live writer in place while Docker signals a waiting PID 1."""
    name = f"smoke-standby-{secrets.token_hex(8)}"

    def docker(*args):
        return subprocess.check_output(
            ["docker", *args], stderr=subprocess.STDOUT, timeout=15,
        )

    compose("run", "--detach", "--no-deps", "--pull", "never", "--name", name,
            "-T", "worker", "--standby")
    try:
        deadline = time.monotonic() + 10
        while b"waiting for tenant lease" not in docker("logs", name):
            if time.monotonic() >= deadline:
                raise RuntimeError("standby did not wait for the active tenant")
            time.sleep(0.1)
        if docker("exec", name, "cat", "/proc/1/comm").strip() != b"mcp-ozon":
            raise RuntimeError("standby must receive SIGTERM as PID 1")
        docker("stop", "--signal", "SIGTERM", "--timeout", "5", name)
        if docker("inspect", "--format", "{{.State.ExitCode}}", name).strip() != b"0":
            raise RuntimeError("standby failed to exit cleanly on SIGTERM")
    finally:
        docker("rm", "--force", name)


def main(image):
    config = json.loads(subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{json .Config}}", image], timeout=15))
    names = {pair.partition("=")[0] for pair in config["Env"]}
    forbidden = (ROOT / "scripts/saas-forbidden-env.txt").read_text().splitlines()
    if not forbidden:
        raise RuntimeError("empty tenant worker environment contract")
    if names.intersection(forbidden):
        raise RuntimeError("image injects legacy settings into tenant workers")
    if config["User"] != "mcp":
        raise RuntimeError("tenant image must run as mcp")
    with ExitStack() as stack:
        north = stack.enter_context(worker(image, "north", 9881))
        south = stack.enter_context(worker(image, "south", 9882))
        verify_standby_stop(north)
        verify(north, "north", "south", 9881)
        verify(south, "south", "north", 9882)
        north("stop", "worker")
        verify(south, "south", "north", 9882)
        north("up", "--pull", "never", "--wait", "--wait-timeout", "45", "worker")
        verify(north, "north", "south", 9881)
        print("Tenant image passed readiness, host isolation and independent restart checks")


if __name__ == "__main__":
    main(sys.argv[1])
