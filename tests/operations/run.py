"""Disposable Docker drill for MCP. No published ports, Docker socket or production inputs."""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
OUT = ROOT / "target" / "ops-drill"
KEYCLOAK = "quay.io/keycloak/keycloak:26.4.7@sha256:9409c59bdfb65dbffa20b11e6f18b8abb9281d480c7ca402f51ed3d5977e6007"
PROXY = "haproxy:3.2-alpine@sha256:b0277d2d1dd31051fc74fe5f81b3ed1c9df10046b43a5ec3cf7eb3ce1e7a7d62"
CLIENT = "rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d"
DB_ROLES = ("POSITION_COLLECTOR", "POSITION_READER", "REPORT_WORKER", "REPORT_COLLECTOR",
            "REPORT_REFRESH_REQUESTER", "CONTROL_WRITER", "OZON_CONTROL_PLANNER",
            "OZON_CONTROL_EXECUTOR", "WB_AUTOMATION")


def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def docker(*args, data=b"", env=None, check=True, timeout=100):
    proc = subprocess.run(["docker", *args], input=data, capture_output=True,
                          env={**os.environ, **(env or {})}, timeout=timeout)
    if check and proc.returncode:
        # Never echo command arguments, auth data or arbitrary HTTP response bodies.
        raise RuntimeError(f"Docker {args[0]} failed: {proc.stderr.decode(errors='replace')[-700:]}")
    return proc.stdout


def wait(predicate, label, timeout=65):
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if predicate():
            return round(time.monotonic() - start, 2)
        time.sleep(0.7)
    raise RuntimeError("timeout waiting for " + label)


def image_id(image):
    return docker("image", "inspect", "--format", "{{.Id}}", image).decode().strip()


def realm(seeds):
    clients = []
    users = []
    for i, secret in enumerate(seeds):
        name = f"probe-{i}"
        clients.append({
            "clientId": name, "protocol": "openid-connect", "secret": secret,
            "serviceAccountsEnabled": True, "publicClient": False,
            "standardFlowEnabled": False, "directAccessGrantsEnabled": False,
            "defaultClientScopes": ["mcp:tools"],
            "protocolMappers": [{"name": "mcp", "protocol": "openid-connect",
                "protocolMapper": "oidc-audience-mapper",
                "config": {"included.custom.audience": "https://mcp.test/mcp",
                           "access.token.claim": "true", "id.token.claim": "false"}}]})
        users.append({"username": "service-account-" + name, "enabled": True,
                      "serviceAccountClientId": name})
    return {"realm": "drill", "enabled": True, "accessTokenLifespan": 900, "sslRequired": "all",
            "clients": clients, "users": users, "clientScopes": [{
                "name": "mcp:tools", "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"}}]}


def registry(subjects):
    return {"version": 1, "actors": [
        {"id": f"manager{i}", "name": f"Manager {i}", "role": "manager", "oidc": {"subject": sub}}
        for i, sub in enumerate(subjects)], "accounts": [
        {"id": "tenant0", "manager_id": "manager0", "organization": "Test 0",
         "marketplace": "ozon", "seller_client_id": "100001",
         "ozon": {"store_id": "store0", "client_id_env": "DRILL_CLIENT",
                  "api_key_env": "DRILL_API"}},
        {"id": "tenant1", "manager_id": "manager1", "organization": "Test 1",
         "marketplace": "wildberries", "seller_client_id": "test1",
         "wildberries": {"api_token_env": "DRILL_WB_TOKEN",
                         "seller_sid": "123e4567-e89b-42d3-a456-426614174000"}}]}


def fixture_credentials():
    # Match the WB unit-test fixture in src/config.rs. No seller credential is loaded.
    fields = (b'{"alg":"ES256","typ":"JWT"}', b'{"acc":3,"sid":"123e4567-e89b-42d3-a456-426614174000"}', bytes(64))
    dummy = ".".join(base64.urlsafe_b64encode(v).decode().rstrip("=") for v in fields)
    return {"DRILL_CLIENT": "100001", "DRILL_API": secrets.token_hex(16), "DRILL_WB_TOKEN": dummy}


class Lab:
    def __init__(self, base, args):
        self.base = base
        self.args = args
        self.prefix = "mcp-drill-" + uuid.uuid4().hex[:10]
        self.ids = {}
        self.cleanup = []
        self.sellers = fixture_credentials()
        self.findings = {}
        self.artifacts = OUT / self.prefix
        self.artifacts.mkdir(parents=True)
        self.passwords = {role + "_DB_PASSWORD": secrets.token_hex(20) for role in DB_ROLES}
        self.passwords.update(POSTGRES_PASSWORD=secrets.token_hex(20),
                              POSTGRES_DB="ozon_positions", POSTGRES_USER="position_admin",
                              POSTGRES_INITDB_ARGS="--auth-host=scram-sha-256 --auth-local=scram-sha-256")

    def record(self, name, value):
        self.findings[name] = value
        print(name, json.dumps(value, ensure_ascii=True), flush=True)
        (self.artifacts / "report.json").write_text(json.dumps(self.findings, indent=2) + "\n")

    def close(self):
        failed = []
        for cmd in reversed(self.cleanup):
            try:
                docker(*cmd)
            except (RuntimeError, subprocess.TimeoutExpired) as err:
                print("cleanup:", err, flush=True)
                failed.append(cmd[0])
        self.record("cleanup", "ok" if not failed else failed)
        require(not failed, "incomplete cleanup for " + self.prefix)

    def start(self, name, image, *cmd, network="front", env=None, flags=(), mounts=(), aliases=()):
        env = env or {}
        args = ["run", "--pull=never", "--detach", "--name", self.prefix + "-" + name,
                "--network", self.prefix + "-" + network, "--network-alias", name,
                "--label", "mcp.operations.drill=" + self.prefix,
                "--security-opt", "no-new-privileges=true", *flags]
        for alias in aliases:
            args.extend(["--network-alias", alias])
        for path, dest in mounts:
            args.extend(["--volume", f"{path}:{dest}:ro"])
        for key in env:
            args.extend(["--env", key])
        cid = docker(*args, image, *cmd, env=env).decode().strip()
        require(len(cid) == 64, "invalid container id")
        self.ids[name] = cid
        self.cleanup.append(("rm", "--force", "--volumes", cid))

    def cmd(self, name, *args, data=b"", check=True):
        return docker("exec", "-i", self.ids[name], *args, data=data, check=check)

    def probe(self, action, data=b""):
        return json.loads(self.cmd("client", "python3", "-B", "/drill/probe.py", action, data=data))

    def setup(self):
        endpoint = os.environ.get("DOCKER_HOST") or docker(
            "context", "inspect", "--format", "{{.Endpoints.docker.Host}}").decode().strip()
        require(endpoint.startswith(("npipe://", "unix://")), "use the local Docker engine")
        self.record("run", self.prefix)
        self.record("images", {k: image_id(v) for k, v in {
            "server": self.args.server, "db": self.args.database, "keycloak": KEYCLOAK,
            "proxy": PROXY, "client": CLIENT}.items()})
        for label in ("front", "data"):
            name = self.prefix + "-" + label
            docker("network", "create", "--internal", name)
            self.cleanup.append(("network", "rm", name))
        tls = self.prefix + "-tls"
        docker("volume", "create", tls)
        self.cleanup.append(("volume", "rm", tls))
        public = self.base / "public"
        public.mkdir()
        shutil.copyfile(HERE / "probe.py", public / "probe.py")
        for file in ("mcp-session-load-smoke.py", "operations_notify.py"):
            shutil.copyfile(ROOT / "scripts" / file, public / file)
        self.start("client", CLIENT, "sleep", "1800", flags=("--volume", tls + ":/tls", "--memory", "256m"),
                   mounts=[(public, "/drill")])
        self.cmd("client", "sh", "-ec", """
            umask 077
            cd /tmp
            openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=Drill-CA \
                -keyout ca.key -out ca.pem -addext basicConstraints=critical,CA:TRUE 2>/dev/null
            openssl req -new -newkey rsa:2048 -nodes -subj /CN=mcp.test \
                -keyout edge.key -out edge.csr 2>/dev/null
            printf 'subjectAltName=DNS:mcp.test,DNS:issuer.test\\nextendedKeyUsage=serverAuth\\n' >extensions
            openssl x509 -req -in edge.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
                -days 1 -extfile extensions -out edge.crt
            cat edge.crt edge.key > /tls/edge.pem
            printf 'subjectAltName=DNS:api-seller.ozon.ru,DNS:seller-analytics-api.wildberries.ru\\nextendedKeyUsage=serverAuth\\n' >extensions
            openssl x509 -req -in edge.csr -CA ca.pem -CAkey ca.key -days 1 -extfile extensions -out /tmp/fixture.crt
            cat /tmp/fixture.crt edge.key >/tls/fixture.pem
            chmod 0444 /tls/edge.pem
        """)
        (public / "ca.pem").write_bytes(self.cmd("client", "cat", "/tmp/ca.pem"))
        # These DNS aliases exist only in the throwaway internal network.
        api = self.base / "marketplaces.py"
        shutil.copyfile(HERE / "marketplaces.py", api)
        self.start("fixtures", CLIENT, "python3", "-B", "/marketplaces.py", env=self.sellers,
                   flags=("--memory", "128m", "--volume", tls + ":/tls:ro"),
                   mounts=[(api, "/marketplaces.py")],
                   aliases=("api-seller.ozon.ru", "seller-analytics-api.wildberries.ru"))
        seeds = [secrets.token_urlsafe(32) for _ in range(2)]
        source = self.base / "realm"
        source.mkdir()
        (source / "drill-realm.json").write_text(json.dumps(realm(seeds)))
        self.start("keycloak", KEYCLOAK, "start-dev", "--import-realm",
                   "--hostname=https://issuer.test", "--proxy-headers=xforwarded",
                   "--http-enabled=true", "--http-port=8080", flags=("--memory", "1500m", "--cpus", "2"),
                   mounts=[(source, "/opt/keycloak/data/import")])
        self.start("edge", PROXY, flags=("--volume", tls + ":/tls:ro", "--memory", "192m"),
                   mounts=[(HERE / "haproxy.cfg", "/usr/local/etc/haproxy/haproxy.cfg")],
                   aliases=["mcp.test", "issuer.test"])
        self.start_database("db")
        def discover():
            return b"READY" in self.cmd("client", "python3", "-c",
                "import ssl,urllib.request; urllib.request.urlopen("
                "'https://issuer.test/realms/drill/.well-known/openid-configuration', "
                "context=ssl.create_default_context(cafile='/drill/ca.pem'),timeout=3); print('READY')",
                check=False)
        wait(discover, "private Keycloak discovery", 95)
        subjects = self.probe("issue", json.dumps(seeds).encode())
        self.record("keycloak", {"issuer": "https://issuer.test/realms/drill", "subjects": len(subjects)})
        (public / "access.json").write_text(json.dumps(registry(subjects)))
        for name in ("a", "b"):
            self.start_replica(name, "db")
        self.wait_replicas()
        self.record("metrics", self.probe("metrics"))

    def start_database(self, name):
        self.start(name, self.args.database, network="data", env=self.passwords,
                   flags=("--memory", "900m", "--cpus", "2"))
        self.db_ready(name)

    def db_ready(self, name):
        def available():
            state = docker("inspect", "--format", "{{.State.Status}}", self.ids[name]).strip()
            require(state == b"running", "test database exited during startup")
            return self.cmd(name, "sh", "-ec",
                "/usr/local/bin/position-db-healthcheck >/dev/null && echo YES", check=False).strip() == b"YES"
        wait(available, "PostgreSQL " + name)

    def start_replica(self, name, db, catalog="ozon_positions"):
        def uri(role):
            password = self.passwords[role.upper() + "_DB_PASSWORD"]
            return f"postgresql://{role}:{password}@{db}/{catalog}?connect_timeout=2"
        config = {**self.sellers, "MCP_AUTH_MODE": "jwt", "MCP_ACCESS_CONFIG": "/drill/access.json",
                  "MCP_PUBLIC_URL": "https://mcp.test/mcp", "MCP_JWT_AUDIENCE": "https://mcp.test/mcp",
                  "MCP_JWT_ISSUER": "https://issuer.test/realms/drill",
                  "MCP_JWT_REQUIRED_SCOPES": "mcp:tools", "SSL_CERT_FILE": "/drill/ca.pem",
                  "MCP_MARKETPLACE_QUOTA_REQUIRED": "true",
                  "MCP_MARKETPLACE_QUOTA_DATABASE_URL": uri("report_refresh_requester"),
                  "MCP_REPORTING_DATABASE_URL": uri("position_reader"),
                  "MCP_REPORT_REFRESH_DATABASE_URL": uri("report_refresh_requester"),
                  "MCP_MAX_SESSIONS": "16", "MCP_SESSION_IDLE_TIMEOUT_SECONDS": "300"}
        self.start(name, self.args.server, network="data", env=config,
                   flags=("--read-only", "--cap-drop", "ALL", "--memory", "768m", "--cpus", "2",
                          "--tmpfs", "/tmp:size=16m,mode=1777,noexec,nosuid,nodev"),
                   mounts=[(self.base / "public", "/drill")])
        docker("network", "connect", "--alias", name, self.prefix + "-front", self.ids[name])

    def ready(self, name):
        return self.cmd(name, "wget", "-q", "-T", "4", "-O", "-",
                        "http://127.0.0.1:8787/readyz", check=False) == b"ready"

    def wait_replicas(self):
        for name in ("a", "b"):
            wait(lambda: self.ready(name), "replica " + name, 32)
        time.sleep(3)

    def sql(self, text, db="db", catalog="ozon_positions", user="position_admin"):
        key = "POSTGRES_PASSWORD" if user == "position_admin" else user.upper() + "_DB_PASSWORD"
        args = ["exec", "-i", "--env", "PGPASSWORD", self.ids[db],
                "psql", "-qXAt", "-h", "127.0.0.1", "-U", user, "-d", catalog, "-v", "ON_ERROR_STOP=1"]
        return docker(*args, env={"PGPASSWORD": self.passwords[key]}, data=text.encode()).decode().strip()

    def watch(self):
        docker("exec", "--detach", self.ids["client"], "sh", "-ec",
               "exec python3 -B /drill/probe.py watch >/tmp/readiness.jsonl 2>/tmp/watch.err")
        self.wait_alerts("")

    def wait_alerts(self, pattern, timeout=60):
        # Wait for the incident state to hold twice, including a deduplicated poll.
        def matches():
            raw = self.cmd("client", "tail", "-n", "2", "/tmp/readiness.jsonl", check=False)
            lines = [json.loads(v) for v in raw.splitlines()]
            return len(lines) == 2 and all(
                "".join(k for k, code in row["status"].items() if code != 200) == pattern
                for row in lines)
        return wait(matches, f"unavailable replicas '{pattern}'", timeout)

    def incident(self, label, down, up, expected, probe=None):
        started = time.monotonic()
        incident_start = started
        down()
        self.wait_alerts(expected, 48)
        observed = round(time.monotonic() - started, 2)
        time.sleep(2.5)
        evidence = probe() if probe else None
        started = time.monotonic()
        up()
        self.wait_alerts("", 80)
        time.sleep(2.5)
        routes = self.probe("read")
        require(set(routes) == {"a", "b"}, "both replicas must serve again")
        if label == "network_partition":
            require(evidence == ["b", "b"], "partitioned replica received traffic")
        self.record(label, {"detected_s": observed, "recovered_s": round(time.monotonic()-started, 2),
                            "total_s": round(time.monotonic() - incident_start, 2),
                            "while_down": evidence, "resumed": routes})

    def test_outages(self):
        self.watch()
        self.record("routing", self.probe("exercise"))
        self.incident("replica_loss", lambda: docker("kill", self.ids["a"]),
                      lambda: docker("start", self.ids["a"]), "a", lambda: self.probe("failover"))
        net = self.prefix + "-data"
        self.incident("network_partition",
                      lambda: docker("network", "disconnect", net, self.ids["a"]),
                      lambda: docker("network", "connect", net, self.ids["a"]), "a",
                      lambda: self.probe("read"))
        self.incident("postgres_outage", lambda: docker("stop", "--timeout", "15", self.ids["db"]),
                      lambda: docker("start", self.ids["db"]), "ab", lambda: self.probe("all_down"))
        crash_key = "SELECT marketplace_quota.try_acquire(repeat('c',64),86400000)"
        require(self.sql(crash_key, user="position_collector") == "0", "crash marker unavailable")
        self.incident("postgres_crash", lambda: docker("kill", self.ids["db"]),
                      lambda: docker("start", self.ids["db"]), "ab", lambda: self.probe("all_down"))
        require(int(self.sql(crash_key, user="report_refresh_requester")) > 0, "committed quota lost")
        self.record("committed_quota_after_crash", True)

    def test_standby(self):
        # A separate, non-routable link keeps the read-only standby off the
        # application network until the original primary has actually exited.
        link = self.prefix + "-wal"
        docker("network", "create", "--internal", link)
        self.cleanup.insert(0, ("network", "rm", link))
        docker("network", "connect", "--alias", "source", link, self.ids["db"])
        secret = secrets.token_hex(24)
        self.passwords["DRILL_REPL_PASSWORD"] = secret
        self.sql("CREATE ROLE drill_repl LOGIN REPLICATION CONNECTION LIMIT 3 PASSWORD '" + secret + "'")
        self.cmd("db", "sh", "-ec",
                 """printf '\\nhost replication drill_repl samenet scram-sha-256\\n' >> "$PGDATA/pg_hba.conf" """)
        require(self.sql("SELECT pg_reload_conf()") == "t", "test replication rule")
        self.start("standby", self.args.database, "sh", "-ec", """
            chmod 0700 "$PGDATA"
            PGPASSWORD="$DRILL_REPL_PASSWORD" pg_basebackup -w -U drill_repl -h source \
                -D "$PGDATA" -X stream -R -c fast
            exec docker-entrypoint.sh postgres
        """, env=self.passwords, network="wal", flags=("--memory", "900m", "--cpus", "2"))
        # pg_basebackup -X stream opens its own receiver. Only a running
        # database will also report a replay LSN. Do not probe during startup.
        def streaming():
            state = docker("inspect", "--format", "{{.State.Status}}", self.ids["standby"]).strip()
            require(state == b"running", "standby exited before streaming")
            return self.sql("SELECT count(*) FROM pg_stat_replication "
                            "WHERE state='streaming' AND usename='drill_repl' "
                            "AND replay_lsn IS NOT NULL AND application_name <> 'pg_basebackup'") == "1"
        stream_s = wait(streaming, "WAL streaming", 65)
        self.db_ready("standby")
        require(self.sql("SELECT pg_is_in_recovery()", "standby") == "t", "expected standby")
        logs = subprocess.run(["docker", "logs", self.ids["standby"]], capture_output=True,
                              check=True, timeout=10)
        require(b"was terminated by signal" not in logs.stderr + logs.stdout,
                "abnormal process exit before standby was ready")
        self.watch()
        self.record("active_sessions", self.probe("hold"))
        marker = "SELECT marketplace_quota.try_acquire(repeat('d',64),86400000)"
        require(self.sql(marker, user="position_collector") == "0", "standby marker")
        end = self.sql("SELECT pg_current_wal_flush_lsn()")
        wait(lambda: self.sql(f"SELECT pg_last_wal_replay_lsn() >= '{end}'::pg_lsn", "standby") == "t",
             "replication of committed marker", 25)
        self.record("standby", {"streaming": True, "stream_wait_s": stream_s,
                                "replayed_lsn": end, "async": True, "clean_start": True})

        def promote():
            state = docker("inspect", "--format", "{{.State.Status}}", self.ids["db"]).strip()
            require(state == b"exited", "old primary still running")
            require(self.sql("SELECT pg_promote(true, 20)", "standby") == "t", "promotion failed")
            require(self.sql("SELECT pg_is_in_recovery()", "standby") == "f", "still in recovery")
            docker("network", "connect", "--alias", "db", self.prefix + "-data", self.ids["standby"])

        self.incident("promote_standby", lambda: docker("kill", self.ids["db"]),
                      promote, "ab", lambda: self.probe("all_down"))
        require(int(self.sql(marker, "standby", user="report_refresh_requester")) > 0,
                "lost confirmed quota at promotion")
        self.record("surviving_sessions", self.probe("resume"))
        count = self.sql("SELECT count(*), count(distinct actor_id) FROM daily_reporting.mcp_tool_calls "
                         "WHERE outcome='succeeded'", "standby")
        require(count == "8|2", "audit not carried across promotion")
        self.record("promotion_checks", {"quota_survived": True, "audited_calls": 8, "actors": 2,
                                        "routing": "scripted after primary exit and WAL replay"})

    def notifications(self):
        events = self.cmd("client", "cat", "/tmp/events").decode().splitlines()
        timeline = self.cmd("client", "cat", "/tmp/readiness.jsonl")
        (self.artifacts / "availability.jsonl").write_bytes(timeline)
        self.record("notifications", {"events": events, "polls": len(timeline.splitlines())})
        return events

    def restore(self):
        # Fresh committed rows in the real migrated schema. No external data or live secrets.
        acquire = "SELECT marketplace_quota.try_acquire(repeat('e',64),86400000)"
        require(self.sql(acquire, user="position_collector") == "0", "test quota already claimed")
        require(int(self.sql(acquire, user="report_refresh_requester")) > 0, "quota not shared")
        fingerprint = """
        SELECT count(*) FROM mcp_runtime.schema_migrations WHERE state='applied';
        SELECT count(*), count(distinct actor_id) FROM daily_reporting.mcp_tool_calls;
        SELECT count(*),min(next_allowed_at) FROM marketplace_quota.departures;
        SELECT count(*) FROM pg_catalog.pg_class WHERE relkind IN ('r','v','m') AND relnamespace
          IN (SELECT oid FROM pg_namespace WHERE nspname IN ('daily_reporting','search_position','control'));
        SELECT row_to_json(t) FROM daily_reporting.mcp_tool_calls t ORDER BY t.id;
        SELECT row_to_json(t) FROM marketplace_quota.departures t ORDER BY t.key;
        SELECT row_to_json(t) FROM mcp_runtime.schema_migrations t ORDER BY row_to_json(t)::text;
        """
        before = self.sql(fingerprint)
        require(int(before.splitlines()[1].split("|")[1]) == 2, "audit does not contain both actors")
        marker = "SELECT marketplace_quota.try_acquire(repeat('f',64),60000)"
        started = time.monotonic()
        raw = self.cmd("db", "sh", "-ec",
                       'PGPASSWORD="$POSTGRES_PASSWORD" exec pg_dump -Fc -h 127.0.0.1 -U "$POSTGRES_USER" "$POSTGRES_DB"')
        path = self.artifacts / "fixture.dump"
        path.write_bytes(raw)
        digest = hashlib.sha256(raw).hexdigest()
        require(path.read_bytes().startswith(b"PGDMP") and
                hashlib.sha256(path.read_bytes()).hexdigest() == digest, "bad archive")
        dump_time = round(time.monotonic()-started, 2)
        require(self.sql(marker, user="position_collector") == "0", "post-backup marker")
        # A separate cluster provisions the application roles. The target database is empty.
        started = time.monotonic()
        self.start_database("recovery")
        self.sql("CREATE DATABASE recovered TEMPLATE template0", "recovery")
        self.cmd("recovery", "sh", "-ec",
                 'PGPASSWORD="$POSTGRES_PASSWORD" exec pg_restore --exit-on-error --single-transaction '
                 '-h 127.0.0.1 -U "$POSTGRES_USER" -d recovered', data=path.read_bytes())
        require(self.sql(fingerprint, "recovery", "recovered") == before, "restored data mismatch")
        require(self.sql("SELECT count(*) FROM marketplace_quota.departures WHERE key=repeat('f',64)",
                         "recovery", "recovered") == "0", "snapshot boundary")
        require(int(self.sql(acquire, "recovery", "recovered", "report_refresh_requester")) > 0,
                "lost quota or application role")
        self.start_replica("restored", "recovery", "recovered")
        wait(lambda: self.ready("restored"), "MCP reading restored database", 32)
        restored_ready = round(time.monotonic() - started, 2)
        wait(lambda: self.probe("restore_ready"), "recovered HTTPS route", 25)
        require(self.probe("restored") == ["restored", "restored"], "recovery routing")
        old_count = int(before.splitlines()[1].split("|")[0])
        count = "SELECT count(*) FROM daily_reporting.mcp_tool_calls WHERE outcome='succeeded'"
        require(int(self.sql(count, "recovery", "recovered")) == old_count + 4,
                "restored MCP did not audit the four new tool calls")
        require(int(self.sql(count)) == old_count, "writes on the source during recovery")
        self.record("restore", {"dump_s": dump_time, "restore_to_ready_s": restored_ready, "new_tool_calls": 4,
                                "dump_bytes": len(raw), "sha256": digest, "ledger": before.splitlines()[0],
                                "audit_rows_and_actors": before.splitlines()[1], "snapshot_boundary": "ok",
                                "new_cluster": True, "application_ready": True, "row_comparison": "ok"})

    def diagnostics(self):
        for name in ("edge", "fixtures", "keycloak", "a", "b", "db", "standby", "recovery", "restored"):
            if name in self.ids:
                status = docker("inspect", "--format", "{{.State.Status}}", self.ids[name], check=False)
                print(name, status.decode().strip())
                logs = subprocess.run(["docker", "logs", "--tail", "6", self.ids[name]],
                                      capture_output=True, timeout=10)
                text = (logs.stdout + logs.stderr).decode(errors="replace")
                for password in (*self.passwords.values(), *self.sellers.values()):
                    text = text.replace(password, "[fixture]")
                for line in text.splitlines():
                    if not any(w in line.lower() for w in ("bearer", "password", "token", "authorization", "secret", "session_id", "://")):
                        print(line[:200])
        if "client" in self.ids:
            print(self.cmd("client", "tail", "-n", "4", "/tmp/readiness.jsonl", check=False).decode())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, help="Local MCP image, built from Dockerfile")
    parser.add_argument("--database", required=True, help="Local image built from position-monitor/Dockerfile")
    parser.add_argument("--standby", action="store_true", help="Run the separate physical standby promotion drill")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="mcp-drill-") as directory:
        lab = Lab(Path(directory), args)
        try:
            lab.setup()
            if args.standby:
                lab.test_standby()
                pairs = 1
            else:
                lab.test_outages()
                lab.restore()
                pairs = 4
            require(lab.notifications() == ["alert", "recovery"] * pairs, "missing or repeated notification")
        except Exception:
            lab.record("passed", False)
            lab.diagnostics()
            raise
        finally:
            lab.close()
        lab.record("passed", True)
