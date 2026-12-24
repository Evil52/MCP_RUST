"""Inside the private drill network. No production tokens or API calls."""
import concurrent.futures
import http.client
import json
from pathlib import Path
import runpy
import ssl
import sys
import time
import urllib.parse

wire = runpy.run_path("/drill/mcp-session-load-smoke.py")
notify = runpy.run_path("/drill/operations_notify.py")
context = ssl.create_default_context(cafile="/drill/ca.pem")
version = wire["MCP_PROTOCOL_VERSION"]
audience = "https://mcp.test/mcp"
gateway = "mcp.test"


def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def exchange(host, method, path, body=None, headers=None, tls=True):
    conn = (http.client.HTTPSConnection(host, timeout=8, context=context)
            if tls else http.client.HTTPConnection(host, timeout=4))
    try:
        conn.request(method, path, body, headers or {})
        response = conn.getresponse()
        data = response.read(2_097_153)
        require(len(data) <= 2_097_152, "oversize response")
        return response.status, response.headers, data
    finally:
        conn.close()


def issue():
    import base64
    subjects = []
    tokens = []
    for i, secret in enumerate(json.load(sys.stdin)):
        payload = urllib.parse.urlencode({"client_id": f"probe-{i}", "client_secret": secret,
                                         "grant_type": "client_credentials"})
        status, _, data = exchange("issuer.test", "POST",
            "/realms/drill/protocol/openid-connect/token", payload,
            {"Content-Type": "application/x-www-form-urlencoded"})
        require(status == 200, f"Keycloak token status {status}")
        token = json.loads(data)["access_token"]
        # These are disposable fixtures. Only the server verifies and authorizes JWTs.
        claims = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "==="))
        require("mcp:tools" in claims["scope"].split(), "missing fixture scope")
        require(claims["iss"] == "https://issuer.test/realms/drill", "wrong fixture issuer")
        require(audience in claims["aud"], "wrong audience")
        tokens.append(token)
        subjects.append(claims["sub"])
    require(len(set(subjects)) == 2, "expected separate subjects")
    Path("/tmp/tokens").write_text(json.dumps(tokens))
    return subjects


def request(token, method, sid=None, request_id=None, params=None):
    headers = {"Accept": "application/json, text/event-stream", "MCP-Protocol-Version": version}
    if token:
        headers["Authorization"] = "Bearer " + token
    if sid:
        headers["Mcp-Session-Id"] = sid
    if method == "DELETE":
        return exchange(gateway, "DELETE", "/mcp", headers=headers)
    headers["Content-Type"] = "application/json"
    return exchange(gateway, "POST", "/mcp",
                    wire["json_body"](method, request_id, params), headers)


def opened(token):
    status, headers, body = request(token, "initialize", request_id=1, params={
        "protocolVersion": version, "capabilities": {},
        "clientInfo": {"name": "operations-drill", "version": "1"}})
    require(status == 200, f"initialize HTTP {status}")
    sid = wire["validate_session_id"](headers.get("Mcp-Session-Id"))
    wire["validate_initialize"](headers["Content-Type"], body, 1)
    backend = headers["x-replica"]
    status, headers, _ = request(token, "notifications/initialized", sid)
    require(status == 202 and backend == headers["x-replica"], "initial session routing")
    return sid, backend


def accounts(token, sid, backend, index, request_id=2):
    status, headers, body = request(token, "tools/call", sid, request_id,
                                    {"name": "marketplace_accounts", "arguments": {}})
    require(status == 200, f"directory HTTP {status}")
    require(headers["x-replica"] == backend, "session moved")
    result = wire["rpc_reply"](headers["Content-Type"], body, request_id)["result"]
    require(not result.get("isError"), "tool error")
    directory = result["structuredContent"]
    require(directory["actor"]["id"] == f"manager{index}", "wrong identity")
    require([a["account_id"] for a in directory["accounts"]] == [f"tenant{index}"],
            "account scope mismatch")
    account = directory["accounts"][0]
    require(account["marketplace"] == ("ozon", "wildberries")[index] and account["configured"],
            "marketplace binding mismatch")


def seller_read(token, sid, backend, index):
    name, args = (("ozon_warehouses", {"store": "store0", "limit": 1}),
                  ("wb_ping", {"account": "tenant1"}))[index]
    code, headers, body = request(token, "tools/call", sid, 10,
                                  {"name": name, "arguments": args})
    require(code == 200 and headers["x-replica"] == backend, name + " session")
    result = wire["rpc_reply"](headers["Content-Type"], body, 10)["result"]
    require(not result.get("isError"), name + " fixture request failed")
    content = result["structuredContent"]
    if index == 0:
        require(content["endpoint"] == "/v2/warehouse/list" and content["store"] == "store0"
                and content["data"]["warehouses"][0]["warehouse_id"] == 321, "Ozon response")
    else:
        require(content["endpoint"] == "analytics:/ping" and content["account_id"] == "tenant1"
                and content["data"]["Status"] == "OK", "Wildberries response")
    return name


def one(index):
    sid, backend = opened(tokens[index])
    try:
        accounts(tokens[index], sid, backend, index)
        accounts(tokens[index], sid, backend, index, 3)
    finally:
        require(request(tokens[index], "DELETE", sid)[0] == 202, "owner failed to close")
    return backend


def exercise():
    require(request(None, "initialize", request_id=1)[0] == 401, "anonymous access")
    sessions = []
    simulated = {}
    for i, token in enumerate(tokens):
        sid, backend = opened(token)
        denied = request(tokens[1-i], "tools/call", sid, 2,
                         {"name": "marketplace_accounts", "arguments": {}})
        require(denied[0] == 404, "cross-identity access")
        require(request(tokens[1-i], "DELETE", sid)[0] == 404, "cross-identity delete")
        accounts(token, sid, backend, i, 3)
        simulated[seller_read(token, sid, backend, i)] = backend
        sessions.append([sid, backend])
    require(len({x[1] for x in sessions}) == 2, "only one backend served sessions")
    Path("/tmp/held").write_text(json.dumps(sessions))
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        routes = list(pool.map(one, [0, 1] * 8))
    require(set(routes) == {"a", "b"}, "parallel calls only used one replica")
    return {"routed": {b: routes.count(b) for b in sorted(set(routes))},
            "local_https_fixtures": simulated,
            "anonymous": 401, "cross_read_and_delete": 404, "isolated_managers": 2}


def hold():
    held = []
    for i, token in enumerate(tokens):
        sid, backend = opened(token)
        accounts(token, sid, backend, i)
        held.append([sid, backend])
    routes = [backend for _, backend in held]
    require(set(routes) == {"a", "b"}, "expected one session on each replica")
    Path("/tmp/held").write_text(json.dumps(held))
    return routes


def resume():
    routes = []
    for i, (sid, backend) in enumerate(json.loads(Path("/tmp/held").read_text())):
        accounts(tokens[i], sid, backend, i, 3)
        require(request(tokens[i], "DELETE", sid)[0] == 202, "failed to close held session")
        routes.append(backend)
    return routes


def failover():
    outcomes = {}
    for i, (sid, backend) in enumerate(json.loads(Path("/tmp/held").read_text())):
        if backend == "a":
            require(request(tokens[i], "tools/list", sid, 4, {})[0] == 404, "stale session")
            outcomes["lost_session"] = 404
        else:
            accounts(tokens[i], sid, backend, i, 4)
            require(request(tokens[i], "DELETE", sid)[0] == 202, "survivor cleanup")
            outcomes["surviving_session"] = "ok"
        require(one(i) == "b", "failover did not use b")
    return dict(outcomes, reinitialized=2)


def status(name):
    try:
        return exchange(name + ":8787", "GET", "/readyz", tls=False)[0]
    except (OSError, http.client.HTTPException):
        return 0


def watch():
    hook = Path("/tmp/receiver")
    hook.write_text('#!/bin/sh\ncat >/dev/null\nprintf "%s\\n" "$MCP_HEALTH_EVENT" >> /tmp/events\n')
    hook.chmod(0o700)
    # A competing readyz request can itself receive a transient 503. Record
    # every result but notify only after two consecutive observations.
    previous = None
    while True:
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            codes = dict(zip(["a", "b"], pool.map(status, ["a", "b"])))
        down = [k for k in codes if codes[k] != 200]
        outcome = "pending"
        if down == previous:
            # One incident per service until all replicas are back. Retain
            # every partial recovery in the local log, without re-paging.
            findings = ["mcp-readiness"] if down else []
            outcome = notify["deliver"](str(hook), "/tmp/notify", findings,
                                        json.dumps(codes).encode(), 3)
        previous = down
        print(json.dumps({"at": round(time.time(), 3), "status": codes,
                          "unavailable": down, "event": outcome}), flush=True)
        time.sleep(0.65)


def all_down():
    code = request(tokens[0], "initialize", request_id=1)[0]
    require(code == 503, f"expected fail-closed gateway, got {code}")
    return {"gateway": code}


def metrics():
    for backend in ("a", "b"):
        code, _, data = exchange(backend + ":8787", "GET", "/metrics", tls=False)
        require(code == 200 and b"mcp_http_" in data and b"mcp_postgres_" in data, "missing metrics")
    require(exchange("mcp.test", "GET", "/metrics")[0] == 404, "public metrics")
    return {"private_metrics": 2, "public_metrics": 404}


if __name__ == "__main__":
    action = sys.argv[1]
    if action in ("restored", "restore_ready"):
        gateway = "mcp.test:8443"
    if action not in ("issue", "watch", "metrics", "restore_ready"):
        tokens = json.loads(Path("/tmp/tokens").read_text())
    actions = {"hold": hold, "resume": resume,
               "restore_ready": lambda: exchange(gateway, "GET", "/readyz")[0] == 200,
               "restored": lambda: [one(0), one(1)], "issue": issue, "watch": watch, "metrics": metrics,
               "exercise": exercise, "failover": failover, "all_down": all_down, "read": lambda: [one(0), one(1)]}
    print(json.dumps(actions[action]()))
