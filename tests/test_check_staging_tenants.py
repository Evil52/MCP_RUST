"""Two synthetic IdP profiles. No network, private credentials or marketplace traffic."""
import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import check_staging_tenants as staging


class Reply:
    def __init__(self, value=None, status=200, session=None, sse=False):
        self.status = status
        self.headers = {"Content-Type": "application/json", "Mcp-Session-Id": session}
        data = b"" if value is None else json.dumps(value).encode()
        if sse:
            self.headers["Content-Type"] = "text/event-stream; charset=utf-8"
            data = b": keepalive\n\n" + b"event: message\ndata: " + data + b"\n\n"
        self.data = data

    def getheader(self, name, default=None):
        return self.headers.get(name, default)

    def read(self, limit):
        return self.data[:limit]


class StagingTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.args = []
        self.profiles = {}
        self.paths = {}
        for name in ("north", "south"):
            profile = Path(directory.name) / f"{name}.json"
            token = Path(directory.name) / f"{name}.jwt"
            token.write_text(f"synthetic-{name}.claims.signature\n")
            token.chmod(0o600)
            self.profiles[name] = {
                "tenant": name, "issuer": f"https://id.example.org/{name}",
                "audience": f"https://{name}.example.org/{name}/mcp",
            }
            profile.write_text(json.dumps(self.profiles[name]))
            self.paths[name] = (profile, token)
            self.args.extend(["--tenant", str(profile), str(token)])
        self.trace = []

    def make_reply(self, name, request, path, body, headers):
        profile = self.profiles[name]
        if request == "GET":
            self.assertEqual(path, "/.well-known/oauth-protected-resource")
            self.assertNotIn("Authorization", headers)
            self.trace.append((name, request))
            return Reply({
                "resource": profile["audience"], "authorization_servers": [profile["issuer"]],
                "bearer_methods_supported": ["header"],
                "scopes_supported": ["mcp:local-model", "mcp:tools"],
            })
        self.assertEqual(path, f"/{name}/mcp")
        self.assertEqual(headers["Authorization"], f"Bearer synthetic-{name}.claims.signature")
        session = f"session-{name}"
        if request == "DELETE":
            self.trace.append((name, request))
            self.assertEqual(headers["Mcp-Session-Id"], session)
            return Reply(status=204)
        self.assertEqual(request, "POST")
        message = json.loads(body)
        method = message["method"]
        self.trace.append((name, method))
        if method == "initialize":
            self.assertNotIn("Mcp-Session-Id", headers)
            return Reply({"jsonrpc": "2.0", "id": 1, "result": {
                "protocolVersion": "2025-06-18", "serverInfo": {"name": "mcp"},
            }}, session=session, sse=True)
        self.assertEqual(headers["Mcp-Session-Id"], session)
        if method == "notifications/initialized":
            return Reply(status=202)
        self.assertEqual(method, "tools/list")
        return Reply({"jsonrpc": "2.0", "id": 2, "result": {
            "tools": [{"name": "list_members"}],
        }})

    def invoke(self, overrides=None):
        test = self

        class FakeHTTPS:
            def __init__(self, host, port=None, *, timeout):
                self.name = host.split(".")[0]
                test.assertIn(host, ("north.example.org", "south.example.org"))
                test.assertIn(port, (None, 443))
                test.assertGreater(timeout, 0)

            def request(self, method, path, body=None, headers=None):
                self.reply = test.make_reply(self.name, method, path, body, headers)
                if overrides and test.trace[-1] in overrides:
                    self.reply = overrides[test.trace[-1]]

            def getresponse(self):
                if isinstance(self.reply, Exception):
                    raise self.reply
                return self.reply

            def close(self):
                pass

        output = io.StringIO()
        with patch("http.client.HTTPSConnection", FakeHTTPS), \
                contextlib.redirect_stderr(output), contextlib.redirect_stdout(output):
            status = staging.main(self.args)
        for marker in ("synthetic-", "session-", "private-response", "signature"):
            self.assertNotIn(marker, output.getvalue())
        return status

    def test_scoped_https_handshakes_and_cleanup(self):
        self.assertEqual(self.invoke(), 0)
        for name in self.profiles:
            self.assertEqual([op for tenant, op in self.trace if tenant == name],
                             ["GET", "initialize", "notifications/initialized", "tools/list", "DELETE"])

    def test_server_canonicalizes_public_url_and_issuer(self):
        config = dict(self.profiles["north"])
        config["audience"] = "https://NORTH.example.org:443/north/mcp"
        config["issuer"] += "/"
        self.paths["north"][0].write_text(json.dumps(config))
        self.assertEqual(self.invoke(), 0)

    def test_invalid_profiles_block_all_requests(self):
        profile, token = self.paths["south"]
        for field, value in (("audience", "http://south.example.org/south/mcp"),
                             ("audience", "https://north.example.org/south/mcp"),
                             ("audience", "https://south.example.org/wrong/mcp"),
                             ("audience", "https://user@south.example.org/south/mcp"),
                             ("issuer", "http://identity.example.org"),
                             ("tenant", "north")):
            with self.subTest(field=field, value=value):
                profile.write_text(json.dumps({**self.profiles["south"], field: value}))
                self.assertNotEqual(self.invoke(), 0)
        profile.write_text(json.dumps(self.profiles["south"]))
        token.chmod(0o644)
        self.assertNotEqual(self.invoke(), 0)
        token.chmod(0o600)
        token.write_text(self.paths["north"][1].read_text())
        self.assertNotEqual(self.invoke(), 0)
        self.assertEqual(self.trace, [])

    def test_wrong_issuer_and_redirect_do_not_receive_bearer(self):
        for bad in [Reply({"resource": self.profiles["north"]["audience"],
                           "authorization_servers": ["https://wrong.example.org"],
                           "bearer_methods_supported": ["header"],
                           "scopes_supported": ["mcp:tools", "mcp:local-model"]}),
                    Reply(status=302)]:
            self.trace.clear()
            self.assertNotEqual(self.invoke({("north", "GET"): bad}), 0)
            self.assertEqual(self.trace, [("north", "GET")])

    def test_failure_after_session_creation_still_attempts_delete(self):
        for failure in [Reply({"jsonrpc": "2.0", "id": 2, "error": "private-response"}),
                        Reply({"jsonrpc": "2.0", "id": 99, "result": {"tools": [{"name": "list_members"}]}}),
                        Reply({"jsonrpc": "2.0", "id": 2, "result": {"tools": []}}),
                        Reply("X" * staging.MAX_RESPONSE),
                        Reply(status=403), Reply(status=302), OSError("private-response")]:
            self.trace.clear()
            self.assertNotEqual(self.invoke({("south", "tools/list"): failure}), 0)
            self.assertEqual(self.trace[-1], ("south", "DELETE"))

    def test_initialize_read_failure_still_closes_valid_session(self):
        class InterruptedReply(Reply):
            def read(self, limit):
                raise OSError("private-response")

        oversized = Reply(session="session-north")
        oversized.data = b"x" * (staging.MAX_RESPONSE + 1)
        for reply in (oversized, InterruptedReply(session="session-north")):
            with self.subTest(reply=type(reply).__name__):
                self.trace.clear()
                self.assertEqual(self.invoke({("north", "initialize"): reply}), 1)
                self.assertEqual(self.trace, [("north", "GET"), ("north", "initialize"),
                                              ("north", "DELETE")])

    def test_missing_auth_and_failed_cleanup_fail_acceptance(self):
        for step in ["initialize", "DELETE"]:
            self.trace.clear()
            self.assertNotEqual(self.invoke({("north", step): Reply("private-response", 401)}), 0)

    def test_wrong_protocol_aborts_before_list(self):
        bad = Reply({"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "unrecognized"}},
                    session="session-north")
        self.assertNotEqual(self.invoke({("north", "initialize"): bad}), 0)
        self.assertEqual(self.trace, [("north", "GET"), ("north", "initialize"), ("north", "DELETE")])
