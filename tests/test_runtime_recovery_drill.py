"""Exercise the recovery CLI with in-memory Docker and HTTP responses only."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/runtime-recovery-drill.py"
CURRENT = "example.invalid/server@sha256:" + "a" * 64
PREVIOUS = "example.invalid/server@sha256:" + "b" * 64
DATABASE = "sha256:" + "c" * 64


class RecoveryDrillTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        root = Path(work.name)
        self.evidence = root / "drill.json"
        self.args = [str(SCRIPT), "--postgres-image", DATABASE, "--evidence", str(self.evidence)]
        self.revisions = {CURRENT: "1" * 40, PREVIOUS: "2" * 40}
        for flag, image in (("--current-lock", CURRENT), ("--rollback-lock", PREVIOUS)):
            path = root / flag
            path.write_text(json.dumps({"git_sha": self.revisions[image],
                                        "images": {"server": {"reference": image}}}))
            self.args.extend([flag, str(path)])
        self.resources = {}
        self.started = []
        self.db_down = False
        self.server_stopped = False
        self.server_started_at = "original-start"
        self.restart_with_database = False
        self.session_headers = {"Mcp-Session-Id": "synthetic-session"}
        self.notification_status = 202
        self.error_responses = []
        self.unlabelled_volume = False

    def command(self, args, **options):
        output = self.docker(*args) if args[0] == "docker" else self.watchdog(*args, **options)
        return subprocess.CompletedProcess(args, 0, stdout=output or "", stderr="")

    def watchdog(self, command, script, *, env, **options):
        self.assertEqual((command, Path(script).name), ("bash", "ensure-local-runtime.sh"))
        self.assertIn(env["MCP_CONTAINER_NAME"], self.resources)
        self.assertTrue(env["MCP_SERVER_URL"].startswith("http://127.0.0.1:"))
        self.assertTrue(self.server_stopped)
        self.server_stopped = False

    def docker(self, _, op, *args):
        if op == "image":
            image = args[-1]
            labels = {"org.opencontainers.image.revision": self.revisions.get(image)}
            return json.dumps([{"Config": {"Labels": labels}}])
        if op == "ps":
            return "preexisting"
        if op == "inspect":
            if args == ("preexisting",):
                return '[{"State":{"StartedAt":"unchanged"}}]'
            return {"{{.State.Status}}": "running", "{{.State.Health.Status}}": "healthy",
                    "{{.State.StartedAt}}": self.server_started_at}[args[1]]
        if op == "run" or args[0] == "create":
            name = args[args.index("--name") + 1] if op == "run" else args[-1]
            self.assertTrue(name.startswith("mcp-recovery-drill-"))
            self.resources[name] = dict([args[args.index("--label") + 1].split("=", 1)])
            if op == "run":
                self.assertEqual(args[args.index("--pull") + 1], "never")
                self.started.append(args[-1])
        elif op in ("network", "volume", "container") and args[0] == "inspect":
            record = {"Labels": self.resources[args[-1]]}
            if op == "volume" and self.unlabelled_volume:
                record["Labels"] = None
            return json.dumps([{"Config": record} if op == "container" else record])
        elif op == "rm" or args[0] == "rm":
            del self.resources[args[-1]]
        elif op == "port":
            return "127.0.0.1:29878"
        elif op in ("stop", "start") and args[-1].endswith("-db"):
            self.db_down = op == "stop"
            if not self.db_down and self.restart_with_database:
                self.server_started_at = "new-start"
        elif op == "stop":
            self.server_stopped = True
        elif op not in ("exec", "logs"):
            self.fail(f"unexpected Docker operation {op}")

    def http(self, request, timeout):
        self.assertEqual(request.host, "127.0.0.1:29878")
        self.assertFalse(self.server_stopped)
        status, body, headers = 200, "", {}
        if request.selector == "/readyz":
            status = 503 if self.db_down else 200
        elif request.selector == "/mcp":
            method = json.loads(request.data)["method"]
            if method == "initialize":
                headers = self.session_headers
                body = '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-03-26"}}'
            elif method == "notifications/initialized":
                status = self.notification_status
            else:
                self.assertEqual(method, "tools/call")
                if self.db_down:
                    result = {"isError": True, "content": [
                        {"type": "text", "text": "REPORTING_TEMPORARILY_UNAVAILABLE"}]}
                else:
                    result = {"structuredContent": {
                        "account_id": "test_account", "marketplace": "ozon", "items": []}}
                body = "data: " + json.dumps({"jsonrpc": "2.0", "id": 2, "result": result}) + "\n\n"
        else:
            self.assertEqual(request.selector, "/livez")
        response = io.BytesIO(body.encode())
        if status >= 400:
            error = HTTPError(request.full_url, status, "fixture", headers, response)
            self.error_responses.append(error)
            raise error
        response.status, response.headers = status, headers
        return response

    def drill(self):
        with patch.object(sys, "argv", self.args), patch("os.umask"), patch("signal.signal"), \
                patch("subprocess.run", side_effect=self.command), \
                patch("urllib.request.OpenerDirector.open", side_effect=self.http), \
                patch("http.server.ThreadingHTTPServer"), patch("threading.Thread.start"), \
                patch("socket.socket") as sock, redirect_stdout(io.StringIO()):
            sock.return_value.__enter__.return_value.getsockname.return_value = ("127.0.0.1", 29878)
            runpy.run_path(str(SCRIPT), run_name="__main__")

    def test_missing_session_header_cannot_pass_recovery(self):
        self.session_headers = {}
        with self.assertRaisesRegex(RuntimeError, "session"):
            self.drill()
        self.assertEqual(json.loads(self.evidence.read_text())["status"], "failed")
        self.assertEqual(self.resources, {})

    def test_refused_notification_stops_drill_before_first_read(self):
        self.notification_status = 403
        with self.assertRaisesRegex(RuntimeError, "notifications/initialized"):
            self.drill()
        self.assertTrue(self.error_responses[0].closed)
        evidence = json.loads(self.evidence.read_text())
        self.assertEqual(evidence["steps"], [])
        self.assertEqual(evidence["status"], "failed")
        self.assertEqual(self.resources, {})

    def test_unlabelled_volume_is_preserved_and_other_cleanup_continues(self):
        self.unlabelled_volume = True
        with self.assertRaisesRegex(RuntimeError, "cleanup"):
            self.drill()
        evidence = json.loads(self.evidence.read_text())
        self.assertEqual(evidence["status"], "failed")
        volume, = self.resources
        self.assertTrue(volume.endswith("-data"))
        self.assertEqual(evidence["cleanup_errors"], ["resource ownership mismatch: " + volume])

    def test_disconnect_watchdog_rollback_and_return_to_current(self):
        self.drill()
        evidence = json.loads(self.evidence.read_text())
        self.assertEqual(evidence["status"], "passed")
        self.assertEqual(self.started, [DATABASE, CURRENT, PREVIOUS, CURRENT])
        self.assertEqual([step["name"] for step in evidence["steps"]], [
            "current_image_ready_and_mcp_read", "database_disconnect_reconnect_same_process",
            "watchdog_restarts_stopped_container", "rollback", "return_to_current"])
        self.assertTrue(evidence["preexisting_containers_unchanged"])
        self.assertEqual(self.resources, {})

    def test_server_restart_is_not_a_database_reconnect(self):
        self.restart_with_database = True
        with self.assertRaisesRegex(RuntimeError, "MCP restarted"):
            self.drill()
        self.assertEqual(json.loads(self.evidence.read_text())["status"], "failed")
        self.assertEqual(self.resources, {})

    def test_unverified_revision_blocks_all_starts(self):
        self.revisions[PREVIOUS] = "3" * 40
        with self.assertRaisesRegex(ValueError, "revision differs"):
            self.drill()
        self.assertEqual(self.started, [])
        self.assertFalse(self.evidence.exists())
