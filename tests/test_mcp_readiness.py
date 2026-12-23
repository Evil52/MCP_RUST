"""Performance checks must reject fast errors and incomplete work."""
import json
from pathlib import Path
import runpy
import unittest

SMOKE = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/mcp-session-load-smoke.py"))
Result = SMOKE["WorkerResult"]
BUDGET = SMOKE["CI_BUDGETS"][("schema", 32, 3, True)]


def violations(results):
    return SMOKE["check_budget"](results, BUDGET, 3)["violations"]


class ReadinessTest(unittest.TestCase):
    def setUp(self):
        self.results = [
            Result("successful", None, True, delete_acknowledged=True,
                   requests_completed=6, latency_ms=[5.0] * 6)
            for _ in range(8)
        ] + [
            Result("controlled_overload", None, False, requests_completed=1,
                   http_503_responses=1, latency_ms=[0.1])
            for _ in range(24)
        ]

    def test_exact_capacity_and_latency_boundaries(self):
        self.results[0].latency_ms = [5, 5, 5, 150, 150, 400]
        self.assertEqual(violations(self.results), [])
        self.results[0].latency_ms[-1] = 401
        self.assertIn("latency_budget", violations(self.results))

    def test_fast_overload_does_not_hide_slow_accepted_requests(self):
        self.results[0].latency_ms[-3:] = [151] * 3
        self.assertIn("latency_budget", violations(self.results))

    def test_missing_capacity_and_missing_samples_fail(self):
        self.results[0].latency_ms.pop()
        self.assertIn("invalid_latency_samples", violations(self.results))
        self.results[0] = self.results[-1]
        self.assertIn("completion_budget", violations(self.results))

    def test_only_initial_rejection_without_a_session_is_allowed(self):
        self.results[-1].session_created = True
        self.assertIn("unexpected_rejection", violations(self.results))
        self.results[0].http_503_responses = 1
        self.assertIn("accepted_session_interrupted", violations(self.results))

    def test_protocol_and_id_are_checked_even_on_http_success(self):
        message = {"jsonrpc": "2.0", "id": 2, "result": {"serverInfo": {},
                   "protocolVersion": SMOKE["MCP_PROTOCOL_VERSION"]}}
        def validate():
            SMOKE["validate_initialize"]("application/json", json.dumps(message).encode(), 2)

        validate()
        message["id"] = 1
        with self.assertRaises(SMOKE["LoadFailure"]):
            validate()
        message["id"] = 2
        message["result"]["protocolVersion"] = "unexpected"
        with self.assertRaises(SMOKE["LoadFailure"]):
            validate()
