"""Verify the image preflight with synthetic Docker inspect output only."""
import json
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch


check_image = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/test-saas-image.py"))["main"]


class SaaSImageTest(unittest.TestCase):
    def test_legacy_settings_even_if_blank_block_worker_creation(self):
        for name in ("MCP_REPORTING_DATABASE_URL", "MCP_REPORT_REFRESH_DATABASE_URL",
                     "MCP_DEV_ACTOR_ID", "MCP_DATA_MODE", "MCP_AUTH_MODE", "MCP_ACCESS_CONFIG",
                     "MCP_TRANSPORT", "OZON_API_BASE_URL"):
            config = json.dumps({"User": "mcp", "Env": [f"{name}="]})
            with self.subTest(name=name), patch("subprocess.check_output", return_value=config), \
                    patch("subprocess.run", side_effect=RuntimeError("unexpected worker start")):
                with self.assertRaisesRegex(RuntimeError, "legacy settings"):
                    check_image("synthetic:ci")
