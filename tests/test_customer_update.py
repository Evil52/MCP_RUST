import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import call, patch
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[1]


def load_script(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


updater = load_script("customer_update", "deploy/customer/update.py")
packager = load_script("customer_package", "scripts/package-customer-release.py")


def release(tag, digit):
    return {
        "schema_version": 1,
        "tag": tag,
        "image": f"ghcr.io/evil52/mcp-rust-runtime@sha256:{digit * 64}",
        "git_sha": digit * 40,
    }


class CustomerUpdateTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "state.json"
        self.old = release("v0.2.1", "1")
        self.new = release("v0.2.2", "2")
        self.state = {
            "active": self.old, "previous": None, "pending": None,
            "watermark": self.old["tag"],
        }

    def test_manifest_binds_tag_and_sha_to_signed_checksums(self):
        raw = json.dumps(self.new).encode()
        entry = hashlib.sha256(raw).hexdigest().encode() + b"  customer-release.json\n"
        with patch.object(updater, "download", side_effect=[entry, raw, b"fixture"]), \
                patch.object(updater, "run") as verify:
            self.assertEqual(updater.verify_release(self.new["tag"]), self.new)
        command = verify.call_args.args[0]
        self.assertIn(updater.SIGNER, command)
        self.assertIn("refs/heads/master", command)
        self.assertIn(self.new["git_sha"], command)
        self.assertIn("--deny-self-hosted-runners", command)

    def test_changed_manifest_is_rejected_before_deployment(self):
        raw = json.dumps(self.new).encode()
        bad = b"0" * 64 + b"  customer-release.json\n"
        with patch.object(updater, "download", side_effect=[bad, raw, b"fixture"]), \
                patch.object(updater, "run") as run:
            with self.assertRaisesRegex(updater.UpdateError, "hash differs"):
                updater.verify_release(self.new["tag"])
        run.assert_not_called()

    def test_bad_attestation_cannot_return_a_candidate(self):
        raw = json.dumps(self.new).encode()
        entry = hashlib.sha256(raw).hexdigest().encode() + b"  customer-release.json\n"
        with patch.object(updater, "download", side_effect=[entry, raw, b"fixture"]), \
                patch.object(updater, "run", side_effect=updater.UpdateError("invalid signature")):
            with self.assertRaisesRegex(updater.UpdateError, "invalid signature"):
                updater.verify_release(self.new["tag"])

    def test_prerelease_tag_and_mutable_image_are_rejected(self):
        with self.assertRaises(updater.UpdateError):
            updater.version("v1.0.0-rc.1")
        with self.assertRaises(updater.UpdateError):
            updater.validate_release({**self.old, "image": "ghcr.io/evil52/mcp-rust-runtime:latest"})

    def test_healthy_candidate_keeps_previous_digest_for_rollback(self):
        with patch.object(updater, "start") as start:
            updater.activate(self.root, self.path, self.state, self.new)
        start.assert_called_once_with(self.root, self.new)
        self.assertEqual(updater.read_state(self.path), {
            "active": self.new, "previous": self.old, "pending": None,
            "watermark": self.new["tag"],
        })

    def test_candidate_failure_recovers_previous_and_remembers_failed_tag(self):
        with patch.object(updater, "start", side_effect=[
            updater.UpdateError("candidate failed"), None,
        ]) as start:
            with self.assertRaisesRegex(updater.UpdateError, "Previous state restored"):
                updater.activate(self.root, self.path, self.state, self.new)
        self.assertEqual(start.call_args_list, [call(self.root, self.new), call(self.root, self.old)])
        self.assertEqual(updater.read_state(self.path), {
            **self.state, "watermark": self.new["tag"],
        })

    def test_interrupted_switch_recovers_from_persisted_state(self):
        with patch.object(updater, "start", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                updater.activate(self.root, self.path, self.state, self.new)
        on_disk = updater.read_state(self.path)
        self.assertEqual(on_disk["pending"], self.new)
        with patch.object(updater, "start") as start:
            updater.recover(self.root, self.path, on_disk)
        start.assert_called_once_with(self.root, self.old)
        self.assertIsNone(updater.read_state(self.path)["pending"])

    def test_scheduled_update_skips_failed_tags_and_major_upgrades(self):
        private = self.root / "private"
        private.mkdir()
        for name in ("runtime.env", "access.json"):
            (private / name).touch()
        updater.save_state(self.root / ".update-state.json", {
            **self.state, "watermark": self.new["tag"],
        })
        for tag in ("v0.2.0", "v0.2.2", "v1.0.0"):
            with self.subTest(tag=tag), \
                    patch.object(updater, "__file__", str(self.root / "update.py")), \
                    patch.object(updater.sys, "argv", ["update.py", "update"]), \
                    patch.object(updater, "require_local_engine"), \
                    patch.object(updater, "get_release", return_value=tag), \
                    patch.object(updater, "verify_release") as verify:
                updater.main()
            verify.assert_not_called()
        self.assertEqual(updater.read_state(self.root / ".update-state.json")["active"], self.old)

    def test_package_uses_verified_server_digest_and_public_file_allowlist(self):
        lock = {
            "repository": updater.REPO, "git_sha": self.new["git_sha"],
            "platforms": ["linux/amd64"], "images": {"server": {"reference": self.new["image"]}},
        }
        raw = json.dumps(lock).encode()
        (self.root / "release-images.json").write_bytes(raw)
        (self.root / "release.json").write_text(json.dumps({
            "repository": updater.REPO, "git_sha": self.new["git_sha"],
            "workflow_path": ".github/workflows/release.yml",
            "image_lock_sha256": hashlib.sha256(raw).hexdigest(),
        }), encoding="utf-8")
        packager.package(self.root, self.new["tag"], self.new["git_sha"])
        manifest = self.root / updater.MANIFEST
        self.assertEqual(json.loads(manifest.read_bytes()), self.new)
        with ZipFile(self.root / "mcp-customer.zip") as archive:
            self.assertEqual(set(archive.namelist()), {
                *packager.CLIENT_FILES, "LICENSE", "mcp-session-load-smoke.py",
            })
        (self.root / "release-images.json").write_bytes(raw + b"\n")
        with self.assertRaisesRegex(ValueError, "Invalid release identity"):
            packager.package(self.root, self.new["tag"], self.new["git_sha"])


if __name__ == "__main__":
    unittest.main()
