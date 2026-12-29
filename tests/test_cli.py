"""Exercise the shipped CLI as a subprocess against an actual controller."""
import json
import subprocess
import sys
import threading
import unittest

from threadforge.controller import Server
from threadforge.core import Scheduler


class CLITests(unittest.TestCase):
    def setUp(self):
        self.server = Server(("127.0.0.1", 0), Scheduler())
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def run_cli(self, *args):
        return subprocess.run(
            [sys.executable, "-m", "threadforge.cli", "--url", self.url, *args],
            capture_output=True, text=True, timeout=10,
        )

    def json_cli(self, *args):
        result = self.run_cli(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_submit_list_status_cancel_metrics(self):
        parent = self.json_cli("submit", "--task", "echo", "--text", "hi",
                               "--max-retries", "0")
        child = self.json_cli("submit", "--task", "echo", "--depends-on", parent["id"])
        self.assertEqual(parent["max_retries"], 0)
        self.assertEqual(self.json_cli("status", parent["id"])["state"], "QUEUED")
        self.assertEqual(len(self.json_cli("list")), 2)
        self.assertEqual(self.json_cli("metrics")["jobs"]["QUEUED"], 2)
        self.assertEqual(self.json_cli("cancel", parent["id"])["state"], "CANCELLED")
        self.assertEqual(self.json_cli("status", child["id"])["state"], "BLOCKED")
        counts = self.json_cli("metrics")["jobs"]
        self.assertEqual((counts["CANCELLED"], counts["BLOCKED"], counts["QUEUED"]),
                         (1, 1, 0))

    def test_controller_error_has_nonzero_status(self):
        result = self.run_cli("status", "no-such-job")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("HTTP 404", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_validation_error_has_nonzero_status(self):
        result = self.run_cli("submit", "--task", "echo", "--max-retries", "-1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("HTTP 400", result.stderr)
        self.assertEqual(self.json_cli("list"), [])


if __name__ == "__main__":
    unittest.main()
