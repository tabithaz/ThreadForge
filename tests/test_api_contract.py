import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from threadforge.controller import Server
from threadforge.core import Scheduler, SubmissionConflictError
from threadforge.store import JobStore


class SubmissionTests(unittest.TestCase):
    def test_retry_after_restart_and_conflict(self):
        with tempfile.TemporaryDirectory() as directory:
            store = JobStore(Path(directory) / "jobs.db")
            scheduler = Scheduler(store=store)
            job = scheduler.submit("echo", {"text": "hello"}, submission_key="request-1")
            restarted = Scheduler(store=store)
            self.assertEqual(restarted.submit("echo", {"text": "hello"}, submission_key="request-1")["id"], job["id"])
            self.assertNotIn("submission_key", job)
            with self.assertRaises(SubmissionConflictError):
                restarted.submit("echo", {"text": "changed"}, submission_key="request-1")

    def test_delete_respects_dependencies_and_capacity(self):
        scheduler = Scheduler(max_jobs=2)
        parent = scheduler.submit("echo", {})["id"]
        child = scheduler.submit("echo", {}, dependencies=[parent])["id"]
        with self.assertRaises(SubmissionConflictError):
            scheduler.delete_terminal(parent)
        scheduler.cancel(parent)
        with self.assertRaises(SubmissionConflictError):
            scheduler.delete_terminal(parent)
        scheduler.delete_terminal(child)
        scheduler.delete_terminal(parent)
        self.assertEqual(scheduler.metrics()["jobs"]["CANCELLED"], 0)
        self.assertEqual(scheduler.submit("echo", {})["state"], "QUEUED")

    def test_cli_auth_metrics_cancel_and_delete(self):
        engine = Scheduler()
        server = Server(("127.0.0.1", 0), engine, api_key="test-key")
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f"http://127.0.0.1:{server.server_port}"
        env = dict(os.environ, THREADFORGE_API_KEY="test-key")
        def cli(*args):
            return json.loads(subprocess.check_output([sys.executable, "-m", "threadforge.cli",
                "--url", url, *args], env=env, timeout=5))
        try:
            with self.assertRaises(HTTPError) as error:
                urlopen(url+"/jobs", timeout=2)
            self.assertEqual(error.exception.code, 401)
            job = cli("submit", "--task", "echo", "--text", "demo", "--idempotency-key", "demo-1")
            self.assertEqual(cli("submit", "--task", "echo", "--text", "demo", "--idempotency-key", "demo-1")["id"], job["id"])
            self.assertEqual(cli("metrics")["jobs"]["QUEUED"], 1)
            self.assertEqual(cli("cancel", job["id"])["state"], "CANCELLED")
            self.assertEqual(cli("delete", job["id"])["deleted"], job["id"])
            self.assertEqual(cli("list"), [])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
