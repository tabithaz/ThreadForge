import concurrent.futures
import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.request import Request, urlopen

from threadforge.controller import Server
from threadforge.core import Scheduler
from threadforge.store import JobStore


class DurableTests(unittest.TestCase):
    def test_restart_requeues_and_fences_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            store = JobStore(Path(directory) / "state.db")
            engine = Scheduler(store=store)
            job = engine.submit("echo", {"text": "hello"})["id"]
            worker = engine.register("worker")
            lease = engine.lease(worker)
            restored = Scheduler(store=store)
            self.assertEqual(restored.snapshot(job)["state"], "QUEUED")
            self.assertEqual(restored.snapshot(job)["attempts"], 1)
            with self.assertRaises(ValueError):
                restored.complete(job, worker, lease["lease_token"], True, "stale")
            worker2 = restored.register("new")
            lease2 = restored.lease(worker2)
            restored.complete(job, worker2, lease2["lease_token"], True, "hello")
            self.assertEqual(Scheduler(store=store).snapshot(job)["result"], "hello")

    def test_restart_fails_exhausted_jobs_and_blocks_chain(self):
        with tempfile.TemporaryDirectory() as directory:
            store = JobStore(Path(directory) / "state.db")
            engine = Scheduler(store=store)
            one = engine.submit("echo", {}, max_retries=0)["id"]
            two = engine.submit("echo", {}, dependencies=[one])["id"]
            three = engine.submit("echo", {}, dependencies=[two])["id"]
            engine.lease(engine.register("w"))
            restored = Scheduler(store=store)
            self.assertEqual([restored.snapshot(i)["state"] for i in (one,two,three)],
                             ["FAILED", "BLOCKED", "BLOCKED"])

    def test_cancellation_fences_lease_and_blocks_descendants(self):
        engine = Scheduler()
        parent = engine.submit("echo", {})["id"]
        child = engine.submit("echo", {}, dependencies=[parent])["id"]
        worker = engine.register("one")
        lease = engine.lease(worker)
        self.assertEqual(engine.cancel(parent)["state"], "CANCELLED")
        self.assertEqual(engine.snapshot(child)["state"], "BLOCKED")
        with self.assertRaises(ValueError):
            engine.complete(parent, worker, lease["lease_token"], True, "late")

    def test_concurrent_claims_are_unique(self):
        engine = Scheduler()
        for _ in range(30):
            engine.submit("echo", {})
        workers = [engine.register(str(i)) for i in range(40)]
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            leases = list(pool.map(engine.lease, workers))
        ids = [lease["id"] for lease in leases if lease]
        self.assertEqual(len(ids), 30)
        self.assertEqual(len(set(ids)), 30)

    def test_bad_payload_and_dependencies_do_not_mutate(self):
        engine = Scheduler()
        for payload in ({"seconds": True}, {"seconds": float("nan")}, {"text": "bad"}):
            with self.assertRaises(ValueError):
                engine.submit("sleep", payload)
        with self.assertRaises(ValueError):
            engine.submit("echo", {}, dependencies=[{}])
        self.assertEqual(engine.jobs, {})

    def test_long_dependency_chain_without_recursion(self):
        engine = Scheduler()
        first = engine.submit("echo", {})["id"]
        prior = first
        for _ in range(1050):
            prior = engine.submit("echo", {}, dependencies=[prior], priority=10)["id"]
        self.assertEqual(engine.lease(engine.register("one"))["id"], first)

    def test_failed_storage_rolls_back_mutation(self):
        class BrokenStore:
            def load(self):
                return {}
            def save(self, jobs):
                if jobs:
                    raise OSError("disk is full")
        engine = Scheduler(store=BrokenStore())
        with self.assertRaises(OSError):
            engine.submit("echo", {})
        self.assertEqual(engine.jobs, {})


class HTTPTests(unittest.TestCase):
    def test_submit_lease_complete_and_metrics(self):
        server = Server(("127.0.0.1", 0), Scheduler())
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f"http://127.0.0.1:{server.server_port}"
        def call(path, data=None):
            req = Request(url + path, data=json.dumps(data).encode() if data is not None else None,
                          headers={"Content-Type": "application/json"})
            with urlopen(req, timeout=2) as response:
                return json.load(response)
        try:
            job = call("/jobs", {"task": "echo", "payload": {"text": "hi"}})
            worker = call("/workers", {"name": "test"})["id"]
            lease = call(f"/workers/{worker}/lease", {})
            call(f"/jobs/{job['id']}/complete", {
                "worker_id": worker, "lease_token": lease["lease_token"],
                "success": True, "result": "hi"
            })
            self.assertEqual(call(f"/jobs/{job['id']}")["state"], "SUCCEEDED")
            self.assertEqual(call("/metrics")["jobs"]["SUCCEEDED"], 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
