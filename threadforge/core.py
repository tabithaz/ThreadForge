"""Thread-safe scheduler with fenced execution leases and optional durability."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
import threading
import re
import time
import uuid

TERMINAL = {"SUCCEEDED", "FAILED", "BLOCKED", "CANCELLED"}
UNSUCCESSFUL = {"FAILED", "BLOCKED", "CANCELLED"}


class SubmissionConflictError(ValueError):
    """An idempotency key already belongs to a different submission."""


class Scheduler:
    def __init__(self, clock=time.monotonic, lease_seconds=10, heartbeat_seconds=15,
                 store=None, max_jobs=10000):
        if lease_seconds <= 0 or heartbeat_seconds <= 0 or max_jobs <= 0:
            raise ValueError("scheduler limits must be positive")
        self.clock = clock
        self.lease_seconds = lease_seconds
        self.heartbeat_seconds = heartbeat_seconds
        self.store = store
        self.max_jobs = max_jobs
        self.jobs = store.load() if store else {}
        self.workers = {}
        self.lock = threading.RLock()
        # Monotonic timestamps and worker credentials are process-local.
        # Fence every old execution on restart, without resetting attempts.
        for job in self.jobs.values():
            if job["state"] == "RUNNING":
                self._retry_or_fail(job)
        self._block_descendants()
        if store:
            store.save(self.jobs)

    @contextmanager
    def _mutation(self):
        with self.lock:
            previous = deepcopy(self.jobs) if self.store else None
            try:
                yield
                if self.store and self.jobs != previous:
                    self.store.save(self.jobs)
            except BaseException:
                if previous is not None:
                    self.jobs = previous
                raise

    def submit(self, task, payload=None, dependencies=None, priority=0, max_retries=2, submission_key=None):
        if task not in ("echo", "sleep"):
            raise ValueError("unsupported task")
        if not isinstance(payload, dict) or type(priority) is not int:
            raise ValueError("invalid payload or priority")
        if task == "echo" and (set(payload) - {"text"} or not isinstance(payload.get("text", ""), str)
                               or len(payload.get("text", "")) > 10000):
            raise ValueError("echo text must be a string of at most 10000 characters")
        if task == "sleep":
            seconds = payload.get("seconds", 0)
            if set(payload) - {"seconds"} or type(seconds) not in (int, float) or not 0 <= seconds <= 5:
                raise ValueError("sleep seconds must be 0..5")
        if type(max_retries) is not int or not 0 <= max_retries <= 20:
            raise ValueError("max_retries must be 0..20")
        dependencies = [] if dependencies is None else dependencies
        if (not isinstance(dependencies, list) or not all(isinstance(d, str) for d in dependencies)
                or len(set(dependencies)) != len(dependencies)):
            raise ValueError("dependencies must be unique job IDs")
        if submission_key is not None and (not isinstance(submission_key, str) or
                not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", submission_key)):
            raise ValueError("invalid idempotency key")
        with self._mutation():
            if submission_key is not None:
                for existing in self.jobs.values():
                    if existing.get("submission_key") == submission_key:
                        if (existing["task"], existing["payload"], existing["dependencies"],
                            existing["priority"], existing["max_retries"]) != (
                                task, payload, dependencies, priority, max_retries):
                            raise SubmissionConflictError("idempotency key belongs to a different submission")
                        return self.snapshot(existing["id"])
            if len(self.jobs) >= self.max_jobs:
                raise ValueError("job capacity reached")
            if any(d not in self.jobs for d in dependencies):
                raise ValueError("unknown dependency")
            job_id = str(uuid.uuid4())
            # A monotonic insertion index survives restart; dependencies always
            # refer to older jobs, so cycles cannot be submitted.
            self.jobs[job_id] = dict(id=job_id, task=task, payload=deepcopy(payload),
                dependencies=list(dependencies), priority=priority, max_retries=max_retries,
                attempts=0, state="QUEUED", result=None, worker_id=None,
                lease_token=None, lease_until=None, submission_key=submission_key,
                created=max((j["created"] for j in self.jobs.values()), default=-1) + 1)
            self._block_descendants()
            return self.snapshot(job_id)

    def snapshot(self, job_id):
        with self.lock:
            job = self.jobs[job_id]
            return deepcopy({k: v for k, v in job.items() if k not in ("lease_token", "lease_until", "created", "submission_key")})

    def register(self, name):
        if not isinstance(name, str) or not name.strip() or len(name) > 100:
            raise ValueError("invalid worker name")
        with self.lock:
            self._expire()
            if len(self.workers) >= 1000:
                raise ValueError("worker capacity reached")
            worker_id = str(uuid.uuid4())
            self.workers[worker_id] = dict(name=name, heartbeat=self.clock())
            return worker_id

    def heartbeat(self, worker_id):
        with self.lock:
            self._expire()
            if worker_id not in self.workers:
                raise KeyError(worker_id)
            self.workers[worker_id]["heartbeat"] = self.clock()

    @staticmethod
    def _clear_lease(job):
        job["worker_id"] = job["lease_token"] = job["lease_until"] = None

    def _retry_or_fail(self, job):
        job["state"] = "QUEUED" if job["attempts"] <= job["max_retries"] else "FAILED"
        self._clear_lease(job)

    def _block_descendants(self):
        # Jobs are stored in submission order (dependency precedes dependent).
        for job in self.jobs.values():
            if job["state"] == "QUEUED" and any(
                    self.jobs[d]["state"] in UNSUCCESSFUL for d in job["dependencies"]):
                job["state"] = "BLOCKED"

    def _expire(self):
        with self._mutation():
            now = self.clock()
            expired_workers = {wid for wid, worker in self.workers.items()
                               if now - worker["heartbeat"] >= self.heartbeat_seconds}
            for job in self.jobs.values():
                if job["state"] == "RUNNING" and (job["lease_until"] <= now or
                        job["worker_id"] in expired_workers or job["worker_id"] not in self.workers):
                    self._retry_or_fail(job)
            self._block_descendants()
        for wid in expired_workers:
            self.workers.pop(wid, None)

    def lease(self, worker_id):
        with self.lock:
            self._expire()
            with self._mutation():
                if worker_id not in self.workers:
                    raise KeyError(worker_id)
                if any(j["state"] == "RUNNING" and j["worker_id"] == worker_id for j in self.jobs.values()):
                    return None
                ready = [j for j in self.jobs.values() if j["state"] == "QUEUED" and
                    all(self.jobs[d]["state"] == "SUCCEEDED" for d in j["dependencies"])]
                if not ready:
                    return None
                # Reverse topological pass avoids recursion and repeated graph scans.
                effective = {j["id"]: j["priority"] for j in self.jobs.values()}
                for j in reversed(list(self.jobs.values())):
                    if j["state"] == "QUEUED":
                        for dependency in j["dependencies"]:
                            effective[dependency] = max(effective[dependency], effective[j["id"]])
                job = min(ready, key=lambda j: (-effective[j["id"]], j["created"]))
                job["state"] = "RUNNING"
                job["attempts"] += 1
                job["worker_id"] = worker_id
                job["lease_token"] = str(uuid.uuid4())
                job["lease_until"] = self.clock() + self.lease_seconds
                return {"id": job["id"], "task": job["task"], "payload": deepcopy(job["payload"]),
                        "lease_token": job["lease_token"], "attempt": job["attempts"]}

    def complete(self, job_id, worker_id, lease_token, success, result):
        if type(success) is not bool or not isinstance(result, (str, type(None))) or (isinstance(result, str) and len(result) > 10000):
            raise ValueError("completion requires a boolean success and bounded string result")
        with self.lock:
            self._expire()
            with self._mutation():
                job = self.jobs[job_id]
                if job["state"] != "RUNNING" or job["worker_id"] != worker_id or job["lease_token"] != lease_token:
                    raise ValueError("stale or invalid lease")
                job["result"] = result
                if success:
                    job["state"] = "SUCCEEDED"
                    self._clear_lease(job)
                else:
                    self._retry_or_fail(job)
                self._block_descendants()
                return self.snapshot(job_id)

    def cancel(self, job_id):
        with self.lock:
            self._expire()
            with self._mutation():
                job = self.jobs[job_id]
                if job["state"] not in TERMINAL:
                    job["state"] = "CANCELLED"
                    self._clear_lease(job)
                    self._block_descendants()
                return self.snapshot(job_id)

    def delete_terminal(self, job_id):
        """Remove an explicitly selected terminal job only when no job depends on it."""
        with self.lock:
            self._expire()
            with self._mutation():
                job = self.jobs[job_id]
                if job["state"] not in TERMINAL:
                    raise SubmissionConflictError("only terminal jobs can be deleted")
                if any(job_id in other["dependencies"] for other in self.jobs.values()):
                    raise SubmissionConflictError("job is still referenced by a dependent job")
                del self.jobs[job_id]
                return {"deleted": job_id}

    def metrics(self):
        with self.lock:
            self._expire()
            counts = {state: 0 for state in sorted(TERMINAL | {"QUEUED", "RUNNING"})}
            for job in self.jobs.values():
                counts[job["state"]] += 1
            return {"jobs": counts, "workers": len(self.workers),
                    "attempts": sum(j["attempts"] for j in self.jobs.values())}
