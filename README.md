# ThreadForge

A runnable distributed-job scheduling prototype with dependency-aware execution,
priority inheritance, fenced worker leases, cancellation, and durable recovery.
A single controller coordinates multiple worker processes over a small HTTP API.
Workers execute only built-in `echo` and `sleep` tasks, never shell commands.

## Quick start

Python 3.10+; no third-party packages. From the repository root:

```sh
python -m threadforge.controller --db threadforge.db
# Another terminal (start more workers with different names):
python -m threadforge.worker --name worker-1
# Another terminal:
python -m threadforge.cli submit --task echo --text hello
python -m threadforge.cli list
python -m threadforge.cli metrics
# Optional: control how many retries a failed job is allowed
python -m threadforge.cli submit --task echo --text example --max-retries 0
```

For a dependency chain, copy the first submission's job ID and pass
`--depends-on JOB_ID` when submitting a second job. Use `status JOB_ID` or
`cancel JOB_ID` to inspect/cancel it. Use `--memory` on the controller for a
throwaway demo; `--port` on the controller and `--url` on clients support
alternate local ports.

## Design

```text
 CLI ── submit/status/cancel ──> Controller ── atomic SQLite state
                                    ^
                                    │ register/heartbeat/lease/complete
                                 Workers
```

- **Scheduling:** older, dependency-free jobs are eligible; higher effective
  priority wins, with priority inherited from queued descendants. Equal
  priorities are FIFO. Dependencies must refer to previously submitted jobs.
- **Concurrency:** one controller lock protects job transitions and prevents
  simultaneous workers from claiming the same job; each worker has one lease.
- **Failure recovery:** expired leases/heartbeats trigger bounded retries;
  terminal failure or cancellation blocks dependent jobs. Stale completions
  cannot overwrite a newer attempt.
- **Durability:** an SQLite transaction persists each state-changing operation
  before success is returned. Restarting the controller clears worker sessions,
  fences interrupted attempts and requeues or fails them according to their
  remaining retry budget. Workers reconnect and register again.
- **Cancellation:** queued/running jobs transition to CANCELLED and their old
  completion tokens are rejected. Running tasks may already have performed
  work; cancellation does not forcibly terminate them.
- **Observability:** `GET /health` and `GET /metrics` report process health,
  persistence mode, worker count, job states and total attempts.

## API

| Method and path | Purpose |
|---|---|
| POST /jobs | Submit task, payload, dependencies, priority, max_retries |
| GET /jobs | List jobs |
| GET /jobs/{id} | Inspect job state and result |
| POST /jobs/{id}/cancel | Cancel a nonterminal job |
| POST /workers | Register name |
| POST /workers/{id}/heartbeat | Refresh liveness |
| POST /workers/{id}/lease | Claim eligible job |
| POST /jobs/{id}/complete | Report worker_id, lease_token, success and result |
| GET /health | Health and storage mode |
| GET /metrics | Job-state and worker counters |

## Tests

```sh
python -m unittest discover -s tests -v
```

Coverage includes inherited priority, concurrent unique claims, expired lease
fencing, transitive failure/cancellation, durable recovery, invalid input,
storage rollback, a real local HTTP round trip, and all documented CLI commands.

## Scope and limitations

A single loopback-only controller owns the SQLite database; do not run two
controllers against the same file or expose this unauthenticated prototype on
an untrusted network. The store persists a bounded full job-state snapshot
(maximum 10,000 jobs) for demonstration, not high-throughput production
scheduling. Terminal job retention/compaction, authentication, a transactional
multi-controller PostgreSQL backend, and isolated execution of arbitrary
workloads are future work. Task execution is **at least once** when failures
lead to retries, not exactly once.
