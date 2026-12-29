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

## Container demo

```sh
export THREADFORGE_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose up --build -d --scale worker=2
python -m threadforge.cli submit --task echo --text hello --idempotency-key demo-1
python -m threadforge.cli list
python -m threadforge.cli metrics
```

The controller is published on local loopback and stores jobs in a named volume.
Keep the API key in your environment (never in Git). Using the same idempotency
key and submission parameters returns the original job, including after
restart; different parameters cause HTTP 409. Terminal jobs without dependents
can be removed with `python -m threadforge.cli delete JOB_ID`. Deletion also
removes the job's idempotency record, allowing the key to be reused.
Use `--max-retries N` to configure the submission's retry budget.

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
| POST /jobs | Submit task, payload, dependencies, priority, max_retries; optional Idempotency-Key header |
| GET /jobs | List jobs |
| GET /jobs/{id} | Inspect job state and result |
| DELETE /jobs/{id} | Delete an unreferenced terminal job |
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

A single controller owns the SQLite database; do not run two controllers against
the same file. By default the controller binds loopback; a non-loopback bind
requires an explicit API key. When configured, all API operations except health
require the key. Use a trusted network or TLS reverse proxy: the built-in HTTP
server does not provide TLS or per-user authorization. The store persists a bounded full job-state snapshot
(maximum 10,000 jobs) for demonstration, not high-throughput production
scheduling. Automatic retention policies, a transactional multi-controller PostgreSQL
backend, and isolated execution of arbitrary workloads are future work. Task execution is **at least once** when failures
lead to retries, not exactly once.

The controller caps concurrent HTTP connections (64 by default) and applies a
10-second socket inactivity timeout. Tune with `--max-connections` and
`--socket-timeout`. Excess connections receive 503 and retry guidance. Place
the controller behind an authenticated TLS reverse proxy with request deadlines
and request-rate limits; socket inactivity timeouts are not total deadlines.
