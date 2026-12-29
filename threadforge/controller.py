"""HTTP controller; remote binding requires explicit shared-key authentication."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import argparse
import hmac
import os
import json
import sqlite3
from urllib.parse import urlsplit

from .core import Scheduler, SubmissionConflictError
from .store import JobStore


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, scheduler, api_key=None):
        self.engine = scheduler
        self.api_key = api_key
        super().__init__(address, Handler)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, value):
        body = json.dumps(value, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def authorize(self):
        expected = self.server.api_key
        if expected and not hmac.compare_digest(
            self.headers.get("X-API-Key", "").encode("utf-8"), expected.encode("utf-8")
        ):
            self.reply(401, {"error": "valid X-API-Key required"})
            return False
        return True

    def do_GET(self):
        engine = self.server.engine
        parts = urlsplit(self.path).path.strip("/").split("/")
        if parts != ["health"] and not self.authorize():
            return
        try:
            with engine.lock:
                engine._expire()
                if parts == ["jobs"]:
                    return self.reply(200, [engine.snapshot(j) for j in engine.jobs])
                if len(parts) == 2 and parts[0] == "jobs":
                    return self.reply(200, engine.snapshot(parts[1]))
                if parts == ["health"]:
                    return self.reply(200, {"status": "ok", "durable": engine.store is not None})
                if parts == ["metrics"]:
                    return self.reply(200, engine.metrics())
            self.reply(404, {"error": "not found"})
        except KeyError:
            self.reply(404, {"error": "not found"})
        except sqlite3.Error:
            self.reply(503, {"error": "storage unavailable"})

    def do_POST(self):
        if not self.authorize():
            return
        engine = self.server.engine
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 65536:
                return self.reply(413, {"error": "body must be 1..65536 bytes"})
            body = json.loads(self.rfile.read(size))
            if not isinstance(body, dict):
                raise ValueError("expected JSON object")
            parts = urlsplit(self.path).path.strip("/").split("/")
            if parts == ["jobs"]:
                return self.reply(201, engine.submit(body.get("task"), body.get("payload", {}),
                    body.get("dependencies", []), body.get("priority", 0), body.get("max_retries", 2),
                    submission_key=self.headers.get("Idempotency-Key")))
            if parts == ["workers"]:
                return self.reply(201, {"id": engine.register(body.get("name"))})
            if len(parts) == 3 and parts[0] == "workers" and parts[2] == "heartbeat":
                engine.heartbeat(parts[1]); return self.reply(200, {"ok": True})
            if len(parts) == 3 and parts[0] == "workers" and parts[2] == "lease":
                return self.reply(200, engine.lease(parts[1]))
            if len(parts) == 3 and parts[0] == "jobs" and parts[2] == "complete":
                return self.reply(200, engine.complete(parts[1], body.get("worker_id"),
                    body.get("lease_token"), body.get("success"), body.get("result")))
            if len(parts) == 3 and parts[0] == "jobs" and parts[2] == "cancel":
                return self.reply(200, engine.cancel(parts[1]))
            self.reply(404, {"error": "not found"})
        except SubmissionConflictError as exc:
            self.reply(409, {"error": str(exc)})
        except (ValueError, TypeError, UnicodeError) as exc:
            self.reply(400, {"error": str(exc)})
        except KeyError:
            self.reply(404, {"error": "not found"})
        except sqlite3.Error:
            self.reply(503, {"error": "storage unavailable"})

    def do_DELETE(self):
        if not self.authorize():
            return
        parts = urlsplit(self.path).path.strip("/").split("/")
        if len(parts) != 2 or parts[0] != "jobs":
            return self.reply(404, {"error": "not found"})
        try:
            self.reply(200, self.server.engine.delete_terminal(parts[1]))
        except KeyError:
            self.reply(404, {"error": "not found"})
        except SubmissionConflictError as exc:
            self.reply(409, {"error": str(exc)})
        except sqlite3.Error:
            self.reply(503, {"error": "storage unavailable"})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="threadforge.db", help="SQLite database path")
    parser.add_argument("--memory", action="store_true", help="disable persistence")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()
    key = os.getenv("THREADFORGE_API_KEY")
    if args.host not in {"127.0.0.1", "localhost"} and not key:
        parser.error("non-loopback binding requires THREADFORGE_API_KEY")
    scheduler = Scheduler(store=None if args.memory else JobStore(args.db))
    with Server((args.host, args.port), scheduler, api_key=key) as server:
        print(f"ThreadForge listening on http://{args.host}:{args.port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
