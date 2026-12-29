"""Command line client for the ThreadForge controller."""
import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from urllib.parse import quote


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=os.getenv("THREADFORGE_URL", "http://127.0.0.1:8765"))
    sub = parser.add_subparsers(dest="command", required=True)
    submit = sub.add_parser("submit")
    submit.add_argument("--task", choices=["echo", "sleep"], required=True)
    submit.add_argument("--text", default="")
    submit.add_argument("--seconds", type=float, default=0)
    submit.add_argument("--depends-on", action="append", default=[])
    submit.add_argument("--priority", type=int, default=0)
    submit.add_argument("--max-retries", type=int, default=2)
    submit.add_argument("--idempotency-key")
    sub.add_parser("list")
    sub.add_parser("metrics")
    for command in ("status", "cancel", "delete"):
        sub.add_parser(command).add_argument("id")
    args = parser.parse_args()
    url = args.url.rstrip("/")
    headers = {"Content-Type": "application/json"}
    if key := os.getenv("THREADFORGE_API_KEY"):
        headers["X-API-Key"] = key
    data = None
    method = "GET"
    if args.command == "submit":
        payload = {"text": args.text} if args.task == "echo" else {"seconds": args.seconds}
        data = json.dumps({"task": args.task, "payload": payload, "dependencies": args.depends_on,
                           "priority": args.priority, "max_retries": args.max_retries}).encode()
        if args.idempotency_key:
            headers["Idempotency-Key"] = args.idempotency_key
        path, method = "/jobs", "POST"
    elif args.command == "list":
        path = "/jobs"
    elif args.command == "metrics":
        path = "/metrics"
    elif args.command == "cancel":
        path, method, data = "/jobs/" + quote(args.id, safe="") + "/cancel", "POST", b"{}"
    elif args.command == "delete":
        path, method = "/jobs/" + quote(args.id, safe=""), "DELETE"
    else:
        path = "/jobs/" + quote(args.id, safe="")
    try:
        request = urllib.request.Request(url + path, data=data, method=method, headers=headers)
        with urllib.request.urlopen(request, timeout=5) as response:
            print(json.dumps(json.load(response), indent=2))
    except urllib.error.HTTPError as error:
        try:
            detail = json.load(error).get("error", error.reason)
        except (ValueError, AttributeError, OSError):
            detail = error.reason
        print(f"Controller returned HTTP {error.code}: {detail}", file=sys.stderr)
        return 1
    except (OSError, ValueError) as error:
        print(f"Controller unavailable: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
