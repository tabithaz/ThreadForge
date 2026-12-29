"""Minimal ThreadForge CLI."""
import argparse
import json
import sys
import urllib.error
import urllib.request
from urllib.parse import quote


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8765")
    sub = parser.add_subparsers(dest="command", required=True)
    submit = sub.add_parser("submit")
    submit.add_argument("--task", choices=["echo", "sleep"], required=True)
    submit.add_argument("--text", default="")
    submit.add_argument("--seconds", type=float, default=0)
    submit.add_argument("--depends-on", action="append", default=[])
    submit.add_argument("--priority", type=int, default=0)
    submit.add_argument("--max-retries", type=int, default=2)
    sub.add_parser("list")
    sub.add_parser("metrics")
    cancel = sub.add_parser("cancel")
    cancel.add_argument("id")
    status = sub.add_parser("status")
    status.add_argument("id")
    args = parser.parse_args()
    url = args.url.rstrip("/")
    if args.command == "submit":
        payload = {"text": args.text} if args.task == "echo" else {"seconds": args.seconds}
        request = urllib.request.Request(url + "/jobs", data=json.dumps({
            "task": args.task, "payload": payload, "dependencies": args.depends_on,
            "priority": args.priority, "max_retries": args.max_retries}).encode(),
            headers={"Content-Type": "application/json"})
    elif args.command == "list":
        request = url + "/jobs"
    elif args.command == "metrics":
        request = url + "/metrics"
    elif args.command == "cancel":
        request = urllib.request.Request(
            url + "/jobs/" + quote(args.id, safe="") + "/cancel",
            data=b"{}", headers={"Content-Type": "application/json"})
    else:
        request = url + "/jobs/" + quote(args.id, safe="")
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            print(json.dumps(json.load(response), indent=2))
    except urllib.error.HTTPError as exc:
        try:
            detail = json.load(exc).get("error", exc.reason)
        except (ValueError, AttributeError, OSError):
            detail = exc.reason
        print(f"Controller returned HTTP {exc.code}: {detail}", file=sys.stderr)
        return 1
    except (OSError, ValueError) as exc:
        print(f"Controller request failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
