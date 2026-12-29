"""Worker for built-in tasks; never executes submitted shell commands."""
import argparse
import json
import os
import time
import urllib.request
import urllib.error


def post(path, body, url="http://127.0.0.1:8765"):
    headers = {"Content-Type": "application/json"}
    if key := os.getenv("THREADFORGE_API_KEY"):
        headers["X-API-Key"] = key
    request = urllib.request.Request(url.rstrip("/") + path,
        data=json.dumps(body).encode(), headers=headers)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def execute(job):
    if job["task"] == "echo":
        return str(job["payload"].get("text", ""))
    if job["task"] == "sleep":
        seconds = float(job["payload"].get("seconds", 0))
        if not 0 <= seconds <= 5:
            raise ValueError("sleep seconds must be 0..5")
        time.sleep(seconds)
        return f"slept {seconds} seconds"
    raise ValueError("unsupported task")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", default="local-worker")
    parser.add_argument("--url", default="http://127.0.0.1:8765")
    args = parser.parse_args()
    worker_id = None
    delay = 0.5
    while True:
        try:
            if worker_id is None:
                worker_id = post("/workers", {"name": args.name}, args.url)["id"]
                print(f"worker {worker_id} registered", flush=True)
            post(f"/workers/{worker_id}/heartbeat", {}, args.url)
            job = post(f"/workers/{worker_id}/lease", {}, args.url)
            if job:
                try:
                    result, success = execute(job), True
                except Exception as exc:
                    result, success = str(exc), False
                try:
                    post(f"/jobs/{job['id']}/complete", {"worker_id": worker_id,
                        "lease_token": job["lease_token"], "success": success, "result": result}, args.url)
                except urllib.error.HTTPError as exc:
                    if exc.code not in (400, 404):
                        raise
                    print(f"completion rejected: {exc}", flush=True)
            delay = 0.5
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                worker_id = None
            else:
                print(f"controller refused request: {exc}", flush=True)
            delay = min(delay * 2, 5)
        except (OSError, urllib.error.URLError) as exc:
            print(f"controller unavailable: {exc}", flush=True)
            worker_id = None
            delay = min(delay * 2, 5)
        time.sleep(delay)


if __name__ == "__main__":
    main()
