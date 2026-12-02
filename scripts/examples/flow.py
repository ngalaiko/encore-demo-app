#!/usr/bin/env python3
"""Trigger a demo trace and print its URL."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

APP = "encore-demo-app-7bm2"
ROOT = Path(__file__).resolve().parents[2]
WEBHOOK = "/webhooks/payment"
HTTP = {
    "public-colocated": ("stock", WEBHOOK, 200),
    "public-separated": ("stock", WEBHOOK + "/remote", 200),
    "call-colocated": ("api", WEBHOOK + "/local-check", 200),
    "call-separated": ("api", WEBHOOK + "/remote-check", 200),
    "custom-gateway": ("api", WEBHOOK, 200),
    "gateway-relay": ("relay", WEBHOOK, 200),
    "local-gateway": ("api", WEBHOOK, 200),
    "local-call": ("api", WEBHOOK + "/remote-check", 200),
    "publish": ("api", "/jobs", 202),
    "mixed": ("stock", WEBHOOK + "/analysis", 202),
    "route-not-found": ("api", "/not-a-route", 404),
}
LOCAL = {"local-gateway", "local-call", "workspace-call", "cron-local", "exec", "system-test", "publish-standalone"}
FIXTURE = {
    "cron": "authenticated platform cron trigger with its trace ID",
    "cron-relay": "authenticated platform cron trigger routed through a non-owning supervisor",
    "platform-call": "authenticated platform call without cron metadata",
    "workspace-call": "workspace request-editor call to jobs POST /internal/reconcile",
    "publish-standalone": "standalone SDK publish and lookup of its producer trace",
    "pubsub-push": "push broker delivery of process-job",
    "pubsub-pull": "pull broker delivery of process-job",
    "pubsub-retry": "private retry-once job submission and redelivery",
    "pubsub-fanout": "independent observe-job delivery",
    "pubsub-batch": "private redaction-probe batch publish",
    "pubsub-external": "broker-native publish without trace metadata",
    "unknown-host": "test ingress that forwards an unmapped Host to Encore",
    "unverified-call": "unauthenticated private dispatch at an isolated supervisor boundary",
    "forward-retry": "isolated test deployment with a controlled transient forwarding failure",
}
TRACE = re.compile(r"[0-9a-f]{32}")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def trace_url(trace_id, local):
    template = os.getenv("TRACE_URL_TEMPLATE")
    if template:
        return template.replace("{trace_id}", trace_id)
    if local:
        base = os.getenv("TRACE_DASHBOARD_URL", "http://localhost:9400").rstrip("/")
        env = "local"
    else:
        base = "https://app.encore.cloud"
        env = os.getenv("TRACE_ENV", "staging")
    env = urllib.parse.quote(env, safe="")
    return f"{base}/{APP}/envs/{env}/traces/{trace_id}"


def validate_id(value):
    if not TRACE.fullmatch(value) or value == "0" * 32:
        raise ValueError(f"missing or invalid trace ID: {value!r}")
    return value


def http_probe(flow, local):
    gateway, path, expected = HTTP[flow]
    key = f"TRACE_{gateway.upper()}_URL"
    default = {
        "api": "http://api.localhost:4000" if local else f"https://staging-{APP}.encr.app",
        "stock": "http://stock.localhost:4000" if local else f"https://stock-staging-{APP}.encr.app",
    }.get(gateway)
    base = os.getenv(key, default)
    if not base:
        raise ValueError(f"set {key} to the deployed {gateway} ingress URL")
    url = urllib.parse.urlsplit(base)
    if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError(f"invalid base URL in {key}")
    body = json.dumps({"text": "synthetic trace example"}).encode() if flow == "publish" else None
    req = urllib.request.Request(
        base.rstrip("/") + path, method="POST", data=body,
        headers={"User-Agent": "encore-demo-e2e/1.0"},
    )
    if body is not None:
        req.add_header("Content-Type", "application/json")
    opener = urllib.request.build_opener(NoRedirect())
    try:
        response = opener.open(req, timeout=30)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        if response.status != expected:
            raise ValueError(f"{gateway} {path}: expected HTTP {expected}, got {response.status}")
        return [validate_id(response.headers.get("x-encore-trace-id", ""))]


def run_command(command, *, bare=False):
    result = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, text=True, timeout=180, check=True)
    if bare:
        return [validate_id(line.strip()) for line in result.stdout.splitlines() if line.strip()]
    ids = re.findall(r"(?m)^trace ([0-9a-f]{32})\s*$", result.stdout)
    if not ids:
        raise ValueError("command did not report a trace ID")
    return list(dict.fromkeys(map(validate_id, ids)))


def main():
    entry = Path(os.path.abspath(sys.argv[0]))
    parser = argparse.ArgumentParser(description=__doc__)
    group = entry.parent.name
    if group not in {"local", "cloud"}:
        parser.error("use local/run or cloud/run")
    local = group == "local"
    flows = sorted(LOCAL if local else (set(HTTP) | set(FIXTURE)) - LOCAL)
    if entry.name == "run":
        parser.add_argument("flow", nargs="?", choices=flows)
    else:
        parser.set_defaults(flow=entry.name)
    parser.add_argument("--list", action="store_true", help=f"list the {group} flows")
    parser.add_argument("--driver", help="fixture executable; writes one trace ID per stdout line")
    args = parser.parse_args()
    if args.list:
        print(*flows, sep="\n")
        return 0
    if args.flow not in flows:
        parser.error("choose a flow or use --list")
    encore = os.getenv("ENCORE_BIN", "encore")
    try:
        if args.driver:
            ids = run_command([str(Path(args.driver).resolve()), args.flow], bare=True)
        elif args.flow in FIXTURE:
            raise ValueError(f"requires {FIXTURE[args.flow]}; pass its executable with --driver")
        elif args.flow == "cron-local":
            ids = run_command([encore, "cron", "trigger", "reconcile-jobs"])
        elif args.flow == "system-test":
            ids = run_command([encore, "test", "--services", "trace-flows"])
        elif args.flow == "exec":
            ids = run_command([encore, "exec", "uv", "run", "--project", "jobs", "python", "system-tests/trace_exec.py", "query"])
        else:
            ids = http_probe(args.flow, local)
        if not ids:
            raise ValueError("driver did not return any trace IDs")
        for trace_id in ids:
            print(trace_url(trace_id, local))
        return 0
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"{args.flow}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
