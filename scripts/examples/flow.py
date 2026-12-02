#!/usr/bin/env python3
"""Trigger a demo trace and print its URL."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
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


@dataclass(frozen=True)
class Request:
    gateway: str
    path: str
    status: int
    body: dict[str, str] | None = None


@dataclass(frozen=True)
class Flow:
    summary: str
    request: Request | None = None
    command: tuple[str, ...] = ()
    fixture: str = ""


API_WEBHOOK = Request("api", WEBHOOK, 200)
REMOTE_WORKER_CHECK = Request("api", WEBHOOK + "/remote-check", 200)


LOCAL = {
    "daemon-public-webhook": Flow(
        "POST the synthetic payment webhook through the local daemon and Python gateway.",
        request=API_WEBHOOK,
    ),
    "daemon-service-to-service-call": Flow(
        "Trigger jobs → worker GET /healthz through the local run proxy.",
        request=REMOTE_WORKER_CHECK,
    ),
    "workspace-call-private-endpoint": Flow(
        "Invoke the private reconciliation endpoint from the workspace request editor.",
        fixture="a workspace request-editor driver",
    ),
    "trigger-cron-manually": Flow(
        "Manually trigger the local reconcile-jobs cron; local Encore does not schedule it.",
        command=("cron", "trigger", "reconcile-jobs"),
    ),
    "exec-query-database": Flow(
        "Run a one-off SELECT count(*) against the local jobs database.",
        command=(
            "exec", "uv", "run", "--project", "jobs", "python", "system-tests/trace_exec.py", "query",
        ),
    ),
    "system-test-call-private-endpoint": Flow(
        "Run the system test that calls private reconciliation through the daemon.",
        command=("test", "--services", "trace-flows"),
    ),
    "publish-without-request": Flow(
        "Publish a synthetic probe without an incoming HTTP request and locate its producer trace.",
        fixture="a standalone SDK publish and producer-trace lookup driver",
    ),
}
CLOUD = {
    "public-webhook-same-container": Flow(
        "POST through stock to jobs; stock and jobs must share a container.",
        request=Request("stock", WEBHOOK, 200),
    ),
    "public-webhook-cross-container": Flow(
        "POST through stock to health in the processing container.",
        request=Request("stock", WEBHOOK + "/remote", 200),
    ),
    "service-to-service-same-container": Flow(
        "Trigger health → worker GET /healthz within the processing container.",
        request=Request("api", WEBHOOK + "/local-check", 200),
    ),
    "service-to-service-cross-container": Flow(
        "Trigger jobs → worker GET /healthz from the edge container to processing.",
        request=REMOTE_WORKER_CHECK,
    ),
    "custom-gateway-webhook": Flow(
        "POST through Python gateway middleware to the jobs webhook; no job is created.",
        request=API_WEBHOOK,
    ),
    "gateway-relay-cross-container": Flow(
        "POST to an ingress that relays requests to stock on another supervisor.",
        request=Request("relay", WEBHOOK, 200),
    ),
    "platform-cron-direct": Flow(
        "Trigger reconciliation as an authenticated platform cron invocation.",
        fixture="an authenticated platform cron driver",
    ),
    "platform-cron-via-relay": Flow(
        "Trigger platform cron through a supervisor that does not host jobs.",
        fixture="a platform cron relay driver",
    ),
    "platform-call-private-endpoint": Flow(
        "Call the private reconciliation endpoint as the platform, without cron metadata.",
        fixture="an authenticated platform call driver",
    ),
    "publish-from-http-request": Flow(
        "POST synthetic text to /jobs and return the request trace containing the job-submitted publish.",
        request=Request("api", "/jobs", 202, {"text": "synthetic trace example"}),
    ),
    "pubsub-push-to-worker": Flow(
        "Capture the broker HTTP receipt, supervisor handoff, and Worker consumer trace.",
        fixture="a push-configured subscription and trace lookup driver",
    ),
    "pubsub-pull-by-worker": Flow(
        "Capture a consumer-rooted trace for a Worker pulling job-submitted from the broker.",
        fixture="a pull-configured subscription and trace lookup driver",
    ),
    "retry-failed-pubsub-delivery": Flow(
        "Submit a retry-once job and capture its failed delivery and redelivery.",
        fixture="a private job submission and redelivery driver",
    ),
    "pubsub-fan-out-to-two-subscribers": Flow(
        "Capture process-job and observe-job consuming the same job-submitted message.",
        fixture="a fan-out delivery trace lookup driver",
    ),
    "pubsub-batch-publish": Flow(
        "Publish two synthetic redaction probes in one SDK operation.",
        fixture="a private batch publish driver",
    ),
    "deliver-message-without-producer-context": Flow(
        "Publish directly to the broker and capture a delivery without a producer trace link.",
        fixture="a broker-native publish and delivery trace lookup driver",
    ),
    "webhook-service-call-and-publish": Flow(
        "POST through stock, check worker over private HTTP, and publish a synthetic job.",
        request=Request("stock", WEBHOOK + "/analysis", 202),
    ),
    "reject-unmatched-gateway-route": Flow(
        "POST an absent route on a known gateway; expect HTTP 404 without a forward.",
        request=Request("api", "/not-a-route", 404),
    ),
    "reject-unknown-gateway-host": Flow(
        "Capture a supervisor rejecting a request for an unknown gateway host.",
        fixture="an isolated ingress that forwards an unmapped Host to Encore",
    ),
    "reject-unauthenticated-service-call": Flow(
        "Capture rejection of unauthenticated service dispatch at an isolated supervisor.",
        fixture="an isolated supervisor dispatch fixture",
    ),
    "retry-after-forward-connection-failure": Flow(
        "Capture a failed forwarding attempt followed by a successful retry.",
        fixture="an isolated deployment with controlled backend availability and forwarding retry support",
    ),
}

TRACE = re.compile(r"[0-9a-f]{32}")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def trace_url(trace_id, local, started, finished):
    template = os.getenv("TRACE_URL_TEMPLATE")
    if template:
        return template.replace("{trace_id}", trace_id)
    if local:
        base = os.getenv("TRACE_DASHBOARD_URL", "http://localhost:9400").rstrip("/")
        return f"{base}/{APP}/envs/local/traces/{trace_id}"

    env = urllib.parse.quote(os.getenv("TRACE_ENV", "staging"), safe="")
    padding = timedelta(minutes=5)
    query = urllib.parse.urlencode({
        "start": (started - padding).isoformat(timespec="seconds"),
        "end": (finished + padding).isoformat(timespec="seconds"),
    })
    return f"https://app.encore.dev/{APP}/envs/{env}/traces/otlp/{trace_id}?{query}"


def validate_id(value):
    if not TRACE.fullmatch(value) or value == "0" * 32:
        raise ValueError(f"missing or invalid trace ID: {value!r}")
    return value


def http_probe(probe, local):
    gateway, path, expected = probe.gateway, probe.path, probe.status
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
    body = json.dumps(probe.body).encode() if probe.body is not None else None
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
    flows = LOCAL if local else CLOUD
    parser.add_argument("flow", nargs="?", metavar="FLOW", help="flow name; see --list")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--list", action="store_true", help=f"list the {group} flows")
    mode.add_argument("--describe", action="store_true", help="describe FLOW without running it")
    mode.add_argument("--driver", help="fixture executable; writes one trace ID per stdout line")
    args = parser.parse_args()
    if args.list:
        width = max(map(len, flows))
        for name, flow in flows.items():
            label = " [driver required]" if flow.fixture else ""
            print(f"{name:<{width}}  {flow.summary}{label}")
        return 0
    if args.flow not in flows:
        parser.error("choose a flow from this target's --list")
    flow = flows[args.flow]
    if args.describe:
        print(flow.summary)
        if flow.fixture:
            print(f"Requires --driver with {flow.fixture}.")
        return 0
    started = datetime.now(timezone.utc)
    try:
        if args.driver:
            ids = run_command([str(Path(args.driver).resolve()), args.flow], bare=True)
        elif flow.fixture:
            raise ValueError(f"requires {flow.fixture}; pass its executable with --driver")
        elif flow.request is not None:
            ids = http_probe(flow.request, local)
        else:
            encore = os.getenv("ENCORE_BIN", "encore")
            ids = run_command([encore, *flow.command])
        if not ids:
            raise ValueError("driver did not return any trace IDs")
        finished = datetime.now(timezone.utc)
        for trace_id in ids:
            print(trace_url(trace_id, local, started, finished))
        return 0
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"{args.flow}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
