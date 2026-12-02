"""Job submission and completion confirmation over SQL and Pub/Sub."""

import base64
import json
import re
import uuid
from typing import Annotated, TypedDict

import encore
import httpx
from encore import EncoreError, Sensitive, cron, logs, metrics, pubsub, tracing
from encore.services import httpx as services
from encore.storage import postgres, redis

class JobSubmitted(TypedDict):
    id: str
    job_text: Annotated[str, Sensitive()]
    mode: str
    delay_ms: int
    log_count: int


class RedactionProbeItem(TypedDict):
    label: str
    token: Annotated[str, Sensitive()]


class RedactionProbeMessage(TypedDict):
    id: str
    items: list[RedactionProbeItem]


redaction_probe = pubsub.Topic[RedactionProbeMessage]("redaction-probe")
raw_probe = pubsub.Topic[bytes]("redaction-probe-raw")
PROBE_ITEMS: tuple[RedactionProbeItem, ...] = (
    {"label": "one", "token": "synthetic-message-one"},
    {"label": "two", "token": "synthetic-message-two"},
)


async def verify_redaction_probe(message: pubsub.Message[dict]):
    logs.info(
        "redaction probe delivered", probe_id=message.data["id"],
        intact=message.data["items"] == list(PROBE_ITEMS),
        attempt=message.delivery_attempt,
    )
    if message.data["id"].startswith("retry-") and message.delivery_attempt == 1:
        raise RuntimeError("synthetic retry")


async def verify_raw_probe(message: pubsub.Message[bytes]):
    probe_id, _, fixture = message.data.partition(b":")
    logs.info("raw probe delivered", probe_id=probe_id.decode("ascii"),
              intact=fixture == b"synthetic-raw-message")


raw_probe_subscription = pubsub.Subscription[bytes](
    raw_probe, "verify-redaction-probe-raw", handler=verify_raw_probe,
)


redaction_probe_subscription = pubsub.Subscription[dict](
    redaction_probe, "verify-redaction-probe", handler=verify_redaction_probe,
    min_backoff="1s", max_backoff="10s",
)


jobs = postgres.Database.named("jobs")
status_cache = redis.Database("job-status")
job_submitted = pubsub.Topic[JobSubmitted]("job-submitted")
job_completed = pubsub.Topic.named("job-completed")
reconcile = cron.Job(
    "reconcile-jobs", path="/internal/reconcile", title="Reconcile queued jobs", every="1h",
)
status_cache_hits = metrics.Counter("status_cache_hits")
status_cache_misses = metrics.Counter("status_cache_misses")
jobs_republished = metrics.Counter("jobs_republished")

ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
JOB_LIMIT = 30
JOB_WINDOW_SECONDS = 60


async def confirm_completion(message: pubsub.Message[dict]):
    result = message.data
    updated = await jobs.exec(
        """UPDATE jobs SET completion_confirmed = true
        WHERE id = $1 AND input_text = $2 AND word_count = $3
          AND status = 'completed' AND NOT completion_confirmed""",
        result["id"], result["job_text"], result["word_count"],
    )
    if updated.rows_affected:
        logs.info("completion confirmed", job_id=result["id"], message_id=message.id)


completion_subscription = pubsub.Subscription[dict](
    job_completed, "confirm-completion", handler=confirm_completion,
    min_backoff="1s", max_backoff="10s",
)


async def read_submission(receive, *, demo=False):
    body = bytearray()
    while True:
        chunk = await receive()
        if chunk["type"] != "http.request":
            raise ValueError("disconnected")
        body.extend(chunk.get("body", b""))
        if len(body) > 16384:
            raise ValueError("body too large")
        if not chunk.get("more_body", False):
            break
    submission = json.loads(body.decode("utf-8"))
    options = {"mode": "normal", "delay_ms": 0, "log_count": 3}
    allowed_fields = {"text", *options} if demo else {"text"}
    if not isinstance(submission, dict) or submission.keys() - allowed_fields:
        raise ValueError("invalid submission")
    text = submission.get("text")
    if not isinstance(text, str) or len(text.encode("utf-8")) > 4096 or "\x00" in text:
        raise ValueError("invalid text")
    job = {**options, **submission}
    if not (
        job["mode"] in ("normal", "slow", "retry-once")
        and type(job["delay_ms"]) is int and 0 <= job["delay_ms"] <= 500
        and type(job["log_count"]) is int and 3 <= job["log_count"] <= 250
    ):
        raise ValueError("invalid demo options")
    return job


async def reconcile_jobs():
    republished = 0
    for _ in range(16):
        async with jobs.begin() as tx:
            job = await tx.query(
                """SELECT id, input_text AS job_text, mode, delay_ms, log_count FROM jobs
                WHERE status = 'queued'
                  AND created_at <= now() - interval '5 minutes'
                  AND (last_republished_at IS NULL OR last_republished_at <= now() - interval '1 hour')
                ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED""",
            ).first()
            if job is None:
                break
            await job_submitted.publish(job)
            await tx.exec("UPDATE jobs SET last_republished_at = now() WHERE id = $1", job["id"])
        republished += 1
        jobs_republished.increment()
        logs.info("job republished", job_id=job["id"])
    return republished


async def get_job(job_id):
    key = f"job:v2:{job_id}"
    try:
        cached = await status_cache.string.get(key)
        if cached is not None:
            value = json.loads(cached)
            status_cache_hits.increment()
            return value
    except (EncoreError, ValueError):
        logs.warning("job status cache read failed", job_id=job_id)
    status_cache_misses.increment()

    row = await jobs.query(
        "SELECT id, status, word_count, completion_confirmed FROM jobs WHERE id = $1", job_id,
    ).first()
    if row is None:
        return None
    job = {"id": row["id"], "status": row["status"]}
    if row["status"] == "completed":
        job["result"] = {"word_count": row["word_count"]}
    if row["status"] == "completed" and row["completion_confirmed"]:
        try:
            await status_cache.string.set(key, json.dumps(job).encode(), ex=60)
        except EncoreError:
            logs.warning("job status cache write failed", job_id=job_id)
    return job


async def worker_ready() -> bool:
    try:
        with tracing.tracer_provider().get_tracer("demo.jobs").start_as_current_span("check worker"):
            async with services.client("worker", timeout=5.0) as worker:
                response = await worker.get("/healthz")
                response.raise_for_status()
                return response.status_code == 204
    except httpx.HTTPError:
        return False


async def handle(scope, receive):
    method, path = scope["method"], scope["path"]
    if method == "GET" and path == "/healthz":
        return 204, None
    if method == "POST" and path == "/internal/redaction/pubsub":
        probe_id = uuid.uuid4().hex
        mode = scope.get("query_string", b"")
        if mode == b"mode=batch":
            await redaction_probe.publish_batch([
                pubsub.BatchMessage({"id": f"{probe_id}-{i}", "items": list(PROBE_ITEMS)})
                for i in range(2)
            ])
        elif mode == b"mode=retry":
            probe_id = f"retry-{probe_id}"
            await redaction_probe.publish({"id": probe_id, "items": list(PROBE_ITEMS)})
        elif mode == b"mode=malformed":
            await redaction_probe.publish({"id": probe_id, "items": "synthetic-invalid-shape"})
        elif mode == b"mode=raw":
            await raw_probe.publish(probe_id.encode("ascii") + b":synthetic-raw-message")
        else:
            await redaction_probe.publish({"id": probe_id, "items": list(PROBE_ITEMS)})
        return 202, {"id": probe_id}
    if method == "POST" and path == "/internal/reconcile":
        return 200, {"republished": await reconcile_jobs()}

    if method == "POST" and path == "/internal/demo/database-error":
        async with jobs.begin() as tx:
            await tx.exec("SELECT 1 / 0")

    if method == "POST" and path == "/webhooks/payment":
        return 200, None
    if method == "POST" and path == "/webhooks/payment/remote-check":
        return (200, None) if await worker_ready() else (503, {"error": "worker unavailable"})
    if method == "POST" and path in ("/jobs", "/internal/demo/jobs", "/webhooks/payment/analysis"):
        if path == "/webhooks/payment/analysis":
            if not await worker_ready():
                return 503, {"error": "worker unavailable"}
            job = {"text": "synthetic webhook analysis", "mode": "normal", "delay_ms": 0, "log_count": 3}
        else:
            try:
                job = await read_submission(receive, demo=path == "/internal/demo/jobs")
            except ValueError:
                return 400, {"error": "invalid submission"}
        job_id = uuid.uuid4().hex
        admitted = await jobs.query(
            """WITH budget AS (
                UPDATE admission_budget
                SET remaining = CASE
                        WHEN window_started_at IS NULL
                            OR window_started_at <= statement_timestamp() - $7::integer * interval '1 second'
                        THEN $6::integer - 1 ELSE remaining - 1
                    END,
                    window_started_at = CASE
                        WHEN window_started_at IS NULL
                            OR window_started_at <= statement_timestamp() - $7::integer * interval '1 second'
                        THEN statement_timestamp() ELSE window_started_at
                    END
                WHERE id = 1 AND (remaining > 0 OR window_started_at IS NULL
                    OR window_started_at <= statement_timestamp() - $7::integer * interval '1 second')
                RETURNING id
            )
            INSERT INTO jobs (id, input_text, mode, delay_ms, log_count)
            SELECT $1, $2, $3, $4, $5 FROM budget RETURNING id""",
            job_id, job["text"], job["mode"], job["delay_ms"], job["log_count"],
            JOB_LIMIT, JOB_WINDOW_SECONDS,
        ).first()
        if admitted is None:
            return 429, {"error": "job rate limit exceeded"}
        await job_submitted.publish({
            "id": job_id, "job_text": job["text"], "mode": job["mode"],
            "delay_ms": job["delay_ms"], "log_count": job["log_count"],
        })
        logs.info("job queued", job_id=job_id, mode=job["mode"])
        return 202, {"id": job_id}
    if method == "GET" and path.startswith("/jobs/"):
        job_id = path.removeprefix("/jobs/")
        if not ID.fullmatch(job_id):
            return 400, {"error": "invalid id"}
        job = await get_job(job_id)
        if job is None:
            return 404, {"error": "job not found"}
        return 200, job
    return 404, {"error": "not found"}


REDACTION_FIXTURE = b'{"items":[{"label":"one","token":"synthetic-response-one"},{"label":"two","token":"synthetic-response-two"}]}'


def redaction_fixture(method: str, path: str) -> bytes | None:
    if method != "POST":
        return None
    if path == "/internal/redaction/fields" or path.startswith("/internal/redaction/whole/"):
        return REDACTION_FIXTURE
    if path == "/internal/redaction/malformed":
        return REDACTION_FIXTURE[:-1]
    return None


def grpc_web_fixture(content_type: bytes) -> bytes:
    message = b"\x0a\x13synthetic-grpc-body\x12\x02ok"
    trailers = b"grpc-status: 0\r\n"
    frames = b"\x00" + len(message).to_bytes(4, "big") + message
    frames += b"\x80" + len(trailers).to_bytes(4, "big") + trailers
    return base64.b64encode(frames) if content_type.startswith(b"application/grpc-web-text") else frames


async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        while True:
            event = await receive()
            if event["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif event["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
    if scope["type"] != "http":
        return
    method, path = scope["method"], scope["path"]
    headers = [(b"content-type", b"application/json"), (b"x-content-type-options", b"nosniff")]
    probe = redaction_fixture(method, path)
    if method == "POST" and path == "/redaction.probe.v1.Probe/RoundTrip":
        incoming = dict(scope["headers"]).get(b"content-type", b"")
        content_type = (b"application/grpc-web-text+proto" if incoming.startswith(b"application/grpc-web-text")
                        else b"application/grpc-web+proto")
        status, body = 200, grpc_web_fixture(content_type)
        headers[0] = (b"content-type", content_type)
    elif method == "POST" and path.startswith("/internal/redaction/params/"):
        status, body = 200, b"{}"
        headers.append((b"x-probe-secret", b"synthetic-response-header"))
    elif method == "GET" and path == "/internal/redaction/stream":
        status, body = 200, b"data: synthetic-stream\n\n"
        headers[0] = (b"content-type", b"text/event-stream")
    elif probe is not None:
        status, body = 200, probe
    else:
        try:
            status, value = await handle(scope, receive)
        except Exception:
            logs.exception("request failed")
            status, value = 500, {"error": "internal error"}
        body = b"" if value is None else json.dumps(value).encode("utf-8")
        if status == 429:
            headers.append((b"retry-after", str(JOB_WINDOW_SECONDS).encode("ascii")))
    await send({
        "type": "http.response.start", "status": status,
        "headers": headers,
    })
    await send({"type": "http.response.body", "body": body})


if __name__ == "__main__":
    encore.run(app)
