"""Aggregate the private readiness endpoints."""

import asyncio

import encore
import httpx
from encore import logs, pubsub, tracing
from encore.services import httpx as services


job_submitted = pubsub.Topic.named("job-submitted")


async def observe_submission(message: pubsub.Message[dict]) -> None:
    logs.info("job submission observed", job_id=message.data["id"], message_id=message.id)


submission_observer = pubsub.Subscription[dict](
    job_submitted, "observe-job", handler=observe_submission,
)


async def ready(client: httpx.AsyncClient) -> bool:
    async with client:
        try:
            return (await client.get("/healthz")).status_code == 204
        except httpx.RequestError:
            return False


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

    status = 404
    if scope["method"] == "GET" and scope["path"] == "/status":
        jobs = services.client("jobs", timeout=15.0)
        worker = services.client("worker", timeout=15.0)
        status = 204 if all(await asyncio.gather(ready(jobs), ready(worker))) else 503
    elif scope["method"] == "POST" and scope["path"] == "/webhooks/payment/remote":
        status = 200
    elif scope["method"] == "POST" and scope["path"] == "/webhooks/payment/local-check":
        with tracing.tracer_provider().get_tracer("demo.health").start_as_current_span("check worker"):
            status = 200 if await ready(services.client("worker", timeout=5.0)) else 503
    await send({"type": "http.response.start", "status": status, "headers": []})
    await send({"type": "http.response.body", "body": b""})


if __name__ == "__main__":
    encore.run(app)
