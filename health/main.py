"""Aggregate the private readiness endpoints."""

import asyncio

import encore
import httpx
from encore.services import httpx as services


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
    if scope["method"] == "GET" and scope["path"] == "/healthz":
        jobs = services.client("jobs", timeout=15.0)
        worker = services.client("worker", timeout=15.0)
        status = 204 if all(await asyncio.gather(ready(jobs), ready(worker))) else 503
    await send({"type": "http.response.start", "status": status, "headers": []})
    await send({"type": "http.response.body", "body": b""})


if __name__ == "__main__":
    encore.run(app)
