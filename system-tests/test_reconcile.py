"""Exercise a private endpoint through the system-test run proxy."""

import asyncio

from encore import tracing
from encore.services import httpx as services


def test_reconcile():
    async def verify():
        with tracing.tracer_provider().get_tracer("demo.system-tests").start_as_current_span(
            "verify reconciliation",
        ) as span:
            async with services.client("jobs", timeout=30.0) as jobs:
                response = await jobs.post("/internal/reconcile")
            assert response.status_code == 200
            assert 0 <= response.json()["republished"] <= 16
        print(f"trace {span.get_span_context().trace_id:032x}")

    asyncio.run(verify())
