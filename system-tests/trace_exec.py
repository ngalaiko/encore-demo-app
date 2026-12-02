"""Run with encore exec to query jobs or publish a standalone probe."""

import argparse
import asyncio
import uuid

from encore import pubsub, shutdown, tracing
from encore.storage import postgres



jobs = postgres.Database.named("jobs")
probe = pubsub.Topic.named("redaction-probe")


async def run(action: str) -> None:
    try:
        if action == "query":
            with tracing.tracer_provider().get_tracer("demo.exec").start_as_current_span("count jobs") as span:
                row = await jobs.query("SELECT count(*) AS total FROM jobs").one()
            print(row["total"])
            print(f"trace {span.get_span_context().trace_id:032x}")
        else:
            probe_id = uuid.uuid4().hex
            await probe.publish({
                "id": probe_id,
                "items": [
                    {"label": "one", "token": "synthetic-message-one"},
                    {"label": "two", "token": "synthetic-message-two"},
                ],
            })
            print(probe_id)
    finally:
        shutdown.begin()
        await shutdown.completed()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("query", "publish"))
    asyncio.run(run(parser.parse_args().action))
