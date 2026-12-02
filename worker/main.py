"""Text analysis worker with a private readiness endpoint."""

from typing import Annotated, TypedDict

import encore
from encore import EncoreError, Sensitive, logs, metrics, pubsub, tracing
from encore.storage import postgres


class JobCompleted(TypedDict):
    id: str
    job_text: Annotated[str, Sensitive()]
    word_count: int


jobs = postgres.Database("jobs", migrations="./migrations")
job_completed = pubsub.Topic[JobCompleted]("job-completed")
job_submitted = pubsub.Topic.named("job-submitted")
job_attempts = metrics.Counter("job_attempts")
job_retries = metrics.Counter("job_retries")
analysis_word_count = metrics.Histogram(
    "analysis_word_count",
    unit="{word}",
    description="Words per completed text analysis.",
    buckets=[0, 10, 25, 50, 100, 250, 500, 1000],
)


async def process_job(message: pubsub.Message[dict]):
    data = message.data
    job_id = data["id"]
    with tracing.span("process_job", attributes={
        "job.id": job_id, "test.flag": False, "test.zero": 0,
        "test.empty": "", "test.int64": 9007199254740993,
    }) as span:
        # Commit the attempt before a deliberate retry can fail the delivery.
        async with jobs.begin() as tx:
            job = await tx.query(
                "SELECT * FROM jobs WHERE id = $1 AND input_text = $2 FOR UPDATE",
                job_id, data["job_text"],
            ).one()
            if job["status"] != "completed":
                job = await tx.query(
                    """UPDATE jobs SET attempts = attempts + 1, status = 'processing'
                    WHERE id = $1 RETURNING *""", job_id,
                ).one()
        span.set_attribute("job.attempt", job["attempts"])
        if job["status"] != "completed":
            job_attempts.increment()
            if job["mode"] == "retry-once" and job["attempts"] == 1:
                job_retries.increment()
                logs.warning("retrying job", job_id=job_id, attempt=job["attempts"], message_id=message.id)
                raise RuntimeError("retry-once first delivery")
            completed = False
            async with jobs.begin() as tx:
                job = await tx.query("SELECT * FROM jobs WHERE id = $1 FOR UPDATE", job_id).one()
                if job["status"] != "completed":
                    if job["mode"] == "slow":
                        await tx.exec("SELECT pg_sleep($1::double precision / 1000.0)", job["delay_ms"])
                    for index in range(job["log_count"]):
                        logs.info(
                            "processing job", job_id=job_id, mode=job["mode"],
                            attempt=job["attempts"], step=index + 1, total=job["log_count"],
                            message_id=message.id,
                        )
                    job = await tx.query(
                        """UPDATE jobs SET status = 'completed', word_count = count_words(input_text)
                        WHERE id = $1 RETURNING *""", job_id,
                    ).one()
                    completed = True
            if completed:
                analysis_word_count.record(job["word_count"])
        # Redelivered jobs republish until the API confirms completion.
        if not job["completion_confirmed"]:
            await job_completed.publish({
                "id": job_id, "job_text": job["input_text"], "word_count": job["word_count"],
            })
        logs.info("job completed", job_id=job_id, attempt=job["attempts"])


job_subscription = pubsub.Subscription[dict](
    job_submitted, "process-job", handler=process_job, worker="analysis",
    max_attempts=6, min_backoff="1s", max_backoff="10s",
)


async def health(scope, receive, send):
    """Check database readiness on the private health endpoint."""
    if scope["type"] == "lifespan":
        while True:
            event = await receive()
            if event["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif event["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
    if scope["type"] == "http":
        status = 404
        if scope["path"] == "/healthz" and scope["method"] == "GET":
            try:
                await jobs.query("SELECT 1").one()
            except EncoreError:
                status = 503
            else:
                status = 204
        await send({"type": "http.response.start", "status": status, "headers": []})
        await send({"type": "http.response.body", "body": b""})


if __name__ == "__main__":
    encore.run(health)
