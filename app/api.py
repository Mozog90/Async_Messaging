"""Synchronous HTTP ingress. It publishes jobs but never performs the slow work."""

import json
import uuid
from pathlib import Path

from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, field_validator
from typing import Literal
import redis
import os

from .broker import MAIN, connect, prepare, persistent_message
from .logic import initial_record, public_job

app = FastAPI(title="AD371 Async Jobs")


def store():
    return redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"), decode_responses=True,
                                socket_connect_timeout=3, socket_timeout=3)


class JobRequest(BaseModel):
    task: str = Field(min_length=1, max_length=120)
    failure_mode: Literal["none", "once", "always"] = "none"

    @field_validator("task")
    @classmethod
    def nonblank_task(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("task must not be blank")
        return value


@app.get("/", include_in_schema=False)
def home():
    return FileResponse(Path(__file__).parent / "index.html")


@app.get("/healthz")
def health():
    try:
        store().ping()
        return {"status": "healthy"}
    except redis.RedisError:
        raise HTTPException(status_code=503, detail="status store unavailable")


@app.post("/api/jobs", status_code=202)
def submit(payload: JobRequest, response: Response):
    job_id = str(uuid.uuid4())
    job_key = f"job:{job_id}"
    r = store()
    try:
        r.hset(job_key, mapping=initial_record(job_id, payload.task.strip()))
        connection = connect()
        try:
            channel = connection.channel()
            prepare(channel)
            channel.confirm_delivery()  # Verify the broker accepted a persistent message.
            published = channel.basic_publish(
                exchange="",
                routing_key=MAIN,
                body=json.dumps({"id": job_id, "task": payload.task.strip(),
                                 "failure_mode": payload.failure_mode}).encode(),
                properties=persistent_message(job_id),
                mandatory=True,
            )
            if not published:
                raise RuntimeError("RabbitMQ did not confirm the publish")
        finally:
            connection.close()
    except Exception as error:
        # Not atomic with RabbitMQ; an ambiguous publish failure needs production-grade
        # idempotency/outbox handling. Do not falsely claim exactly-once delivery.
        try:
            r.hset(job_key, mapping={"status": "enqueue_failed", "error": str(error)[:200]})
        except redis.RedisError:
            pass
        raise HTTPException(status_code=503, detail="queue or status store unavailable")

    response.headers["Location"] = f"/api/jobs/{job_id}"
    return {"id": job_id, "status": "queued", "status_url": f"/api/jobs/{job_id}"}


@app.get("/api/jobs/{job_id}")
def status(job_id: uuid.UUID):
    try:
        value = store().hgetall(f"job:{job_id}")
    except redis.RedisError:
        raise HTTPException(status_code=503, detail="status store unavailable")
    if not value:
        raise HTTPException(status_code=404, detail="unknown job")
    return public_job(value)
