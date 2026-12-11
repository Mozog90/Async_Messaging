"""RabbitMQ consumer. Manual ACK, bounded retry, DLQ, and idempotent simulation."""

import json
import os
import time
import redis

from .broker import MAIN, RETRY, connect, persistent_message, prepare
from .logic import next_action, retry_allowed, timestamp


def log(event: str, **fields):
    print(json.dumps({"event": event, "time": timestamp(), **fields}), flush=True)


def process(channel, delivery, properties, body, r):
    tag = delivery.delivery_tag
    try:
        job = json.loads(body)
        job_id = job["id"]
        task = job["task"]
        mode = job.get("failure_mode", "none")
        if not isinstance(job_id, str) or not isinstance(task, str) or mode not in ("none", "once", "always"):
            raise ValueError("invalid payload")
    except (ValueError, TypeError, KeyError, json.JSONDecodeError):
        log("bad_message_dead_lettered")
        channel.basic_nack(delivery_tag=tag, requeue=False)
        return

    key = f"job:{job_id}"
    prior_attempts = int((properties.headers or {}).get("attempt", 0))
    try:
        state = r.hgetall(key)
        if not state:
            # Status was lost: do not process an untracked task.
            log("missing_status_dead_lettered", job_id=job_id)
            channel.basic_nack(delivery_tag=tag, requeue=False)
            return
        if state["status"] == "completed":
            log("duplicate_skipped_ack", job_id=job_id)
            channel.basic_ack(delivery_tag=tag)
            return
        r.hset(key, mapping={"status": "processing", "attempts": str(prior_attempts + 1),
                             "updated_at": timestamp(), "error": ""})
        log("processing", job_id=job_id, attempt=prior_attempts + 1)
        time.sleep(3)  # Slow work never runs inside the HTTP request handler.
        if next_action(mode, prior_attempts) == "fail":
            raise RuntimeError("intentional demo processing failure")
        # An idempotent simulated side effect: the same job ID receives the same result.
        r.hset(key, mapping={"status": "completed", "result": f"Processed: {task}",
                             "error": "", "updated_at": timestamp()})
        channel.basic_ack(delivery_tag=tag)
        log("completed_ack", job_id=job_id)
    except redis.RedisError as error:
        log("status_store_error_nack_requeue", job_id=job_id, reason=str(error)[:120])
        time.sleep(1)
        channel.basic_nack(delivery_tag=tag, requeue=True)
    except Exception as error:
        log("processing_failed", job_id=job_id, attempt=prior_attempts + 1, reason=str(error)[:120])
        if retry_allowed(prior_attempts):
            try:
                # Confirm publish to retry queue BEFORE ACKing the original delivery.
                confirmed = channel.basic_publish(
                    exchange="", routing_key=RETRY, body=body,
                    properties=persistent_message(job_id, prior_attempts + 1), mandatory=True,
                )
                if not confirmed:
                    raise RuntimeError("retry publish not confirmed")
                r.hset(key, mapping={"status": "queued", "error": "retry scheduled",
                                     "updated_at": timestamp()})
                channel.basic_ack(delivery_tag=tag)
                log("retry_queued_ack", job_id=job_id)
            except Exception as retry_error:
                log("retry_publish_failed_nack_requeue", job_id=job_id, reason=str(retry_error)[:120])
                channel.basic_nack(delivery_tag=tag, requeue=True)
        else:
            # Main queue automatically dead-letters this NACK into jobs.dead.
            try:
                r.hset(key, mapping={"status": "failed", "error": str(error)[:200],
                                     "updated_at": timestamp()})
                channel.basic_nack(delivery_tag=tag, requeue=False)
                log("failed_dead_lettered", job_id=job_id)
            except redis.RedisError:
                channel.basic_nack(delivery_tag=tag, requeue=True)


def main():
    r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://redis:6379/0"),
                             decode_responses=True, socket_connect_timeout=3, socket_timeout=3)
    while True:
        try:
            conn = connect()
            channel = conn.channel()
            prepare(channel)
            channel.confirm_delivery()
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=MAIN, auto_ack=False,
                                  on_message_callback=lambda ch, delivery, props, body:
                                  process(ch, delivery, props, body, r))
            log("worker_ready")
            channel.start_consuming()
        except KeyboardInterrupt:
            log("worker_stopping")
            return
        except Exception as error:
            log("worker_reconnecting", reason=str(error)[:160])
            time.sleep(3)


if __name__ == "__main__":
    main()
