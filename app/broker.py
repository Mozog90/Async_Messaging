"""RabbitMQ connection and durable queue topology used by both processes."""

import os
import pika

MAIN = "jobs"
RETRY = "jobs.retry"
DLQ = "jobs.dead"


def connect():
    credentials = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "demo"),
        os.getenv("RABBITMQ_PASSWORD", "demo-pass"),
    )
    parameters = pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=15,
        socket_timeout=5,
    )
    return pika.BlockingConnection(parameters)


def prepare(channel):
    # Durable main jobs; explicit NACK without requeue sends poison messages to the DLQ.
    channel.queue_declare(queue=DLQ, durable=True)
    channel.queue_declare(
        queue=MAIN,
        durable=True,
        arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DLQ},
    )
    # A failed job sits here briefly before automatically returning to MAIN.
    channel.queue_declare(
        queue=RETRY,
        durable=True,
        arguments={
            "x-message-ttl": 1500,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": MAIN,
        },
    )


def persistent_message(job_id: str, attempt: int = 0):
    return pika.BasicProperties(
        content_type="application/json",
        message_id=job_id,
        delivery_mode=pika.DeliveryMode.Persistent,
        headers={"attempt": attempt},
    )
