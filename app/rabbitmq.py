import json
from typing import Any

import pika

from app.settings import settings

EMAIL_SEND_ROUTING_KEY = "email.send"
EMAIL_RETRY_ROUTING_KEY = "email.send.retry"
EMAIL_DLQ_ROUTING_KEY = "email.send.dlq"

CHANNEL_CODES = ("email", "telegram")


def channel_queue_names(channel_code: str) -> dict[str, str]:
    return {
        "send": f"oms4.channel.{channel_code}.send",
        "retry": f"oms4.channel.{channel_code}.retry",
        "dlq": f"oms4.channel.{channel_code}.dlq",
    }


def channel_routing_keys(channel_code: str) -> dict[str, str]:
    return {
        "send": f"channel.{channel_code}.send",
        "retry": f"channel.{channel_code}.retry",
        "dlq": f"channel.{channel_code}.dlq",
    }


def declare_channel_topology(channel: pika.channel.Channel, channel_code: str) -> None:
    queues = channel_queue_names(channel_code)
    keys = channel_routing_keys(channel_code)
    channel.exchange_declare(exchange=settings.rabbitmq_exchange, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=settings.rabbitmq_dlx_exchange, exchange_type="direct", durable=True)
    channel.queue_declare(queue=queues["send"], durable=True)
    channel.queue_bind(
        queue=queues["send"],
        exchange=settings.rabbitmq_exchange,
        routing_key=keys["send"],
    )
    channel.queue_declare(
        queue=queues["retry"],
        durable=True,
        arguments={
            "x-dead-letter-exchange": settings.rabbitmq_exchange,
            "x-dead-letter-routing-key": keys["send"],
        },
    )
    channel.queue_bind(
        queue=queues["retry"],
        exchange=settings.rabbitmq_exchange,
        routing_key=keys["retry"],
    )
    channel.queue_declare(queue=queues["dlq"], durable=True)
    channel.queue_bind(
        queue=queues["dlq"],
        exchange=settings.rabbitmq_dlx_exchange,
        routing_key=keys["dlq"],
    )


def publish_channel_command(
    channel_code: str,
    command: dict[str, Any],
    *,
    retry_count: int = 0,
    delay_ms: int | None = None,
    dlq: bool = False,
) -> None:
    keys = channel_routing_keys(channel_code)
    with create_connection() as connection:
        channel = connection.channel()
        declare_channel_topology(channel, channel_code)
        if dlq:
            exchange = settings.rabbitmq_dlx_exchange
            routing_key = keys["dlq"]
            properties = pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                headers={"retry_count": retry_count},
            )
        elif delay_ms and delay_ms > 0:
            exchange = settings.rabbitmq_exchange
            routing_key = keys["retry"]
            properties = pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                expiration=str(int(delay_ms)),
                headers={"retry_count": retry_count},
            )
        else:
            exchange = settings.rabbitmq_exchange
            routing_key = keys["send"]
            properties = pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                headers={"retry_count": retry_count},
            )
        channel.basic_publish(
            exchange=exchange,
            routing_key=routing_key,
            body=json.dumps(command, default=str).encode("utf-8"),
            properties=properties,
        )


def create_connection() -> pika.BlockingConnection:
    return pika.BlockingConnection(pika.URLParameters(settings.rabbitmq_url))


def declare_email_topology(channel: pika.channel.Channel) -> None:
    channel.exchange_declare(exchange=settings.rabbitmq_exchange, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=settings.rabbitmq_dlx_exchange, exchange_type="direct", durable=True)
    channel.queue_declare(queue=settings.email_send_queue, durable=True)
    channel.queue_bind(queue=settings.email_send_queue, exchange=settings.rabbitmq_exchange, routing_key=EMAIL_SEND_ROUTING_KEY)

    channel.queue_declare(
        queue=settings.email_retry_queue,
        durable=True,
        arguments={
            "x-message-ttl": settings.email_retry_delay_ms,
            "x-dead-letter-exchange": settings.rabbitmq_exchange,
            "x-dead-letter-routing-key": EMAIL_SEND_ROUTING_KEY,
        },
    )
    channel.queue_bind(queue=settings.email_retry_queue, exchange=settings.rabbitmq_exchange, routing_key=EMAIL_RETRY_ROUTING_KEY)

    channel.queue_declare(queue=settings.email_dlq_queue, durable=True)
    channel.queue_bind(queue=settings.email_dlq_queue, exchange=settings.rabbitmq_dlx_exchange, routing_key=EMAIL_DLQ_ROUTING_KEY)


def enqueue_email_command(command: dict[str, Any]) -> None:
    with create_connection() as connection:
        channel = connection.channel()
        declare_email_topology(channel)
        channel.basic_publish(
            exchange=settings.rabbitmq_exchange,
            routing_key=EMAIL_SEND_ROUTING_KEY,
            body=json.dumps(command, default=str).encode("utf-8"),
            properties=pika.BasicProperties(content_type="application/json", delivery_mode=2, headers={"retry_count": 0}),
        )
