import logging
import time

import pika

from crawler.config import settings

logger = logging.getLogger(__name__)

def build_connection() -> pika.BlockingConnection:
    """Build a RabbitMQ connection with simple retry/backoff."""
    credentials = pika.PlainCredentials(settings.rabbit_user, settings.rabbit_password)
    params = pika.ConnectionParameters(
        host=settings.rabbit_host,
        port=settings.rabbit_port,
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=300,
    )
    attempts = 0
    while True:
        attempts += 1
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:  # noqa: BLE001
            if attempts >= 5:
                logger.error("Failed to connect to RabbitMQ after %s attempts: %s", attempts, exc)
                raise
            backoff = min(2 ** attempts, 10)
            logger.warning("RabbitMQ connection failed (attempt %s): %s; retrying in %ss", attempts, exc, backoff)
            time.sleep(backoff)


def declare_queue(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.queue_declare(queue=settings.crawl_queue, durable=True)
