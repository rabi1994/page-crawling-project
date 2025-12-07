import json
import logging
from datetime import datetime, timedelta
from typing import Iterable, Optional

import pika
from sqlalchemy import select
from sqlalchemy.orm import Session

from crawler import broker
from crawler.config import settings
from crawler.models import CrawlRequest, STATUS_ACCEPTED

logger = logging.getLogger(__name__)


def enqueue_crawl(crawl_id: str, url: str, run_id: Optional[str] = None) -> None:
    """Publish a crawl task to RabbitMQ."""
    connection = broker.build_connection()
    channel = connection.channel()
    broker.declare_queue(channel)
    payload = json.dumps({"url": url, "run_id": run_id or crawl_id, "crawl_id": crawl_id})
    channel.basic_publish(
        exchange="",
        routing_key=settings.crawl_queue,
        body=payload,
        properties=pika.BasicProperties(delivery_mode=2),
    )
    connection.close()


def schedule_due_requests(session: Session, now: datetime, limit: int = 25) -> Iterable[CrawlRequest]:
    """Return crawl requests that should be enqueued now."""
    due_requests = (
        session.execute(
            select(CrawlRequest)
            .where(
                CrawlRequest.is_active.is_(True),
                CrawlRequest.interval_seconds.is_not(None),
                CrawlRequest.interval_seconds > 0,
                CrawlRequest.next_run_at.is_not(None),
                CrawlRequest.next_run_at <= now,
            )
            .order_by(CrawlRequest.next_run_at.asc())
            .limit(limit)
        )
        .scalars()
        .all()
    )
    for req in due_requests:
        req.status = STATUS_ACCEPTED
        req.last_error = None
        req.next_run_at = now + timedelta(seconds=req.interval_seconds)
        req.updated_at = now
        yield req
