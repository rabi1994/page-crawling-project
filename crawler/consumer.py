import hashlib
import json
import logging
import re
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import pika
import requests
from bs4 import BeautifulSoup

from crawler import broker, cache
from crawler.config import settings
from crawler.db import get_session, init_db
from crawler.metrics import LAST_SUCCESS_TS, TASKS_TOTAL, TASK_DURATION, start_metrics_server
from crawler.models import (
    Base,
    CrawlRequest,
    CrawlResult,
    STATUS_COMPLETE,
    STATUS_ERROR,
    STATUS_RUNNING,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _parse_payload(body: bytes) -> Dict[str, Any]:
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        return {}


def _sanitize_slug(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "-", raw.strip().lower())
    cleaned = cleaned.strip("-")
    return cleaned or "site"


def _save_html(url: str, crawl_id: Optional[str], content: str) -> str:
    """Persist HTML under a per-site folder with a readable timestamped filename."""
    parsed = urlparse(url)
    host = parsed.netloc or parsed.path or "site"
    safe_host = _sanitize_slug(host)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    base_dir = Path(settings.html_storage_path) / safe_host
    base_dir.mkdir(parents=True, exist_ok=True)

    suffix = f"-{crawl_id[:8]}" if crawl_id else ""
    filename = f"{safe_host}{suffix}-{timestamp}.html"
    path = base_dir / filename
    path.write_text(content, encoding="utf-8")
    return str(path)


def _fetch_page(url: str, max_attempts: int = 3) -> Dict[str, Any]:
    """Fetch a page with basic retry/backoff."""
    headers = {"User-Agent": settings.user_agent}
    backoff = 1
    last_exc: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = requests.get(url, headers=headers, timeout=settings.request_timeout)
            response.raise_for_status()
            content = response.text
            soup = BeautifulSoup(content, "html.parser")
            title = soup.title.string.strip() if soup.title and soup.title.string else None
            return {
                "status_code": response.status_code,
                "title": title,
                "content_length": len(content),
                "content": content,
            }
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            logger.warning("Fetch attempt %s failed for %s: %s", attempt, url, exc)
            if attempt < max_attempts:
                time.sleep(backoff)
                backoff *= 2
    raise last_exc or RuntimeError("Fetch failed")


def handle_message(channel: pika.adapters.blocking_connection.BlockingChannel, method, _properties, body: bytes) -> None:
    payload = _parse_payload(body)
    url = payload.get("url")
    crawl_id: Optional[str] = payload.get("crawl_id") or payload.get("run_id")
    run_id = payload.get("run_id") or crawl_id
    if not url:
        logger.warning("Skipping message without url: %s", body)
        channel.basic_ack(delivery_tag=method.delivery_tag)
        return

    started_at = time.perf_counter()
    status_label = "error"
    duration_ms = None
    error_msg = None
    html_path: Optional[str] = None
    existing_hash: Optional[str] = None

    result_data: Dict[str, Any] = {
        "crawl_id": crawl_id,
        "run_id": run_id,
        "url": url,
        "status_code": None,
        "title": None,
        "content_length": None,
        "duration_ms": None,
        "error": None,
        "html_path": None,
    }

    with get_session() as session:
        request_obj: Optional[CrawlRequest] = session.get(CrawlRequest, crawl_id) if crawl_id else None
        if request_obj:
            request_obj.status = STATUS_RUNNING
            request_obj.last_run_at = datetime.now(timezone.utc)
            existing_hash = request_obj.last_content_hash
            session.commit()

    content_hash = None
    change_detected = True

    try:
        fetched = _fetch_page(url)
        duration_ms = (time.perf_counter() - started_at) * 1000
        content_hash = hashlib.sha256(fetched["content"].encode("utf-8", errors="ignore")).hexdigest()
        if existing_hash and existing_hash == content_hash:
            change_detected = False
        else:
            html_path = _save_html(url, crawl_id or run_id, fetched["content"])
        result_data.update(
            {
                "status_code": fetched["status_code"],
                "title": fetched["title"],
                "content_length": fetched["content_length"],
                "duration_ms": duration_ms,
                "html_path": html_path,
                "change_detected": change_detected,
            }
        )
        status_label = "success"
        LAST_SUCCESS_TS.set_to_current_time()
        logger.info("Fetched %s status=%s duration_ms=%.2f", url, fetched["status_code"], duration_ms)
    except Exception as exc:  # noqa: BLE001
        duration_ms = (time.perf_counter() - started_at) * 1000
        error_msg = str(exc)
        result_data["error"] = error_msg
        logger.error("Failed to fetch %s error=%s", url, error_msg)

    TASK_DURATION.observe(duration_ms / 1000 if duration_ms else 0)
    TASKS_TOTAL.labels(status=status_label).inc()

    with get_session() as session:
        crawl_result = CrawlResult(**result_data)
        session.add(crawl_result)
        if crawl_id:
            request_obj = session.get(CrawlRequest, crawl_id)
            if request_obj:
                if status_label == "success":
                    request_obj.status = STATUS_COMPLETE
                    request_obj.location_path = html_path if change_detected else request_obj.location_path
                    request_obj.last_error = None
                    if content_hash:
                        request_obj.last_content_hash = content_hash
                    if change_detected:
                        request_obj.last_change_at = datetime.now(timezone.utc)
                else:
                    request_obj.status = STATUS_ERROR
                    request_obj.last_error = error_msg
                request_obj.updated_at = datetime.now(timezone.utc)
        session.commit()

    cache.invalidate_prefix("cache:")
    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    init_db(Base.metadata)
    start_metrics_server(settings.metrics_port)

    connection = broker.build_connection()
    channel = connection.channel()
    broker.declare_queue(channel)
    channel.basic_qos(prefetch_count=5)
    channel.basic_consume(queue=settings.crawl_queue, on_message_callback=handle_message)

    def _signal_handler(sig, frame):
        logger.info("Shutting down on signal %s", sig)
        channel.stop_consuming()
        connection.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    logger.info("Worker listening on queue '%s'", settings.crawl_queue)
    channel.start_consuming()


if __name__ == "__main__":
    main()
