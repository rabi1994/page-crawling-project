import argparse
import json
import logging
from pathlib import Path
from typing import List, Sequence
from uuid import uuid4

import pika

from crawler import broker
from crawler.config import settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _load_urls(urls: Sequence[str], file_path: Path | None) -> List[str]:
    collected: List[str] = list(urls)
    if file_path:
        with file_path.open() as handle:
            collected.extend([line.strip() for line in handle.readlines()])
    return [url for url in collected if url]


def publish(urls: List[str], run_id: str) -> None:
    if not urls:
        logger.warning("No URLs provided; nothing to publish.")
        return

    connection = broker.build_connection()
    channel = connection.channel()
    broker.declare_queue(channel)

    for url in urls:
        crawl_id = str(uuid4())
        payload = json.dumps({"url": url, "run_id": run_id, "crawl_id": crawl_id})
        channel.basic_publish(
            exchange="",
            routing_key=settings.crawl_queue,
            body=payload,
            properties=pika.BasicProperties(delivery_mode=2),
        )
        logger.info("Published task url=%s run_id=%s crawl_id=%s", url, run_id, crawl_id)

    connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish crawl tasks to RabbitMQ.")
    parser.add_argument("--url", nargs="*", default=[], help="One or more URLs to crawl.")
    parser.add_argument("--file", type=Path, help="File with one URL per line.")
    parser.add_argument("--run-id", default="run", help="Identifier for this batch/run.")
    args = parser.parse_args()

    urls = _load_urls(args.url, args.file)
    publish(urls, run_id=args.run_id)


if __name__ == "__main__":
    main()
