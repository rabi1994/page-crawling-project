import asyncio
import logging
from datetime import datetime, timezone

from crawler.db import get_session, init_db
from crawler.models import Base
from crawler.tasks import enqueue_crawl, schedule_due_requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


async def _run_loop() -> None:
    while True:
        try:
            now = datetime.now(timezone.utc)
            with get_session() as session:
                due_requests = list(schedule_due_requests(session, now))
                session.commit()
            for req in due_requests:
                enqueue_crawl(req.id, req.url, run_id=req.id)
                logger.info("Scheduled recurring crawl %s", req.id)
        except Exception as exc:  # noqa: BLE001
            logger.error("Scheduler loop failed: %s", exc)
        await asyncio.sleep(5)


def main() -> None:
    init_db(Base.metadata)
    asyncio.run(_run_loop())


if __name__ == "__main__":
    main()
