"""Stats and serialization helpers for crawl requests/results."""

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from crawler import cache
from crawler.models import CrawlRequest, CrawlResult

logger = logging.getLogger(__name__)

CACHE_KEY_STATS = "cache:stats"
CACHE_KEY_REQUESTS = "cache:requests"


def invalidate_caches() -> None:
    """Clear cached stats and request lists."""
    cache.invalidate([CACHE_KEY_STATS, CACHE_KEY_REQUESTS])


def serialize_request(req: CrawlRequest) -> Dict[str, Any]:
    """Convert a CrawlRequest ORM object into a JSON-ready dict."""
    return {
        "id": req.id,
        "url": req.url,
        "status": req.status,
        "interval_seconds": req.interval_seconds,
        "next_run_at": req.next_run_at.isoformat() if req.next_run_at else None,
        "last_run_at": req.last_run_at.isoformat() if req.last_run_at else None,
        "last_change_at": req.last_change_at.isoformat() if req.last_change_at else None,
        "location_path": req.location_path,
        "last_error": req.last_error,
        "created_at": req.created_at.isoformat() if req.created_at else None,
        "updated_at": req.updated_at.isoformat() if req.updated_at else None,
        "is_active": req.is_active,
    }


def get_stats(session: Session) -> Dict[str, Any]:
    """Return aggregate crawl stats and recent runs, cached for speed."""
    cached = cache.get_json(CACHE_KEY_STATS)
    if cached:
        return cached

    total = session.scalar(select(func.count(CrawlResult.id))) or 0
    success = session.scalar(
        select(func.count(CrawlResult.id)).where(CrawlResult.error.is_(None))
    ) or 0
    failed = total - success
    avg_duration = session.scalar(select(func.avg(CrawlResult.duration_ms)))
    unique_runs = session.scalar(
        select(func.count(func.distinct(CrawlResult.crawl_id))).where(CrawlResult.crawl_id.is_not(None))
    ) or 0
    last_crawl: Optional[datetime] = session.scalar(select(func.max(CrawlResult.created_at)))

    run_rows = session.execute(
        select(
            CrawlResult.crawl_id.label("crawl_id"),
            func.count().label("total"),
            func.count().filter(CrawlResult.error.is_(None)).label("success"),
            func.count().filter(CrawlResult.error.is_not(None)).label("failed"),
            func.avg(CrawlResult.duration_ms).label("avg_duration_ms"),
            func.max(CrawlResult.created_at).label("last_at"),
        )
        .where(CrawlResult.crawl_id.is_not(None))
        .group_by(CrawlResult.crawl_id)
        .order_by(func.max(CrawlResult.created_at).desc())
        .limit(15)
    ).all()

    runs: List[Dict[str, Any]] = [
        {
            "run_id": row.crawl_id,
            "total": row.total,
            "success": row.success,
            "failed": row.failed,
            "avg_duration_ms": float(row.avg_duration_ms) if row.avg_duration_ms else None,
            "last_at": row.last_at.isoformat() if row.last_at else None,
        }
        for row in run_rows
    ]

    payload = {
        "total": total,
        "success": success,
        "failed": failed,
        "avg_duration_ms": float(avg_duration) if avg_duration else None,
        "unique_runs": unique_runs,
        "last_crawl": last_crawl.isoformat() if last_crawl else None,
        "runs": runs,
    }
    cache.set_json(CACHE_KEY_STATS, payload)
    return payload


def list_requests(session: Session, limit: int = 100) -> List[Dict[str, Any]]:
    """Return recent crawl requests, cached for the dashboard list."""
    cached = cache.get_json(CACHE_KEY_REQUESTS)
    if cached:
        return cached

    rows = (
        session.execute(
            select(CrawlRequest).order_by(CrawlRequest.created_at.desc()).limit(limit)
        )
        .scalars()
        .all()
    )
    serialized = [serialize_request(r) for r in rows]
    cache.set_json(CACHE_KEY_REQUESTS, serialized)
    return serialized


def clear_cache() -> None:
    """Public alias to clear caches."""
    invalidate_caches()
