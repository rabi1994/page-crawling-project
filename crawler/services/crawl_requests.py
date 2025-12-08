"""CRUD helpers for crawl requests (create, pause/resume, listen)."""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from uuid import uuid4

from sqlalchemy.orm import Session

from crawler.config import settings
from crawler.models import CrawlRequest, STATUS_ACCEPTED
from crawler.services.crawl_stats import invalidate_caches


def normalize_url(url: str) -> str:
    """Normalize user-provided URL input."""
    return url.strip()


def create_request(session: Session, url: str, interval_seconds: Optional[int]) -> CrawlRequest:
    """Create a new crawl request row and persist it."""
    crawl_id = str(uuid4())
    now = datetime.now(timezone.utc)
    interval = interval_seconds if interval_seconds and interval_seconds > 0 else None
    next_run_at = now + timedelta(seconds=interval) if interval else None

    req = CrawlRequest(
        id=crawl_id,
        url=normalize_url(url),
        status=STATUS_ACCEPTED,
        interval_seconds=interval,
        next_run_at=next_run_at,
        created_at=now,
        updated_at=now,
    )
    session.add(req)
    session.commit()
    invalidate_caches()
    return req


def bulk_create_requests(session: Session, urls: List[str], interval_seconds: Optional[int]) -> List[CrawlRequest]:
    """Create many crawl requests with a shared interval."""
    now = datetime.now(timezone.utc)
    interval = interval_seconds if interval_seconds and interval_seconds > 0 else None
    next_run_at = now + timedelta(seconds=interval) if interval else None

    requests_to_add: List[CrawlRequest] = []
    for url in urls:
        normalized = normalize_url(url)
        crawl_id = str(uuid4())
        req = CrawlRequest(
            id=crawl_id,
            url=normalized,
            status=STATUS_ACCEPTED,
            interval_seconds=interval,
            next_run_at=next_run_at,
            created_at=now,
            updated_at=now,
        )
        requests_to_add.append(req)

    session.add_all(requests_to_add)
    session.commit()
    invalidate_caches()
    return requests_to_add


def get_request(session: Session, crawl_id: str) -> Optional[CrawlRequest]:
    """Fetch a crawl request by id."""
    return session.get(CrawlRequest, crawl_id)


def trigger_request(session: Session, crawl_id: str) -> Optional[Dict[str, Any]]:
    """Mark a request as accepted and set next run for interval crawls."""
    req = session.get(CrawlRequest, crawl_id)
    if not req:
        return None
    req.status = STATUS_ACCEPTED
    req.last_error = None
    if req.interval_seconds and req.interval_seconds > 0:
        req.next_run_at = datetime.now(timezone.utc) + timedelta(seconds=req.interval_seconds)
    session.commit()
    invalidate_caches()
    return {"crawl_id": crawl_id, "status": req.status}


def pause_request(session: Session, crawl_id: str) -> Optional[Dict[str, Any]]:
    """Deactivate an interval crawl."""
    req = session.get(CrawlRequest, crawl_id)
    if not req:
        return None
    req.is_active = False
    session.commit()
    invalidate_caches()
    return {"crawl_id": crawl_id, "status": req.status, "is_active": req.is_active}


def resume_request(session: Session, crawl_id: str) -> Optional[Dict[str, Any]]:
    """Reactivate a paused interval crawl."""
    req = session.get(CrawlRequest, crawl_id)
    if not req:
        return None
    req.is_active = True
    req.status = STATUS_ACCEPTED
    req.last_error = None
    if req.interval_seconds and req.interval_seconds > 0:
        req.next_run_at = datetime.now(timezone.utc) + timedelta(seconds=req.interval_seconds)
    session.commit()
    invalidate_caches()
    return {"crawl_id": crawl_id, "status": req.status, "is_active": req.is_active}


def enable_listening(session: Session, crawl_id: str, interval_seconds: Optional[int]) -> Optional[Dict[str, Any]]:
    """Start or update recurring change checks for a crawl."""
    req = session.get(CrawlRequest, crawl_id)
    if not req:
        return None

    now = datetime.now(timezone.utc)
    interval = interval_seconds if interval_seconds and interval_seconds > 0 else settings.default_listen_interval_seconds
    req.interval_seconds = interval
    req.is_active = True
    req.status = STATUS_ACCEPTED
    req.last_error = None
    req.next_run_at = now + timedelta(seconds=interval)
    req.updated_at = now
    session.commit()
    invalidate_caches()
    return {
        "crawl_id": crawl_id,
        "status": req.status,
        "interval_seconds": req.interval_seconds,
        "is_active": req.is_active,
        "next_run_at": req.next_run_at.isoformat() if req.next_run_at else None,
    }
