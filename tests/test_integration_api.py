import contextlib
from datetime import datetime, timezone

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from crawler import dashboard
from crawler.models import Base, CrawlRequest, CrawlResult, STATUS_ACCEPTED, STATUS_COMPLETE


def _build_sqlite(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path/'test.db'}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)


def _override_session(SessionLocal):
    def _session_override():
        session: Session = SessionLocal()
        try:
            yield session
        finally:
            session.close()

    return _session_override


def test_request_lifecycle(tmp_path, monkeypatch):
    SessionLocal = _build_sqlite(tmp_path)
    override = _override_session(SessionLocal)

    dashboard.app.dependency_overrides[dashboard._get_session] = override
    @contextlib.contextmanager
    def ctx():
        session = SessionLocal()
        try:
            yield session
        finally:
            session.close()

    monkeypatch.setattr(dashboard, "get_session", ctx)
    monkeypatch.setattr(dashboard, "enqueue_crawl", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.invalidate", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.invalidate_prefix", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.get_json", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.set_json", lambda *args, **kwargs: None)

    client = TestClient(dashboard.app)

    # Create request
    resp = client.post("/requests", json={"url": "https://example.com"})
    assert resp.status_code == 200
    crawl_id = resp.json()["crawl_id"]

    # Mark complete and add result
    with SessionLocal() as session:
        req = session.get(CrawlRequest, crawl_id)
        req.status = STATUS_COMPLETE
        req.location_path = "data/html/example.html"
        session.add(
            CrawlResult(
                crawl_id=crawl_id,
                run_id=crawl_id,
                url=req.url,
                status_code=200,
                title="Example",
                content_length=123,
                duration_ms=10,
                error=None,
                html_path=req.location_path,
                change_detected=True,
                created_at=datetime.now(timezone.utc),
            )
        )
        session.commit()

    status = client.get(f"/requests/{crawl_id}")
    assert status.status_code == 200
    assert status.json()["status"] == STATUS_COMPLETE

    list_resp = client.get("/requests")
    assert list_resp.status_code == 200
    assert any(r["id"] == crawl_id for r in list_resp.json())


def test_stream_endpoint(tmp_path, monkeypatch):
    SessionLocal = _build_sqlite(tmp_path)
    override = _override_session(SessionLocal)

    dashboard.app.dependency_overrides[dashboard._get_session] = override
    @contextlib.contextmanager
    def ctx():
        session = SessionLocal()
        try:
            yield session
        finally:
            session.close()

    monkeypatch.setattr(dashboard, "get_session", ctx)
    monkeypatch.setattr(dashboard, "enqueue_crawl", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.invalidate", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.invalidate_prefix", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.get_json", lambda *args, **kwargs: None)
    monkeypatch.setattr("crawler.cache.set_json", lambda *args, **kwargs: None)

    client = TestClient(dashboard.app)

    with SessionLocal() as session:
        session.add(
            CrawlResult(
                crawl_id="c1",
                run_id="c1",
                url="https://example.com",
                status_code=200,
                title="Example",
                content_length=100,
                duration_ms=5,
                error=None,
                html_path="data/html/example.html",
                change_detected=True,
                created_at=datetime.now(timezone.utc),
            )
        )
        session.commit()

    with client.stream("GET", "/stream/results?since_id=0&host=example.com&limit=1") as resp:
        assert resp.status_code == 200
        first = next(resp.iter_lines())
        assert first.startswith("data:")
