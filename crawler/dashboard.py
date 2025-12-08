import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
import time

from fastapi import Depends, FastAPI, File, Form, UploadFile, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.orm import Session
from prometheus_client import CollectorRegistry, Gauge, CONTENT_TYPE_LATEST, generate_latest

from crawler.config import settings
from crawler.db import get_session, init_db
from crawler.models import Base, CrawlRequest, CrawlResult, STATUS_ACCEPTED, STATUS_RUNNING
from crawler.tasks import enqueue_crawl
from crawler.services import (
    bulk_create_requests as svc_bulk_create_requests,
    create_request as svc_create_request,
    enable_listening as svc_enable_listening,
    get_request as svc_get_request,
    list_requests as svc_list_requests,
    pause_request as svc_pause_request,
    resume_request as svc_resume_request,
    serialize_request,
    trigger_request as svc_trigger_request,
)
from crawler.services.crawl_stats import get_stats
from crawler.services.snapshots import scan_snapshots

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

app = FastAPI(title="Crawler Dashboard", version="0.2.0")

# Simple fixed-window rate limiter (in-memory, best-effort).
RATE_LIMIT_WINDOW = 60  # seconds
RATE_LIMIT_MAX = 300    # requests per window per client IP
_rate_state: Dict[str, Dict[str, float]] = {}


@app.middleware("http")
async def rate_limit(request: Request, call_next):
    client_ip = request.client.host if request.client else "unknown"
    window_start, count = _rate_state.get(client_ip, (time.time(), 0))
    now = time.time()
    if now - window_start > RATE_LIMIT_WINDOW:
        window_start = now
        count = 0
    if count >= RATE_LIMIT_MAX:
        return JSONResponse(status_code=429, content={"error": "Rate limit exceeded"})
    _rate_state[client_ip] = (window_start, count + 1)
    return await call_next(request)


def _get_session() -> Session:
    """Provide a scoped SQLAlchemy session for dependency injection."""
    with get_session() as session:
        yield session


class CreateRequest(BaseModel):
    url: str = Field(..., description="URL to crawl")
    interval_seconds: Optional[int] = Field(None, description="How often to re-crawl (seconds)")


class ListenRequest(BaseModel):
    interval_seconds: Optional[int] = Field(None, description="Seconds between change checks (defaults from settings).", ge=1)


def _normalize_urls_from_text(text: str) -> List[str]:
    """Accept CSV or newline-separated URLs and return a cleaned list."""
    raw_parts = text.replace(",", "\n").splitlines()
    urls: List[str] = []
    for part in raw_parts:
        candidate = part.strip()
        if candidate:
            urls.append(candidate)
    return urls


@app.on_event("startup")
async def _startup() -> None:
    """Initialize database metadata on startup."""
    init_db(Base.metadata)


@app.get("/health")
def health() -> Dict[str, str]:
    """Health probe endpoint."""
    return {"status": "ok"}


@app.get("/ready")
def ready() -> Dict[str, Any]:
    """Readiness probe that checks DB connectivity."""
    try:
        with get_session() as session:
            session.execute(select(1))
    except Exception as exc:  # noqa: BLE001
        return {"status": "error", "reason": str(exc)}
    return {"status": "ready"}


@app.get("/stats")
def stats(session: Session = Depends(_get_session)) -> Dict[str, Any]:
    """Return aggregate crawl stats for the dashboard."""
    return get_stats(session)


@app.get("/metrics")
def metrics(session: Session = Depends(_get_session)) -> Response:
    """Expose Prometheus gauges summarizing crawl results from Postgres."""
    total = session.scalar(select(func.count(CrawlResult.id))) or 0
    success = session.scalar(
        select(func.count(CrawlResult.id)).where(CrawlResult.error.is_(None))
    ) or 0
    failed = total - success
    avg_duration = session.scalar(select(func.avg(CrawlResult.duration_ms))) or 0

    registry = CollectorRegistry()
    Gauge("crawler_results_total", "Total crawl results", registry=registry).set(total)
    Gauge("crawler_results_success", "Successful crawl results", registry=registry).set(success)
    Gauge("crawler_results_failed", "Failed crawl results", registry=registry).set(failed)
    Gauge("crawler_results_avg_duration_ms", "Average crawl duration in milliseconds", registry=registry).set(
        float(avg_duration) if avg_duration else 0
    )
    return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)


@app.post("/requests")
def create_request(payload: CreateRequest, session: Session = Depends(_get_session)) -> Dict[str, Any]:
    """Create a crawl request and enqueue an initial run."""
    req = svc_create_request(session, payload.url, payload.interval_seconds)
    enqueue_crawl(req.id, req.url, run_id=req.id)
    logger.info("Accepted crawl %s url=%s interval=%s", req.id, req.url, req.interval_seconds)
    return {"crawl_id": req.id, "status": req.status}


@app.post("/requests/bulk")
async def create_requests_bulk(
    file: UploadFile = File(...),
    interval_seconds: Optional[int] = Form(None),
    session: Session = Depends(_get_session),
) -> JSONResponse:
    """Bulk-create crawl requests from an uploaded file and enqueue each."""
    content = await file.read()
    try:
        text = content.decode("utf-8", errors="ignore")
    except Exception:
        return JSONResponse(status_code=400, content={"error": "Could not read file"})

    urls = _normalize_urls_from_text(text)
    if not urls:
        return JSONResponse(status_code=400, content={"error": "No URLs found in file"})

    requests_added = svc_bulk_create_requests(session, urls, interval_seconds)
    for req in requests_added:
        enqueue_crawl(req.id, req.url, run_id=req.id)

    return JSONResponse(content={"submitted": len(requests_added), "crawl_ids": [r.id for r in requests_added]})


@app.get("/requests")
def list_requests(session: Session = Depends(_get_session)) -> List[Dict[str, Any]]:
    """List recent crawl requests for the dashboard grid."""
    return svc_list_requests(session)


@app.get("/requests/{crawl_id}")
def request_status(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    """Return status for a single crawl request."""
    req = svc_get_request(session, crawl_id)
    if not req:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    return JSONResponse(content=serialize_request(req))


@app.post("/requests/{crawl_id}/trigger")
def trigger_request(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    """Force an immediate crawl run for a request."""
    result = svc_trigger_request(session, crawl_id)
    if not result:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    req = svc_get_request(session, crawl_id)
    if req:
        enqueue_crawl(crawl_id, req.url, run_id=crawl_id)
    return JSONResponse(content=result)


@app.post("/requests/{crawl_id}/pause")
def pause_request(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    """Pause recurring crawls for the request."""
    result = svc_pause_request(session, crawl_id)
    if not result:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    return JSONResponse(content=result)


@app.post("/requests/{crawl_id}/resume")
def resume_request(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    """Resume recurring crawls for a paused request and enqueue a run."""
    result = svc_resume_request(session, crawl_id)
    if not result:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    req = svc_get_request(session, crawl_id)
    if req:
        enqueue_crawl(crawl_id, req.url, run_id=crawl_id)
    return JSONResponse(content=result)


@app.post("/requests/{crawl_id}/listen")
def listen_request(crawl_id: str, payload: ListenRequest, session: Session = Depends(_get_session)) -> JSONResponse:
    """Enable or update interval listening for a request and enqueue a run."""
    result = svc_enable_listening(session, crawl_id, payload.interval_seconds)
    if not result:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    req = svc_get_request(session, crawl_id)
    if req:
        enqueue_crawl(crawl_id, req.url, run_id=crawl_id)
    return JSONResponse(content=result)


@app.get("/requests/{crawl_id}/download")
def download_latest_snapshot(crawl_id: str, session: Session = Depends(_get_session)) -> Response:
    """Download the latest saved HTML snapshot for a request."""
    req = svc_get_request(session, crawl_id)
    if not req or not req.location_path:
        return JSONResponse(status_code=404, content={"error": "Snapshot not found"})

    try:
        file_path = Path(req.location_path).resolve()
    except Exception:
        return JSONResponse(status_code=400, content={"error": "Invalid snapshot path"})

    storage_root = Path(settings.html_storage_path).resolve()
    try:
        file_path.relative_to(storage_root)
    except ValueError:
        return JSONResponse(status_code=400, content={"error": "Snapshot outside storage root"})

    if not file_path.exists():
        return JSONResponse(status_code=404, content={"error": "Snapshot file is missing"})

    return FileResponse(file_path, filename=file_path.name, media_type="text/html")


@app.get("/snapshots")
def list_snapshots() -> Dict[str, Any]:
    return {"hosts": scan_snapshots()}


@app.get("/snapshots/download")
def download_snapshot(path: str) -> Response:
    try:
        rel_path = Path(path)
    except Exception:
        return JSONResponse(status_code=400, content={"error": "Invalid path"})

    root = Path(settings.html_storage_path).resolve()
    file_path = (root / rel_path).resolve()
    try:
        file_path.relative_to(root)
    except ValueError:
        return JSONResponse(status_code=400, content={"error": "Snapshot outside storage root"})

    if not file_path.exists() or not file_path.is_file():
        return JSONResponse(status_code=404, content={"error": "Snapshot not found"})

    return FileResponse(file_path, filename=file_path.name, media_type="text/html")


@app.get("/stream/results")
async def stream_results(host: Optional[str] = None, since_id: Optional[int] = None, limit: Optional[int] = None) -> StreamingResponse:
    """Server-Sent Events stream of new crawl results, optionally filtered by host substring and starting after a given id. For tests, `limit` can be provided to stop after N events."""
    with get_session() as session:
        last_sent = since_id if since_id is not None else (session.scalar(select(func.max(CrawlResult.id))) or 0)
    sent = 0

    async def seeded_gen():
        nonlocal last_sent, sent
        while True:
            with get_session() as session:
                query = select(CrawlResult).where(CrawlResult.id > last_sent).order_by(CrawlResult.id.asc())
                if host:
                    query = query.where(CrawlResult.url.ilike(f"%{host}%"))
                rows = session.execute(query).scalars().all()
            for row in rows:
                last_sent = max(last_sent, row.id)
                sent += 1
                payload = {
                    "id": row.id,
                    "url": row.url,
                    "status_code": row.status_code,
                    "title": row.title,
                    "duration_ms": row.duration_ms,
                    "created_at": row.created_at.isoformat() if row.created_at else None,
                    "html_path": row.html_path,
                    "crawl_id": row.crawl_id,
                }
                yield f"data: {json.dumps(payload)}\n\n"
                if limit is not None and sent >= limit:
                    return
            await asyncio.sleep(settings.stream_poll_seconds)

    return StreamingResponse(seeded_gen(), media_type="text/event-stream")


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    """Serve the built-in HTML dashboard (API + UI bundle)."""
    return f"""
    <!doctype html>
    <html lang="en">
    <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <title>Crawl Dashboard</title>
        <style>
            :root {{
                --bg: #0b1221;
                --panel: #10192d;
                --accent: #00c48c;
                --muted: #9fb2c8;
                --text: #e8eef8;
                --warn: #ff7e67;
                --card: rgba(255,255,255,0.04);
            }}
            * {{ box-sizing: border-box; }}
            body {{
                margin: 0;
                font-family: "IBM Plex Sans", "Segoe UI", sans-serif;
                background: radial-gradient(circle at 10% 20%, #14203b, #0b1221 30%), radial-gradient(circle at 90% 10%, #112345, #0b1221 40%);
                color: var(--text);
                min-height: 100vh;
            }}
            header {{
                padding: 26px;
                display: flex;
                align-items: center;
                justify-content: space-between;
                background: linear-gradient(120deg, rgba(0,196,140,0.08), rgba(15,177,255,0.08));
                border-bottom: 1px solid rgba(255,255,255,0.06);
                box-shadow: 0 15px 45px rgba(0,0,0,0.25);
                border-radius: 0 0 22px 22px;
                margin-bottom: 18px;
            }}
            .hero-left {{
                display: flex;
                align-items: flex-start;
                gap: 14px;
            }}
            .hero-mark {{
                width: 44px;
                height: 44px;
                border-radius: 14px;
                background: linear-gradient(135deg, #00c48c, #0fb1ff);
                box-shadow: 0 10px 30px rgba(15,177,255,0.25);
                display: grid;
                place-items: center;
                color: #0b1221;
                font-weight: 800;
                font-size: 18px;
            }}
            .pill {{
                background: rgba(255,255,255,0.08);
                border: 1px solid rgba(255,255,255,0.14);
                padding: 6px 12px;
                border-radius: 999px;
                color: var(--muted);
                font-size: 13px;
                letter-spacing: 0.01em;
            }}
            h1 {{
                margin: 0;
                font-weight: 800;
                letter-spacing: -0.03em;
            }}
            .hero-sub {{
                color: var(--muted);
                margin: 4px 0 0;
                font-size: 13px;
            }}
            .badge-row {{
                display: flex;
                gap: 8px;
                flex-wrap: wrap;
                justify-content: flex-end;
            }}
            .grid {{
                display: grid;
                gap: 16px;
                padding: 0 24px 24px;
                grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
            }}
            .card {{
                background: var(--card);
                border: 1px solid rgba(255,255,255,0.08);
                border-radius: 14px;
                padding: 18px;
                box-shadow: 0 10px 25px rgba(0,0,0,0.25);
            }}
            .snapshot-grid {{
                display: flex;
                flex-direction: column;
                gap: 12px;
            }}
            .snapshot-card {{
                background: rgba(255,255,255,0.03);
                border: 1px solid rgba(255,255,255,0.08);
                border-radius: 12px;
                padding: 12px;
                display: flex;
                flex-direction: column;
                gap: 8px;
            }}
            .snapshot-header {{
                display: flex;
                align-items: center;
                justify-content: space-between;
                gap: 10px;
                cursor: pointer;
            }}
            .snapshot-title {{
                margin: 0;
                font-size: 15px;
                color: var(--text);
                display: flex;
                align-items: center;
                gap: 8px;
            }}
            .snapshot-chevron {{
                font-size: 12px;
                color: var(--muted);
                transition: transform 0.15s ease;
            }}
            .snapshot-count {{
                color: var(--muted);
                font-size: 12px;
            }}
            .snapshot-list {{
                list-style: none;
                padding: 0;
                margin: 0;
                display: flex;
                flex-direction: column;
                gap: 8px;
            }}
            .snapshot-item {{
                display: flex;
                justify-content: space-between;
                align-items: center;
                gap: 8px;
                background: rgba(255,255,255,0.02);
                border: 1px solid rgba(255,255,255,0.05);
                border-radius: 10px;
                padding: 8px 10px;
                font-size: 13px;
                color: var(--text);
            }}
            .snapshot-meta {{
                color: var(--muted);
                font-size: 12px;
            }}
            .download-link {{
                color: var(--accent);
                text-decoration: none;
                font-weight: 600;
            }}
            .download-link:hover {{ text-decoration: underline; }}
            .label {{
                color: var(--muted);
                font-size: 13px;
                margin-bottom: 6px;
            }}
            .stream-list {{
                list-style: none;
                padding: 0;
                margin: 0;
                display: flex;
                flex-direction: column;
                gap: 8px;
                max-height: 260px;
                overflow-y: auto;
            }}
            .stream-item {{
                background: rgba(255,255,255,0.04);
                border: 1px solid rgba(255,255,255,0.08);
                border-radius: 10px;
                padding: 10px;
                font-size: 13px;
                display: grid;
                gap: 4px;
            }}
            .stream-meta {{
                color: var(--muted);
                font-size: 12px;
            }}
            .value {{
                font-size: 28px;
                font-weight: 700;
                letter-spacing: -0.02em;
            }}
            table {{
                width: 100%;
                border-collapse: collapse;
                color: var(--text);
                font-size: 14px;
            }}
            th, td {{
                text-align: left;
                padding: 10px 12px;
            }}
            th {{
                color: var(--muted);
                font-weight: 600;
                border-bottom: 1px solid rgba(255,255,255,0.08);
            }}
            tr:nth-child(odd) td {{
                background: rgba(255,255,255,0.02);
            }}
            .chip {{
                display: inline-flex;
                align-items: center;
                gap: 6px;
                background: rgba(255,255,255,0.05);
                padding: 4px 10px;
                border-radius: 999px;
            }}
            .chip.success {{ color: var(--accent); }}
            .chip.complete {{ color: var(--accent); }}
            .chip.failed {{ color: var(--warn); }}
            .chip.error {{ color: var(--warn); }}
            .chip.running {{ color: #4da3ff; }}
            .chip.accepted {{ color: #f3c969; }}
            .action-btn {{
                background: rgba(255,255,255,0.06);
                color: var(--text);
                border: 1px solid rgba(0,196,140,0.35);
                padding: 9px 14px;
                border-radius: 10px;
                cursor: pointer;
                font-size: 12px;
                margin: 4px 6px 4px 0;
                position: relative;
                overflow: hidden;
                box-shadow: 0 8px 18px rgba(0,196,140,0.18);
            }}
            .action-btn::before {{
                content: "";
                position: absolute;
                inset: -40%;
                background: radial-gradient(circle, rgba(15,177,255,0.25), transparent 55%);
                opacity: 0;
                transition: opacity 0.2s ease;
            }}
            .action-btn:hover::before {{
                opacity: 1;
            }}
            .action-btn:hover {{ background: rgba(255,255,255,0.1); }}
            form {{
                display: grid;
                grid-template-columns: 2fr 1fr 120px;
                gap: 12px;
                padding: 18px;
                border-radius: 14px;
                background: var(--card);
                border: 1px solid rgba(255,255,255,0.08);
                margin: 0 24px 24px;
            }}
            input {{
                padding: 10px 12px;
                border-radius: 10px;
                border: 1px solid rgba(255,255,255,0.12);
                background: rgba(255,255,255,0.04);
                color: var(--text);
            }}
            input::placeholder {{ color: var(--muted); }}
            button {{
                background: linear-gradient(135deg, #00c48c, #0fb1ff);
                border: none;
                color: #0b1221;
                font-weight: 700;
                border-radius: 12px;
                cursor: pointer;
                transition: transform 0.1s ease, box-shadow 0.2s ease;
                box-shadow: 0 10px 25px rgba(0,196,140,0.35);
            }}
            button:hover {{ transform: translateY(-1px); }}
            button:active {{ transform: translateY(0); }}
            .section-title {{
                padding: 0 24px 8px;
                color: var(--muted);
                letter-spacing: 0.01em;
                font-size: 13px;
            }}
        </style>
    </head>
    <body>
        <header>
            <div class="hero-left">
                <div class="hero-mark">CC</div>
                <div>
                    <h1>Crawl Control</h1>
                    <div class="hero-sub">Queue, watch, and download site snapshots.</div>
                    <div class="pill">RabbitMQ queue: {settings.crawl_queue}</div>
                </div>
            </div>
            <div class="badge-row">
                <div class="pill">DB: PostgreSQL</div>
                <div class="pill">Metrics: /metrics</div>
            </div>
        </header>
        <div class="section-title">Submit a crawl (optionally repeat on an interval)</div>
        <form id="create-form">
            <input id="url-input" type="url" placeholder="https://example.com/page" required />
            <input id="interval-input" type="number" min="0" step="1" placeholder="Interval seconds (optional)" />
            <div style="display:flex; gap:10px;">
                <button type="submit">Queue once</button>
                <button type="button" id="queue-interval">Queue interval</button>
            </div>
        </form>
        <div class="section-title">Upload URLs from file (csv or txt, same interval applied)</div>
        <form id="bulk-form" enctype="multipart/form-data">
            <input id="file-input" type="file" accept=".txt,.csv,text/plain" required />
            <input id="bulk-interval-input" type="number" min="0" step="1" placeholder="Interval seconds (optional)" />
            <button type="submit">Upload & queue</button>
        </form>
        <section class="grid" id="kpis">
            <div class="card"><div class="label">Total crawls</div><div class="value" id="total">-</div></div>
            <div class="card"><div class="label">Succeeded</div><div class="value" id="success">-</div></div>
            <div class="card"><div class="label">Failed</div><div class="value" id="failed">-</div></div>
            <div class="card"><div class="label">Avg duration (ms)</div><div class="value" id="avg">-</div></div>
            <div class="card"><div class="label">Unique runs</div><div class="value" id="runs">-</div></div>
            <div class="card"><div class="label">Last crawl</div><div class="value" id="last">-</div></div>
        </section>
        <section class="card" style="margin:0 24px 24px;">
            <div class="label">Active crawl requests</div>
            <div style="overflow-x:auto;">
                <table>
                    <thead>
                        <tr>
                            <th>ID</th>
                            <th>URL</th>
                            <th>Status</th>
                            <th>Interval</th>
                            <th>Active</th>
                            <th>Actions</th>
                            <th>Last Run</th>
                            <th>Last Change</th>
                            <th>Next Run</th>
                            <th>Location</th>
                            <th>Error</th>
                        </tr>
                    </thead>
                    <tbody id="request-rows">
                        <tr><td colspan="11" style="color: var(--muted);">Loading...</td></tr>
                    </tbody>
                </table>
            </div>
        </section>
        <section class="card" style="margin:0 24px 24px;">
            <div class="label">Recent runs</div>
            <table>
                <thead>
                    <tr>
                        <th>Run</th>
                        <th>Total</th>
                        <th>Success</th>
                        <th>Failed</th>
                        <th>Avg ms</th>
                        <th>Last event</th>
                    </tr>
                </thead>
                <tbody id="run-rows">
                    <tr><td colspan="6" style="color: var(--muted);">Loading...</td></tr>
                </tbody>
            </table>
        </section>
        <section class="card" style="margin:0 24px 24px;">
            <div class="label">Saved snapshots</div>
            <div id="snapshot-container" class="snapshot-grid">
                <div style="color: var(--muted);">Loading...</div>
            </div>
        </section>
        <section class="card" style="margin:0 24px 24px;">
            <div class="label">Live stream by host</div>
            <div style="display:flex; gap:10px; margin-bottom: 12px; flex-wrap: wrap;">
                <input id="stream-host" type="text" placeholder="example.com (optional)" style="flex:1; min-width:200px;" />
                <button type="button" id="stream-connect">Connect</button>
                <button type="button" id="stream-disconnect" style="background: rgba(255,255,255,0.08); color: var(--text); border: 1px solid rgba(255,255,255,0.12); box-shadow:none;">Disconnect</button>
            </div>
            <ul id="stream-events" class="stream-list">
                <li class="stream-meta">Connect to start receiving new results.</li>
            </ul>
        </section>
        <footer>Expose Prometheus from the worker at port {settings.metrics_port} and add Grafana if you want richer dashboards.</footer>
        <script>
            const DEFAULT_LISTEN_SECONDS = {settings.default_listen_interval_seconds};

            function formatSize(bytes) {{
                if (bytes === null || bytes === undefined) return '';
                if (bytes < 1024) return `${{bytes}} B`;
                if (bytes < 1024 * 1024) return `${{(bytes / 1024).toFixed(1)}} KB`;
                return `${{(bytes / 1024 / 1024).toFixed(1)}} MB`;
            }}

            async function loadStats() {{
                const res = await fetch('/stats');
                const data = await res.json();
                document.getElementById('total').innerText = data.total;
                document.getElementById('success').innerText = data.success;
                document.getElementById('failed').innerText = data.failed;
                document.getElementById('runs').innerText = data.unique_runs;
                document.getElementById('avg').innerText = data.avg_duration_ms ? data.avg_duration_ms.toFixed(1) : '—';
                document.getElementById('last').innerText = data.last_crawl ? new Date(data.last_crawl).toLocaleString() : '—';

                const tbody = document.getElementById('run-rows');
                tbody.innerHTML = '';
                if (!data.runs.length) {{
                    tbody.innerHTML = '<tr><td colspan="6" style="color: var(--muted);">No runs yet.</td></tr>';
                    return;
                }}

                data.runs.forEach((run) => {{
                    const tr = document.createElement('tr');
                    tr.innerHTML = `
                        <td>${{run.run_id}}</td>
                        <td>${{run.total}}</td>
                        <td><span class="chip success">● ${{run.success}}</span></td>
                        <td><span class="chip failed">● ${{run.failed}}</span></td>
                        <td>${{run.avg_duration_ms ? run.avg_duration_ms.toFixed(1) : '—'}}</td>
                        <td>${{run.last_at ? new Date(run.last_at).toLocaleString() : '—'}}</td>
                    `;
                    tbody.appendChild(tr);
                }});
            }}

            async function loadRequests() {{
                const res = await fetch('/requests');
                const data = await res.json();
                const tbody = document.getElementById('request-rows');
                tbody.innerHTML = '';
                if (!data.length) {{
                    tbody.innerHTML = '<tr><td colspan="11" style="color: var(--muted);">No requests yet.</td></tr>';
                    return;
                }}
                data.forEach((req) => {{
                    const statusClass = req.status.toLowerCase();
                    const interval = req.interval_seconds ? req.interval_seconds + 's' : 'once';
                    const canPause = req.interval_seconds && req.is_active;
                    const canResume = req.interval_seconds && !req.is_active;
                    const hasSnapshot = !!req.location_path;
                    const listenLabel = req.interval_seconds ? 'Update listen' : 'Listen';
                    tbody.insertAdjacentHTML('beforeend', `
                        <tr>
                            <td style="font-family: monospace;">${{req.id}}</td>
                            <td>${{req.url}}</td>
                            <td><span class="chip ${{statusClass}}">● ${{req.status}}</span></td>
                            <td>${{interval}}</td>
                            <td>${{req.is_active ? 'yes' : 'no'}}</td>
                            <td>
                                <button class="action-btn" data-action="listen" data-interval="${'{'}req.interval_seconds || ''{'}'}" data-id="${'{'}req.id{'}'}">${'{'}listenLabel{'}'}</button>
                                ${'{'}hasSnapshot ? `<button class="action-btn" data-action="download" data-id="${'{'}req.id{'}'}">Download</button>` : ''{'}'}
                                ${'{'}canPause ? `<button class="action-btn" data-action="pause" data-id="${'{'}req.id{'}'}">Pause</button>` : ''{'}'}
                                ${'{'}canResume ? `<button class="action-btn" data-action="resume" data-id="${'{'}req.id{'}'}">Resume</button>` : ''{'}'}
                            </td>
                            <td>${{req.last_run_at ? new Date(req.last_run_at).toLocaleString() : '—'}}</td>
                            <td>${{req.last_change_at ? new Date(req.last_change_at).toLocaleString() : '—'}}</td>
                            <td>${{req.next_run_at ? new Date(req.next_run_at).toLocaleString() : '—'}}</td>
                            <td>${{req.location_path || '—'}}</td>
                            <td style="color: var(--warn);">${{req.last_error || ''}}</td>
                        </tr>
                    `);
                }});
                document.querySelectorAll('.action-btn').forEach((btn) => {{
                    btn.addEventListener('click', async () => {{
                        const id = btn.dataset.id;
                        const action = btn.dataset.action;

                        if (action === 'download') {{
                            const res = await fetch(`/requests/${{id}}/download`);
                            if (!res.ok) {{
                                alert('Download failed');
                                return;
                            }}
                            const blob = await res.blob();
                            let filename = `snapshot-${{id}}.html`;
                            const disposition = res.headers.get('Content-Disposition');
                            if (disposition) {{
                                const match = disposition.match(/filename=\"?([^\";]+)\"?/i);
                                if (match && match[1]) {{
                                    filename = match[1];
                                }}
                            }}
                            const url = window.URL.createObjectURL(blob);
                            const a = document.createElement('a');
                            a.href = url;
                            a.download = filename;
                            document.body.appendChild(a);
                            a.click();
                            a.remove();
                            window.URL.revokeObjectURL(url);
                            return;
                        }}

                        if (action === 'listen') {{
                            const suggested = btn.dataset.interval ? parseInt(btn.dataset.interval, 10) : DEFAULT_LISTEN_SECONDS;
                            const input = prompt('Seconds between change checks?', suggested || DEFAULT_LISTEN_SECONDS);
                            if (!input) {{
                                return;
                            }}
                            const intervalSeconds = parseInt(input, 10);
                            if (Number.isNaN(intervalSeconds) || intervalSeconds <= 0) {{
                                alert('Enter a positive number of seconds.');
                                return;
                            }}
                            const res = await fetch(`/requests/${{id}}/listen`, {{
                                method: 'POST',
                                headers: {{ 'Content-Type': 'application/json' }},
                                body: JSON.stringify({{ interval_seconds: intervalSeconds }}),
                            }});
                            if (!res.ok) {{
                                alert('Failed to start listening for changes.');
                            }} else {{
                                loadRequests();
                            }}
                            return;
                        }}

                        const res = await fetch(`/requests/${{id}}/${{action}}`, {{ method: 'POST' }});
                        if (!res.ok) {{
                            alert('Action failed');
                        }} else {{
                            loadRequests();
                        }}
                    }});
                }});
            }}

            async function loadSnapshots() {{
                const container = document.getElementById('snapshot-container');
                if (!container) return;
                try {{
                    const res = await fetch('/snapshots');
                    const data = await res.json();
                    const hosts = data.hosts || [];
                    if (!hosts.length) {{
                        container.innerHTML = '<div style="color: var(--muted);">No snapshots yet.</div>';
                        return;
                    }}
                    container.innerHTML = '';
                    hosts.forEach((host) => {{
                        const card = document.createElement('div');
                        card.className = 'snapshot-card';

                        const header = document.createElement('div');
                        header.className = 'snapshot-header';

                        const title = document.createElement('div');
                        title.className = 'snapshot-title';
                        title.textContent = host.host || 'site';

                        const meta = document.createElement('div');
                        meta.className = 'snapshot-count';
                        meta.textContent = `${{(host.files || []).length}} file(s)`;

                        const chevron = document.createElement('span');
                        chevron.className = 'snapshot-chevron';
                        chevron.textContent = '▸';

                        header.appendChild(title);
                        header.appendChild(meta);
                        header.appendChild(chevron);

                        const list = document.createElement('ul');
                        list.className = 'snapshot-list';
                        list.style.display = 'none';

                        const files = host.files || [];
                        if (!files.length) {{
                            const li = document.createElement('li');
                            li.className = 'snapshot-meta';
                            li.textContent = 'No files yet.';
                            list.appendChild(li);
                        }} else {{
                            files.slice(0, 25).forEach((file) => {{
                                const li = document.createElement('li');
                                li.className = 'snapshot-item';

                                const left = document.createElement('div');
                                left.innerHTML = `<div>${{file.name}}</div><div class="snapshot-meta">${{file.modified ? new Date(file.modified).toLocaleString() : ''}} • ${{formatSize(file.size)}}</div>`;

                                const link = document.createElement('a');
                                link.href = file.download_url;
                                link.className = 'download-link';
                                link.textContent = 'Download';
                                link.setAttribute('download', file.name);

                                li.appendChild(left);
                                li.appendChild(link);
                                list.appendChild(li);
                            }});
                        }}

                        header.addEventListener('click', () => {{
                            const isHidden = list.style.display === 'none';
                            list.style.display = isHidden ? 'flex' : 'none';
                            list.style.flexDirection = 'column';
                            chevron.style.transform = isHidden ? 'rotate(90deg)' : 'rotate(0deg)';
                        }});

                        card.appendChild(header);
                        card.appendChild(list);
                        container.appendChild(card);
                    }});
                }} catch (err) {{
                    container.innerHTML = '<div style="color: var(--warn);">Could not load snapshots.</div>';
                }}
            }}

            const form = document.getElementById('create-form');
            const intervalBtn = document.getElementById('queue-interval');
            async function submitRequest(isInterval) {{
                const url = document.getElementById('url-input').value.trim();
                const intervalRaw = document.getElementById('interval-input').value;
                const interval = intervalRaw ? parseInt(intervalRaw, 10) : null;
                if (isInterval && (!interval || interval <= 0)) {{
                    alert('Provide a positive interval in seconds.');
                    return;
                }}
                const payload = isInterval ? {{ url, interval_seconds: interval }} : (interval ? {{ url, interval_seconds: interval }} : {{ url }});
                const res = await fetch('/requests', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify(payload),
                }});
                if (res.ok) {{
                    document.getElementById('url-input').value = '';
                    document.getElementById('interval-input').value = '';
                    loadRequests();
                }} else {{
                    alert('Failed to submit crawl');
                }}
            }}
            form.addEventListener('submit', async (e) => {{
                e.preventDefault();
                await submitRequest(false);
            }});
            intervalBtn.addEventListener('click', async () => {{
                await submitRequest(true);
            }});

            const bulkForm = document.getElementById('bulk-form');
            bulkForm.addEventListener('submit', async (e) => {{
                e.preventDefault();
                const fileInput = document.getElementById('file-input');
                if (!fileInput.files.length) {{
                    alert('Please choose a file with URLs.');
                    return;
                }}
                const intervalRaw = document.getElementById('bulk-interval-input').value;
                const interval = intervalRaw ? parseInt(intervalRaw, 10) : null;
                const data = new FormData();
                data.append('file', fileInput.files[0]);
                if (interval) {{
                    data.append('interval_seconds', interval);
                }}
                const res = await fetch('/requests/bulk', {{
                    method: 'POST',
                    body: data,
                }});
                if (res.ok) {{
                    fileInput.value = '';
                    document.getElementById('bulk-interval-input').value = '';
                    loadRequests();
                }} else {{
                    const body = await res.json().catch(() => ({{}}));
                    alert(body.error || 'Failed to upload URLs');
                }}
            }});

            // Live stream
            let streamSource = null;
            function appendStreamEvent(evt) {{
                const list = document.getElementById('stream-events');
                const li = document.createElement('li');
                li.className = 'stream-item';
                li.innerHTML = `
                    <div><strong>${{evt.url}}</strong></div>
                    <div class="stream-meta">Status: ${{evt.status_code || '—'}} • Duration: ${{evt.duration_ms ? evt.duration_ms.toFixed(1) : '—'}} ms</div>
                    <div class="stream-meta">At: ${{evt.created_at ? new Date(evt.created_at).toLocaleString() : '—'}} • Title: ${{evt.title || '—'}}</div>
                `;
                list.prepend(li);
                while (list.children.length > 50) {{
                    list.removeChild(list.lastChild);
                }}
            }}

            function connectStream() {{
                const host = document.getElementById('stream-host').value.trim();
                const url = host ? `/stream/results?host=${{encodeURIComponent(host)}}` : '/stream/results';
                if (streamSource) {{
                    streamSource.close();
                }}
                streamSource = new EventSource(url);
                const list = document.getElementById('stream-events');
                list.innerHTML = '<li class="stream-meta">Listening for new results...</li>';
                streamSource.onmessage = (ev) => {{
                    try {{
                        const data = JSON.parse(ev.data);
                        appendStreamEvent(data);
                    }} catch (err) {{
                        console.error('Stream parse error', err);
                    }}
                }};
                streamSource.onerror = () => {{
                    list.innerHTML = '<li class="stream-meta" style="color: var(--warn);">Stream disconnected.</li>';
                    if (streamSource) {{
                        streamSource.close();
                        streamSource = null;
                    }}
                }};
            }}

            function disconnectStream() {{
                if (streamSource) {{
                    streamSource.close();
                    streamSource = null;
                }}
                const list = document.getElementById('stream-events');
                list.innerHTML = '<li class="stream-meta">Disconnected.</li>';
            }}

            document.getElementById('stream-connect').addEventListener('click', connectStream);
            document.getElementById('stream-disconnect').addEventListener('click', disconnectStream);

            loadStats();
            loadRequests();
            loadSnapshots();
            setInterval(() => {{ loadStats(); loadRequests(); loadSnapshots(); }}, 5000);
        </script>
    </body>
    </html>
    """
