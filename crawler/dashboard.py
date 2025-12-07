import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from uuid import uuid4

from fastapi import Depends, FastAPI, File, Form, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.orm import Session
from prometheus_client import CollectorRegistry, Gauge, CONTENT_TYPE_LATEST, generate_latest

from crawler.config import settings
from crawler.db import get_session, init_db
from crawler.models import Base, CrawlRequest, CrawlResult, STATUS_ACCEPTED, STATUS_RUNNING
from crawler.tasks import enqueue_crawl
from crawler.services import crawls

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

app = FastAPI(title="Crawler Dashboard", version="0.2.0")


def _get_session() -> Session:
    with get_session() as session:
        yield session


class CreateRequest(BaseModel):
    url: str = Field(..., description="URL to crawl")
    interval_seconds: Optional[int] = Field(None, description="How often to re-crawl (seconds)")


def _normalize_urls_from_text(text: str) -> List[str]:
    # Accept CSV or newline-separated URLs.
    raw_parts = text.replace(",", "\n").splitlines()
    urls: List[str] = []
    for part in raw_parts:
        candidate = part.strip()
        if candidate:
            urls.append(candidate)
    return urls


@app.on_event("startup")
async def _startup() -> None:
    init_db(Base.metadata)


@app.get("/health")
def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.get("/stats")
def stats(session: Session = Depends(_get_session)) -> Dict[str, Any]:
    return crawls.get_stats(session)


@app.get("/metrics")
def metrics(session: Session = Depends(_get_session)) -> Response:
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
    req = crawls.create_request(session, payload.url, payload.interval_seconds)
    enqueue_crawl(req.id, req.url, run_id=req.id)
    logger.info("Accepted crawl %s url=%s interval=%s", req.id, req.url, req.interval_seconds)
    return {"crawl_id": req.id, "status": req.status}


@app.post("/requests/bulk")
async def create_requests_bulk(
    file: UploadFile = File(...),
    interval_seconds: Optional[int] = Form(None),
    session: Session = Depends(_get_session),
) -> JSONResponse:
    content = await file.read()
    try:
        text = content.decode("utf-8", errors="ignore")
    except Exception:
        return JSONResponse(status_code=400, content={"error": "Could not read file"})

    urls = _normalize_urls_from_text(text)
    if not urls:
        return JSONResponse(status_code=400, content={"error": "No URLs found in file"})

    requests_added = crawls.bulk_create_requests(session, urls, interval_seconds)
    for req in requests_added:
        enqueue_crawl(req.id, req.url, run_id=req.id)

    return JSONResponse(content={"submitted": len(requests_added), "crawl_ids": [r.id for r in requests_added]})


@app.get("/requests")
def list_requests(session: Session = Depends(_get_session)) -> List[Dict[str, Any]]:
    return crawls.list_requests(session)


@app.get("/requests/{crawl_id}")
def request_status(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    req = crawls.get_request(session, crawl_id)
    if not req:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    return JSONResponse(content=crawls.serialize_request(req))


@app.post("/requests/{crawl_id}/trigger")
def trigger_request(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    result = crawls.trigger_request(session, crawl_id)
    if not result:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    req = crawls.get_request(session, crawl_id)
    if req:
        enqueue_crawl(crawl_id, req.url, run_id=crawl_id)
    return JSONResponse(content=result)


@app.post("/requests/{crawl_id}/pause")
def pause_request(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    result = crawls.pause_request(session, crawl_id)
    if not result:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    return JSONResponse(content=result)


@app.post("/requests/{crawl_id}/resume")
def resume_request(crawl_id: str, session: Session = Depends(_get_session)) -> JSONResponse:
    result = crawls.resume_request(session, crawl_id)
    if not result:
        return JSONResponse(status_code=404, content={"crawl_id": crawl_id, "status": "Not-Found"})
    req = crawls.get_request(session, crawl_id)
    if req:
        enqueue_crawl(crawl_id, req.url, run_id=crawl_id)
    return JSONResponse(content=result)


@app.get("/", response_class=HTMLResponse)
def index() -> str:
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
                padding: 24px;
                display: flex;
                align-items: center;
                justify-content: space-between;
            }}
            .pill {{
                background: var(--card);
                border: 1px solid rgba(255,255,255,0.08);
                padding: 6px 12px;
                border-radius: 999px;
                color: var(--muted);
                font-size: 13px;
                letter-spacing: 0.01em;
            }}
            h1 {{
                margin: 0;
                font-weight: 700;
                letter-spacing: -0.02em;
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
            .label {{
                color: var(--muted);
                font-size: 13px;
                margin-bottom: 6px;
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
                border: 1px solid rgba(255,255,255,0.14);
                padding: 6px 10px;
                border-radius: 8px;
                cursor: pointer;
                font-size: 12px;
                margin-right: 6px;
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
            <div>
                <h1>Crawl Control</h1>
                <div class="pill">RabbitMQ queue: {settings.crawl_queue}</div>
            </div>
            <div class="pill">DB: PostgreSQL • Metrics: /metrics</div>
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
        <footer>Expose Prometheus from the worker at port {settings.metrics_port} and add Grafana if you want richer dashboards.</footer>
        <script>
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
                    tbody.insertAdjacentHTML('beforeend', `
                        <tr>
                            <td style="font-family: monospace;">${{req.id}}</td>
                            <td>${{req.url}}</td>
                            <td><span class="chip ${{statusClass}}">● ${{req.status}}</span></td>
                            <td>${{interval}}</td>
                            <td>${{req.is_active ? 'yes' : 'no'}}</td>
                            <td>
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
                        const res = await fetch(`/requests/${'{'}id{'}'}/${'{'}action{'}'}`, {{ method: 'POST' }});
                        if (!res.ok) {{
                            alert('Action failed');
                        }} else {{
                            loadRequests();
                        }}
                    }});
                }});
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

            loadStats();
            loadRequests();
            setInterval(() => {{ loadStats(); loadRequests(); }}, 5000);
        </script>
    </body>
    </html>
    """
