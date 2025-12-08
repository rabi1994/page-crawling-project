# Crawler Flows (Quick Deck)

## Setup & Boot
- Copy env: `cp .env.example .env` (adjust ports/secrets if needed).
- Install deps: `pip install -r requirements.txt -r dev-requirements.txt`.
- Start stack: `docker compose up --build` (RabbitMQ, Postgres, worker, dashboard-api, dashboard-ui). Or run locally: `python -m crawler.consumer` and `uvicorn crawler.dashboard:app --reload`.
- Open UI: `http://localhost:8080` (served by nginx, proxies API to dashboard-api at `/api`).

## Core Flow (one-time crawl)
1) Submit URL via UI (Queue once) or API `POST /requests` with `{ "url": "https://example.com" }`.
2) Dashboard writes a `crawl_requests` row, enqueues a task, and the worker picks it up from RabbitMQ.
3) Worker fetches HTML, hashes content for change detection, saves snapshot to `HTML_STORAGE_PATH/<host>/<host>-<id>-<timestamp>.html`, records `crawl_results`, updates `crawl_requests` status/location_path/hash.
4) UI auto-refresh shows status, last run time, and a Download link if a snapshot exists.

## Listening / Change Detection
1) In UI, click **Listen** (or API `POST /requests/{id}/listen` with `interval_seconds`). This sets/updates `interval_seconds`, marks the request active, and triggers an immediate crawl.
2) Scheduler loop re-enqueues the crawl every interval; worker skips saving when content hash matches previous run, updates `last_change_at` on changes.
3) Snapshots section lists folders (hosts) vertically; expand to see files and download any version.

## Bulk & Controls
- Bulk: upload CSV/TXT via UI (or `POST /requests/bulk`) to enqueue many URLs with a shared interval.
- Trigger: `POST /requests/{id}/trigger` forces a run now.
- Pause/Resume: `POST /requests/{id}/pause` / `resume` flip `is_active` and next-run behavior.
- Status: `GET /requests/{id}` → `Accepted | Running | Error | Complete | Not-Found`.

## Where the Code Runs
- API: `crawler/dashboard.py` (FastAPI routes + JSON endpoints).
- UI: `ui/index.html` (static, served by nginx in `dashboard-ui` container; calls API at `/api`).
- Tasks: `crawler/tasks.py` (enqueue) and `crawler/scheduler.py` (interval loop).
- Worker: `crawler/consumer.py` (fetch, hash, save HTML, write DB rows).
- Storage: `crawler/services/snapshots.py` (scan saved files); DB models in `crawler/models.py`.
- Metrics: worker `/metrics`; dashboard `/metrics` aggregates DB counts.

## Automation / Tests
- Quick tests: `pytest tests/test_snapshots.py` (verifies snapshot scanning ordering and empty-root).
- Full automation script (logs go to `artifacts/test-results`): `pwsh ./scripts/run_automation.ps1`.
- Clean artifacts: script removes old results each run; add more tests under `tests/` as needed.

## Failure Handling
- Worker exceptions mark request `Error` and persist `last_error`; UI surfaces the message.
- Missing/unknown IDs return `404 {"crawl_id": "...", "status": "Not-Found"}`.
- Snapshot download validates the path is inside `HTML_STORAGE_PATH` and exists; otherwise 404/400.
