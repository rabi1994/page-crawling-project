# Crawler High-Level Design

## Core Flow
- **Dashboard (FastAPI)** accepts crawl requests, schedules recurring jobs, exposes stats/metrics, and serves a minimal UI with controls (queue, pause/resume, listen, download).
- **Producer/Tasks** publish crawl messages to RabbitMQ; scheduler loop re-enqueues active interval requests.
- **Worker (Consumer)** reads tasks, fetches pages with change detection (hash), saves HTML snapshots to disk, and records results/status to Postgres.
- **Postgres** stores crawl requests/results; **Redis (cache module)** accelerates stats/list endpoints.
- **Prometheus metrics** exposed by worker; dashboard aggregates DB counts for scraping.

## Storage Layout
- Snapshots live under `HTML_STORAGE_PATH/<host>/<host>-<crawlId>-<timestamp>.html`; change detection skips saving when content hash matches the previous run.
- Crawl request state (intervals, last change/run, snapshot path, content hash) kept in `crawl_requests`; run history in `crawl_results`.

## Change Listening
- Listening sets/updates `interval_seconds` and `is_active` for a crawl; scheduler requeues on cadence.
- First listen call triggers an immediate crawl, then future runs fire at the chosen interval until paused.

## APIs (selected)
- `POST /requests` create crawl (optionally interval).
- `POST /requests/{id}/listen` enable/change recurring change checks.
- `POST /requests/{id}/{pause|resume|trigger}` manage cadence; `GET /requests/{id}` status.
- `GET /requests/{id}/download` stream latest snapshot (validated under `HTML_STORAGE_PATH`).
- `POST /requests/bulk` upload URLs.

## UI (dashboard `/`)
- Forms to submit single/bulk URLs.
- Table with actions: Listen (prompt interval), Pause/Resume, Download snapshot.
- Live stats and recent runs refreshed on a 5s poll.

## Operational Notes
- Scale by adding worker replicas (RabbitMQ queue is durable; tasks ack after persistence).
- Configure env via `.env` (`LISTEN_INTERVAL_SECONDS`, storage paths, ports, DB/broker creds).
- Metrics endpoints: worker `/metrics` (Prometheus client); dashboard `/metrics` (DB-derived gauges).
