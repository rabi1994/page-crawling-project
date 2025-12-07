# System flows

This describes how crawl requests move through the system, how statuses change, and how the UI/API interact.

## 1) One-time crawl
1. User submits a URL via the dashboard form or `POST /requests` with `{ "url": "<url>" }`.
2. Dashboard writes a `CrawlRequest` row with `status=Accepted` and publishes a RabbitMQ message containing `crawl_id` + URL.
3. Worker consumes the message, sets the request to `Running`, fetches the page, saves the HTML to `HTML_STORAGE_PATH`, stores a `CrawlResult` row, and updates the request to `Complete` (or `Error` with `last_error`).
4. Dashboard polls `GET /requests` or `GET /requests/{id}` to show live status; Prometheus metrics are exposed from the worker at `/metrics`.

## 2) Recurring crawl
1. User submits a URL with an interval (e.g., `{ "url": "<url>", "interval_seconds": 300 }`).
2. Dashboard creates the request, sets `next_run_at`, publishes an initial message, and the scheduler loop keeps checking for due requests every few seconds.
3. When due, the scheduler marks the request `Accepted`, publishes another message, and bumps `next_run_at`.
4. Worker runs and updates the status as in the one-time flow; the request stays active for future runs.

## 3) Status lifecycle
- `Accepted` → request received and pending in the queue.
- `Running` → worker has started processing.
- `Complete` → finished successfully; `location_path` points to saved HTML.
- `Error` → failed; `last_error` contains the reason.
- `Not-Found` → status query for an unknown `crawl_id`.

Status checks hit Postgres only; they do not trigger new fetches or external load.

## 4) Data + storage
- `CrawlRequest` tracks the intent, schedule, and current status.
- `CrawlResult` stores each execution (including repeats) plus timing, status code, and optional error.
- HTML snapshots are saved under `data/html` (configurable via `HTML_STORAGE_PATH`) and are referenced by `location_path`.

## 5) Scaling and separation of concerns
- Producers (dashboard/API) only enqueue; they never fetch pages.
- Workers are stateless consumers; scale them horizontally with `docker compose up --scale worker=N`.
- RabbitMQ provides back-pressure; Postgres holds state; the dashboard reads/writes state and offers a thin scheduler.
