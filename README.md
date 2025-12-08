# Distributed crawler skeleton

Python-based crawler that uses RabbitMQ for task distribution, Postgres for storage, and a small dashboard for visibility. The main process is a RabbitMQ consumer so workers can scale horizontally.

## Stack
- Python 3.11
- RabbitMQ (message broker)
- PostgreSQL (persistence)
- FastAPI dashboard (metrics + run counts)
- Prometheus client metrics exposed from the worker (scrape at `/metrics` on port 8001)

## Services
- `rabbitmq`: broker with management UI on `:15672`.
- `db`: Postgres database.
- `worker`: consumes crawl tasks from RabbitMQ, fetches pages, stores results, and exposes Prometheus metrics.
- `dashboard-api`: FastAPI service for metrics, counts, JSON APIs, SSE stream, and health/readiness.
- `dashboard-ui`: nginx-served static UI that proxies API calls to `dashboard-api`.

## Quick start
1. Copy env template and adjust secrets if needed:
   ```bash
   cp .env.example .env
   ```
2. Build and start the stack:
   ```bash
   docker compose up --build
   ```
3. Publish URLs to crawl:
   ```bash
   docker compose run --rm worker python -m crawler.producer --url https://example.com https://example.org
   # or from a file
   docker compose run --rm worker python -m crawler.producer --file seeds.txt --run-id initial-seed
   ```
4. Observe:
   - Prometheus metrics: `http://localhost:8001/metrics`
   - Readiness: `http://localhost:8000/ready`, liveness: `http://localhost:8000/health`
   - Dashboard API: `http://localhost:8000` (FastAPI, API-only)
   - Dashboard UI (nginx proxied to API): `http://localhost:8080`
   - SSE stream: `GET /stream/results?host=example.com&since_id=0` (use `limit` in tests)
   - RabbitMQ UI: `http://localhost:15672` (guest/guest by default)

## Dashboard and metrics
- Worker exposes Prometheus metrics on `/metrics` (latency histogram, total tasks by status, last success timestamp).
- Dashboard (`crawler/dashboard.py`) aggregates Postgres data into JSON at `/stats`, readiness at `/ready`, health at `/health`, metrics at `/metrics`, and serves an SSE stream at `/stream/results`.
- `run_id` groups a batch of URLs; the dashboard counts unique runs and shows recent batches with success/failure breakdown.
- Dashboard also exposes crawl submission and status APIs:
  - `POST /requests` with `{ "url": "...", "interval_seconds": 300 }` to queue a crawl and optionally repeat it.
  - `POST /requests/bulk` with a multipart `file` (txt/csv of URLs) and optional `interval_seconds` to enqueue many at once.
  - `GET /requests` to list active crawls, `GET /requests/{id}` to check status (Accepted, Running, Error, Complete, Not-Found).
  - `POST /requests/{id}/trigger` to force an immediate run.
  - `POST /requests/{id}/pause` and `/resume` to stop/restart interval crawls (also available as buttons in the UI).
  - The HTML UI is served by `dashboard-ui` and proxies to `/api/...`; paste URLs, set an interval, watch live status, stream results by host, and browse/download snapshots.
- HTML snapshots are written to `data/html` (configurable via `HTML_STORAGE_PATH`) and the completed status includes the saved file path.
- Interval crawls include change detection: the worker hashes page content; if nothing changed since the last run, it skips saving HTML and keeps the last snapshot. When content changes, it updates `location_path` and `last_change_at`.
- Rate limiting: simple per-IP fixed window on the API (default 300 requests/min).
- Statuses:
  - **Accepted**: request received and pending.
  - **Running**: in progress.
  - **Error**: crawl failed; see `last_error`.
  - **Complete**: finished successfully; see `location_path` for the saved HTML.
  - **Not-Found**: status check for an unknown id.
- See `docs/flows.md` for request → queue → worker → status flows (one-time and recurring) and data model notes.
 - Prometheus-format metrics are available from the dashboard at `/metrics` (aggregated from Postgres) in addition to the worker metrics endpoint.

### Port conflicts
- If port 5432 is already used by a host Postgres, set `POSTGRES_EXPOSE_PORT` in `.env` (e.g. `POSTGRES_EXPOSE_PORT=5433`) before `docker compose up`.

## Scaling
- Scale consumers by adding worker replicas:
  ```bash
  docker compose up --scale worker=3
  ```
- The queue is durable and tasks are acknowledged after persistence, so workers can be added/removed safely.

## Local development without containers
- Install Python deps: `pip install -r requirements.txt`
- Run Postgres + RabbitMQ however you prefer (Docker recommended).
- Export environment variables (`.env` is read automatically when running via Docker Compose) and run:
  ```bash
  python -m crawler.consumer
  # in another terminal
  uvicorn crawler.dashboard:app --reload
  ```

## Project layout
- `crawler/consumer.py` - RabbitMQ consumer worker that fetches pages and saves results.
- `crawler/producer.py` - CLI publisher for crawl tasks.
- `crawler/db.py` and `crawler/models.py` - SQLAlchemy engine and models.
- `crawler/dashboard.py` - FastAPI service for metrics, counts, readiness, stream, and JSON APIs (UI served separately).
- `crawler/services/crawl_requests.py` and `crawl_stats.py` - split service layer for requests and stats; `snapshots.py` for filesystem listing.
- `crawler/metrics.py` - Prometheus counters/histograms for tasks and durations.
- `docker-compose.yml` - Broker, DB, worker, and dashboard services.

## Further docs
- `docs/architect.md`: architecture overview.
- `docs/flows.md`: request/queue/worker/status flows.
- `docs/presentation.md`: setup/run flow, APIs, operations quick deck.
- `docs/high-design.md`: component interactions and data flows.

## Using a local Postgres instead of the container
1. Start Postgres on your host (e.g. via Homebrew) and create the user/db:
   ```bash
   createuser crawler --pwprompt
   createdb -O crawler crawldb
   ```
2. In your `.env`, point to the host database:
   ```
   POSTGRES_HOST=host.docker.internal
   POSTGRES_PORT=5432
   ```
3. Bring up only RabbitMQ + app containers with the override that removes the DB dependency:
   ```bash
   docker compose -f docker-compose.yml -f docker-compose.local-db.yml up rabbitmq worker dashboard
   ```
   The worker and dashboard will connect to your local Postgres; the DB container is not started. On Linux, replace `host.docker.internal` with your host IP.
