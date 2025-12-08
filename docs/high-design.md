# High Design: Components & Interactions

## Overview
This system is a distributed web crawler composed of workers, a scheduler, a dashboard API, and a standalone UI. It orchestrates crawling via RabbitMQ, persists data in Postgres, caches hot paths in Redis, and exposes metrics and live streams for observability.

## Components
- **Dashboard API (`crawler/dashboard.py`)**
  - FastAPI service exposing crawl submission, status, SSE live stream, health/ready, and metrics.
  - Reads/writes Postgres; caches stats/lists in Redis; publishes tasks via RabbitMQ indirectly through `enqueue_crawl`.
  - Rate-limits clients (per-IP fixed window).
- **Dashboard UI (`ui/index.html` via nginx)**
  - Static frontend, proxies API calls through `/api`.
  - Shows stats, requests grid (actions: listen/pause/resume/download), snapshots browser, and host-filtered live stream.
- **Scheduler (`crawler/scheduler.py`)**
  - Periodically finds due interval requests in Postgres and enqueues them to RabbitMQ.
- **Worker (`crawler/consumer.py`)**
  - Consumes tasks from RabbitMQ, fetches pages (with retry/backoff), detects changes, saves HTML snapshots, and persists results/status to Postgres.
  - Exposes Prometheus metrics on `/metrics`.
- **Producer (`crawler/producer.py`)**
  - CLI to publish crawl tasks into RabbitMQ (one-off or bulk).
- **Storage/Infra**
  - **Postgres**: crawl_requests, crawl_results.
  - **Redis**: caching for stats/request lists.
  - **RabbitMQ**: durable queue `crawl_tasks`.
  - **Filesystem**: snapshots under `HTML_STORAGE_PATH/<host>/...`.

## Data Flows
1) **Submit**: UI/API `POST /requests` → DB row (crawl_requests) → enqueue task via RabbitMQ.
2) **Consume**: Worker reads queue → fetch page (retry/backoff) → change detection → save HTML → write crawl_results + update crawl_requests → invalidate Redis cache → metrics emitted.
3) **Recurring**: Scheduler scans Postgres for due interval requests → enqueue to RabbitMQ.
4) **Status/UI**: Dashboard API reads Postgres (cached) for stats/lists; UI polls and renders tables/cards.
5) **Snapshots**: Dashboard lists `HTML_STORAGE_PATH` folders/files for browsing/downloading.
6) **Streaming**: SSE `/stream/results` tails new crawl_results (optionally filtered by host, with `since_id`).

## Interactions (Who Talks to Whom)
- UI → Dashboard API (HTTP/SSE) via nginx proxy.
- Dashboard API → Postgres (SQLAlchemy), Redis (cache), RabbitMQ (through `enqueue_crawl`), filesystem (snapshot downloads).
- Scheduler → Postgres (select due requests) → RabbitMQ (enqueue).
- Worker → RabbitMQ (consume), Target websites (HTTP GET with retry), Filesystem (save HTML), Postgres (persist results/requests), Prometheus (metrics).
- Producer → RabbitMQ (publish tasks).

## Operational Notes
- Health: `/health`; Readiness: `/ready`; Metrics: `/metrics` (API and worker).
- Rate limiting: fixed window per IP (configurable in `dashboard.py`).
- Backoff: RabbitMQ connection retries (`broker.py`), HTTP fetch retries (`consumer.py`).
- CI: GitHub Actions workflow runs pytest on push/PR.
- Env: `.env`/`.env.example` configure ports, queues, DB, Redis, RabbitMQ, listen/stream intervals.
