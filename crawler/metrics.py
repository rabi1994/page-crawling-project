from prometheus_client import Counter, Gauge, Histogram, start_http_server

TASKS_TOTAL = Counter(
    "crawler_tasks_total",
    "Total crawl tasks processed by status",
    labelnames=("status",),
)

TASK_DURATION = Histogram(
    "crawler_task_duration_seconds",
    "Time spent fetching and persisting a page",
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 15, 30, 60),
)

LAST_SUCCESS_TS = Gauge(
    "crawler_last_success_timestamp",
    "Unix time of the last successful crawl",
)


def start_metrics_server(port: int) -> None:
    start_http_server(port)
