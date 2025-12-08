import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass
class Settings:
    rabbit_host: str = os.getenv("RABBITMQ_HOST", "localhost")
    rabbit_port: int = int(os.getenv("RABBITMQ_PORT", "5672"))
    rabbit_user: str = os.getenv("RABBITMQ_USERNAME", "guest")
    rabbit_password: str = os.getenv("RABBITMQ_PASSWORD", "guest")
    crawl_queue: str = os.getenv("CRAWL_QUEUE", "crawl_tasks")

    postgres_user: str = os.getenv("POSTGRES_USER", "crawler")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "changeme")
    postgres_db: str = os.getenv("POSTGRES_DB", "crawldb")
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))

    metrics_port: int = int(os.getenv("METRICS_PORT", "8001"))
    dashboard_port: int = int(os.getenv("DASHBOARD_PORT", "8000"))
    request_timeout: int = int(os.getenv("REQUEST_TIMEOUT_SECONDS", "10"))
    user_agent: str = os.getenv("USER_AGENT", "DistributedCrawler/0.1")
    html_storage_path: str = os.getenv("HTML_STORAGE_PATH", "data/html")
    default_listen_interval_seconds: int = int(os.getenv("LISTEN_INTERVAL_SECONDS", "300"))

    redis_host: str = os.getenv("REDIS_HOST", "localhost")
    redis_port: int = int(os.getenv("REDIS_PORT", "6379"))
    redis_db: int = int(os.getenv("REDIS_DB", "0"))
    cache_ttl_seconds: int = int(os.getenv("CACHE_TTL_SECONDS", "60"))
    cache_max_keys: int = int(os.getenv("CACHE_MAX_KEYS", "100000"))

    scheduler_enabled: bool = os.getenv("SCHEDULER_ENABLED", "false").lower() == "true"
    stream_poll_seconds: float = float(os.getenv("STREAM_POLL_SECONDS", "2"))

    @property
    def database_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:"
            f"{self.postgres_password}@{self.postgres_host}:"
            f"{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()
