from contextlib import contextmanager

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import sessionmaker

from crawler.config import settings

engine = create_engine(settings.database_url, echo=False, future=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False, future=True)


@contextmanager
def get_session():
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


def init_db(base_metadata) -> None:
    base_metadata.create_all(bind=engine)
    _ensure_columns()


def _ensure_columns() -> None:
    """Lightweight, idempotent column backfill for existing databases."""
    inspector = inspect(engine)

    def _add_column_if_missing(table: str, column: str, ddl: str) -> None:
        cols = {col["name"] for col in inspector.get_columns(table)}
        if column not in cols:
            with engine.begin() as conn:
                conn.execute(text(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {ddl};"))

    # CrawlRequest additions
    _add_column_if_missing("crawl_requests", "last_content_hash", "TEXT")
    _add_column_if_missing("crawl_requests", "last_change_at", "TIMESTAMPTZ")

    # CrawlResult additions
    _add_column_if_missing("crawl_results", "change_detected", "BOOLEAN")
