from sqlalchemy import Boolean, Column, DateTime, Float, Integer, String, Text, func
from sqlalchemy.orm import declarative_base

Base = declarative_base()

STATUS_ACCEPTED = "Accepted"
STATUS_RUNNING = "Running"
STATUS_ERROR = "Error"
STATUS_COMPLETE = "Complete"


class CrawlRequest(Base):
    __tablename__ = "crawl_requests"

    id = Column(String(64), primary_key=True, index=True)
    url = Column(Text, nullable=False)
    status = Column(String(32), nullable=False, default=STATUS_ACCEPTED)
    interval_seconds = Column(Integer, nullable=True)
    next_run_at = Column(DateTime(timezone=True), nullable=True)
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    location_path = Column(Text, nullable=True)
    last_error = Column(Text, nullable=True)
    last_content_hash = Column(Text, nullable=True)
    last_change_at = Column(DateTime(timezone=True), nullable=True)
    is_active = Column(Boolean, nullable=False, default=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class CrawlResult(Base):
    __tablename__ = "crawl_results"

    id = Column(Integer, primary_key=True, index=True)
    crawl_id = Column(String(64), nullable=True, index=True)
    run_id = Column(String(128), nullable=True, index=True)
    url = Column(Text, nullable=False)
    status_code = Column(Integer, nullable=True)
    title = Column(Text, nullable=True)
    content_length = Column(Integer, nullable=True)
    duration_ms = Column(Float, nullable=True)
    error = Column(Text, nullable=True)
    html_path = Column(Text, nullable=True)
    change_detected = Column(Boolean, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
