"""ORM model for lakehouse.raw — the landing zone table."""
from __future__ import annotations

from sqlalchemy import (
    BigInteger, Boolean, Column, ForeignKey, Numeric, String, Text, text
)
from sqlalchemy.dialects.postgresql import TIMESTAMPTZ, UUID
from src.models.base import Base


class ScrapeRun(Base):
    """One row per DAG run. All downstream rows reference this for idempotency."""

    __tablename__ = "scrape_run"
    __table_args__ = {"schema": "lakehouse"}

    run_id = Column(
        UUID(as_uuid=True),
        primary_key=True,
        server_default=text("gen_random_uuid()"),
        comment="UUID anchor for all rows produced in this DAG run",
    )
    dag_run_id = Column(String(250), nullable=False, unique=True)
    started_at = Column(TIMESTAMPTZ, nullable=False)
    finished_at = Column(TIMESTAMPTZ, nullable=True)
    status = Column(
        String(20),
        nullable=False,
        server_default="running",
        comment="running | completed | failed",
    )
    total_rows_raw = Column(BigInteger, nullable=True)
    notes = Column(Text, nullable=True)


class Raw(Base):
    """Exact scraper output. Partitioned by month via DDL (not mapped here)."""

    __tablename__ = "raw"
    __table_args__ = {"schema": "lakehouse"}

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    run_id = Column(
        UUID(as_uuid=True),
        ForeignKey("lakehouse.scrape_run.run_id"),
        nullable=False,
        index=True,
    )
    title = Column(Text, nullable=False)
    discount_price = Column(Numeric(10, 2), nullable=True)
    original_price = Column(Numeric(10, 2), nullable=True)
    brand = Column(String(100), nullable=True)
    rating = Column(Numeric(3, 2), nullable=True, comment="NULL for sites that do not expose ratings")
    has_rating = Column(Boolean, nullable=False, server_default="false", comment="Explicit flag — avoids ambiguous NULL semantics in queries")
    link = Column(Text, nullable=True)
    free_freight = Column(Boolean, nullable=False, server_default="false")
    category = Column(String(30), nullable=False)
    website = Column(String(50), nullable=False)
    scraped_at = Column(TIMESTAMPTZ, nullable=False)
    is_duplicate = Column(Boolean, nullable=False, server_default="false")
