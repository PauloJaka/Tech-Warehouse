"""Database connection factory.

Single source of truth for SQLAlchemy engine creation.
All ingestion modules import get_engine() from here — never create engines directly.

The engine uses a connection pool (pool_size=3, max_overflow=2) appropriate for
the Celery worker environment where each Airflow task is a separate process.
"""
from __future__ import annotations

from functools import lru_cache

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    """Return the cached SQLAlchemy engine for the lakehouse database.

    Uses lru_cache so one engine is created per worker process.
    Pool settings are conservative to respect the 1 GB RAM constraint.
    """
    from src.config.settings import Settings
    s = Settings()
    url = (
        f"postgresql+psycopg2://{s.db_user}:{s.db_password}"
        f"@{s.db_host}:{s.db_port}/{s.db_name}"
    )
    return create_engine(
        url,
        pool_size=3,
        max_overflow=2,
        pool_pre_ping=True,
        pool_recycle=1800,
        echo=False,
    )
