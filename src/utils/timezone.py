"""UTC and BRT timezone helpers.

All timestamps stored in the database use UTC (TIMESTAMPTZ).
BRT (America/Sao_Paulo) is used only for logging and schedule configuration.
Replaces the legacy datetime.now() - timedelta(hours=3) pattern entirely.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pendulum

BRT = pendulum.timezone("America/Sao_Paulo")


def now_utc() -> datetime:
    """Return the current time as a timezone-aware UTC datetime.

    Use this for all database timestamp columns.
    """
    return datetime.now(tz=timezone.utc)


def now_brt() -> pendulum.DateTime:
    """Return the current time in BRT (handles DST automatically).

    Use only for logging and display — never for DB storage.
    """
    return pendulum.now(BRT)


def to_utc(dt: datetime) -> datetime:
    """Convert any aware datetime to UTC."""
    return dt.astimezone(timezone.utc)
