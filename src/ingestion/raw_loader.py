"""Raw layer ingestion — landing zone for scraped data.

Responsibilities:
1. create_scrape_run() — creates the scrape_run anchor row, returns run_id.
2. load_scrape_batch() — deduplicates by (title, website), writes to raw.
3. validate_batch_result() — fails loudly if a site returned 0 rows.
4. finalize_scrape_run() — sets status and total_rows on completion.
"""
from __future__ import annotations

import hashlib
import logging
import uuid
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text

from src.ingestion.connection import get_engine

logger = logging.getLogger(__name__)


def create_scrape_run(dag_run_id: str) -> str:
    """Insert a scrape_run row and return its UUID string.

    Args:
        dag_run_id: Airflow's context['dag_run'].run_id string.

    Returns:
        run_id UUID as a string (stored in XCom, referenced by all downstream tasks).
    """
    engine = get_engine()
    run_id = str(uuid.uuid4())
    now = datetime.now(tz=timezone.utc)

    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO lakehouse.scrape_run (run_id, dag_run_id, started_at, status)
                VALUES (:run_id, :dag_run_id, :started_at, 'running')
                ON CONFLICT (dag_run_id) DO NOTHING
            """),
            {"run_id": run_id, "dag_run_id": dag_run_id, "started_at": now},
        )
        # If ON CONFLICT triggered, fetch the existing run_id
        row = conn.execute(
            text("SELECT run_id::text FROM lakehouse.scrape_run WHERE dag_run_id = :dag_run_id"),
            {"dag_run_id": dag_run_id},
        ).fetchone()
        if row:
            run_id = row[0]

    logger.info("Scrape run created: run_id=%s dag_run_id=%s", run_id, dag_run_id)
    return run_id


def load_scrape_batch(df: pd.DataFrame, run_id: str, site_name: str) -> int:
    """Deduplicate df and insert into lakehouse.raw.

    Deduplication: a row is marked is_duplicate=True if (lower(title), website)
    already exists in the current batch. Cross-run deduplication happens in bronze.

    Args:
        df: DataFrame from scraper.scrape() with columns:
            title, discount_price, original_price, brand, rating, has_rating,
            link, free_freight, category, website, scraped_at
        run_id: UUID string from create_scrape_run().
        site_name: Site name for logging.

    Returns:
        Number of rows inserted (including duplicates marked is_duplicate=True).
    """
    if df.empty:
        logger.warning("Empty DataFrame for site %s — nothing to insert", site_name)
        return 0

    engine = get_engine()
    df = df.copy()
    df["run_id"] = run_id

    # Mark intra-batch duplicates
    df["_title_lower"] = df["title"].str.lower().str.strip()
    df["is_duplicate"] = df.duplicated(subset=["_title_lower", "website"], keep="first")
    df.drop(columns=["_title_lower"], inplace=True)

    # Ensure required columns
    for col in ["discount_price", "original_price", "rating"]:
        if col not in df.columns:
            df[col] = None
    if "has_rating" not in df.columns:
        df["has_rating"] = False
    if "free_freight" not in df.columns:
        df["free_freight"] = False

    # Convert scraped_at to datetime if string
    if df["scraped_at"].dtype == object:
        df["scraped_at"] = pd.to_datetime(df["scraped_at"], utc=True)

    insert_df = df[[
        "run_id", "title", "discount_price", "original_price", "brand",
        "rating", "has_rating", "link", "free_freight", "category",
        "website", "scraped_at", "is_duplicate",
    ]]

    insert_df.to_sql(
        name="raw",
        schema="lakehouse",
        con=engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=500,
    )

    total = len(insert_df)
    dupes = int(insert_df["is_duplicate"].sum())
    logger.info("Inserted %d rows (%d duplicates) for %s", total, dupes, site_name)
    return total


def validate_batch_result(result: dict) -> None:
    """Raise ValueError if a site returned 0 rows.

    Args:
        result: Dict with keys 'site' (str) and 'rows' (int).
    """
    if result.get("rows", 0) == 0:
        raise ValueError(
            f"Site {result.get('site', '?')} returned 0 rows. "
            "Check CSS selectors, site availability, and network access."
        )


def finalize_scrape_run(run_id: str, status: str, total_rows: int) -> None:
    """Update scrape_run status on completion or failure.

    Args:
        run_id: UUID string.
        status: 'completed' or 'failed'.
        total_rows: Total rows inserted across all sites.
    """
    engine = get_engine()
    now = datetime.now(tz=timezone.utc)
    with engine.begin() as conn:
        conn.execute(
            text("""
                UPDATE lakehouse.scrape_run
                SET status = :status,
                    finished_at = :finished_at,
                    total_rows_raw = :total_rows
                WHERE run_id = :run_id::uuid
            """),
            {"status": status, "finished_at": now, "total_rows": total_rows, "run_id": run_id},
        )
    logger.info("Scrape run %s finalised: status=%s total_rows=%d", run_id, status, total_rows)
