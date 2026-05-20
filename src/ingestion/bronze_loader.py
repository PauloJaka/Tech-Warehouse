"""Bronze layer ingestion — deduplicated, title-normalised records.

Reads from lakehouse.raw for the current run_id, removes cross-run duplicates
(by lower(title) + website), normalises titles for NLP input, and writes to
lakehouse.bronze_product.
"""
from __future__ import annotations

import logging
import unicodedata

import pandas as pd
from sqlalchemy import text

from src.ingestion.connection import get_engine

logger = logging.getLogger(__name__)


def _normalise_title(title: str) -> str:
    """Lowercase, strip accents, collapse whitespace — NLP-ready title."""
    nfkd = unicodedata.normalize("NFKD", title)
    no_accent = "".join(c for c in nfkd if not unicodedata.combining(c))
    return " ".join(no_accent.lower().split())


def process_bronze(run_id: str) -> int:
    """Read new raw rows for run_id, deduplicate cross-run, write to bronze_product.

    Cross-run deduplication: if (lower(title), website) already exists in
    bronze_product from a previous run, the row is skipped (not inserted).
    This preserves the first-seen product as the canonical record.

    Args:
        run_id: UUID string from scrape_run.

    Returns:
        Number of rows inserted into bronze_product.
    """
    engine = get_engine()

    raw_df = pd.read_sql(
        text("""
            SELECT id, run_id::text, title, discount_price, original_price,
                   brand, rating, has_rating, link, free_freight,
                   category, website, scraped_at
            FROM lakehouse.raw
            WHERE run_id = :run_id::uuid
              AND is_duplicate = FALSE
        """),
        con=engine,
        params={"run_id": run_id},
    )

    if raw_df.empty:
        logger.warning("No non-duplicate raw rows found for run_id=%s", run_id)
        return 0

    raw_df["title_normalized"] = raw_df["title"].apply(_normalise_title)
    raw_df["product_key"] = None  # populated after Silver NLP

    # Cross-run dedup: exclude titles already in bronze from previous runs
    existing = pd.read_sql(
        text("""
            SELECT LOWER(title) AS title_lower, website
            FROM lakehouse.bronze_product
            WHERE run_id != :run_id::uuid
        """),
        con=engine,
        params={"run_id": run_id},
    )

    if not existing.empty:
        raw_df["_title_lower"] = raw_df["title"].str.lower()
        existing_set = set(zip(existing["title_lower"], existing["website"]))
        mask = raw_df.apply(
            lambda r: (r["_title_lower"], r["website"]) not in existing_set, axis=1
        )
        raw_df = raw_df[mask].drop(columns=["_title_lower"])

    if raw_df.empty:
        logger.info("All rows already exist in bronze — nothing new to insert")
        return 0

    insert_df = raw_df[[
        "id", "run_id", "title", "title_normalized",
        "discount_price", "original_price", "brand", "rating", "has_rating",
        "link", "free_freight", "category", "website", "scraped_at", "product_key",
    ]]

    insert_df.to_sql(
        name="bronze_product",
        schema="lakehouse",
        con=engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=500,
    )

    logger.info("Inserted %d rows into bronze_product for run_id=%s", len(insert_df), run_id)
    return len(insert_df)
