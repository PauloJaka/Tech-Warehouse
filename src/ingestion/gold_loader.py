"""Gold layer ingestion — classified records and price history.

Reads silver_product for the current run_id/category, applies Gold classification,
writes to gold_product, upserts dim_product, and writes fact_price_history with
derived time-series features computed via LAG() window function.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone

import pandas as pd
from sqlalchemy import text

from src.ingestion.connection import get_engine

logger = logging.getLogger(__name__)


def load_gold(category: str, run_id: str) -> int:
    """Classify silver records and write to gold_product.

    Args:
        category: One of Notebook, Smartphone, TV, Tablet, Smartwatch.
        run_id: UUID string.

    Returns:
        Number of rows inserted into gold_product.
    """
    from src.transformation.gold.classifier import classify_row

    engine = get_engine()
    category_key = category.lower()

    silver_df = pd.read_sql(
        text("""
            SELECT id, run_id::text, product_key, title, category, website,
                   brand, discount_price, original_price, rating, has_rating,
                   free_freight, link, model_name, cpu, gpu, ram_gb, storage_gb,
                   screen_size_inches, resolution, display_technology, scraped_at
            FROM lakehouse.silver_product
            WHERE run_id = :run_id::uuid
              AND LOWER(category) = :category
        """),
        con=engine,
        params={"run_id": run_id, "category": category_key},
    )

    if silver_df.empty:
        logger.info("No silver rows for category=%s run_id=%s", category, run_id)
        return 0

    now = datetime.now(tz=timezone.utc)
    silver_df[["specifics", "cpu_category"]] = silver_df.apply(
        lambda row: pd.Series(classify_row(row, category_key)),
        axis=1,
    )
    silver_df["classified_at"] = now

    insert_df = silver_df[[
        "id", "run_id", "product_key", "title", "category", "website",
        "brand", "discount_price", "original_price", "rating", "has_rating",
        "free_freight", "link", "model_name", "cpu", "gpu", "ram_gb", "storage_gb",
        "screen_size_inches", "resolution", "display_technology",
        "scraped_at", "specifics", "cpu_category", "classified_at",
    ]]

    insert_df.to_sql(
        name="gold_product",
        schema="lakehouse",
        con=engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=500,
    )

    logger.info("Inserted %d gold rows for category=%s run_id=%s", len(insert_df), category, run_id)
    return len(insert_df)


def resolve_dim_product(run_id: str) -> int:
    """UPSERT dim_product from gold_product records for this run.

    Uses ON CONFLICT (product_key) DO UPDATE to refresh last_seen_at and
    NLP/classification fields when a product is observed again.

    Args:
        run_id: UUID string.

    Returns:
        Number of rows upserted.
    """
    engine = get_engine()

    gold_df = pd.read_sql(
        text("""
            SELECT DISTINCT ON (product_key)
                   product_key, title, category, website, brand,
                   model_name, cpu, gpu, ram_gb, storage_gb,
                   screen_size_inches, resolution, display_technology,
                   specifics, cpu_category, link, scraped_at
            FROM lakehouse.gold_product
            WHERE run_id = :run_id::uuid
              AND product_key IS NOT NULL
            ORDER BY product_key, scraped_at DESC
        """),
        con=engine,
        params={"run_id": run_id},
    )

    if gold_df.empty:
        logger.info("No gold rows with product_key for run_id=%s", run_id)
        return 0

    upserted = 0
    with engine.begin() as conn:
        for _, row in gold_df.iterrows():
            conn.execute(
                text("""
                    INSERT INTO lakehouse.dim_product
                        (product_key, title_canonical, category, website, brand,
                         model_name, cpu, gpu, ram_gb, storage_gb,
                         screen_size_inches, resolution, display_technology,
                         specifics, cpu_category, first_seen_at, last_seen_at,
                         is_active, link_latest)
                    VALUES
                        (:product_key, :title, :category, :website, :brand,
                         :model_name, :cpu, :gpu, :ram_gb, :storage_gb,
                         :screen_size_inches, :resolution, :display_technology,
                         :specifics, :cpu_category, :scraped_at, :scraped_at,
                         TRUE, :link)
                    ON CONFLICT (product_key) DO UPDATE SET
                        last_seen_at = EXCLUDED.last_seen_at,
                        model_name = COALESCE(EXCLUDED.model_name, dim_product.model_name),
                        cpu = COALESCE(EXCLUDED.cpu, dim_product.cpu),
                        gpu = COALESCE(EXCLUDED.gpu, dim_product.gpu),
                        ram_gb = COALESCE(EXCLUDED.ram_gb, dim_product.ram_gb),
                        storage_gb = COALESCE(EXCLUDED.storage_gb, dim_product.storage_gb),
                        specifics = COALESCE(EXCLUDED.specifics, dim_product.specifics),
                        cpu_category = COALESCE(EXCLUDED.cpu_category, dim_product.cpu_category),
                        link_latest = EXCLUDED.link_latest,
                        is_active = TRUE
                """),
                row.to_dict(),
            )
            upserted += 1

    logger.info("Upserted %d dim_product rows for run_id=%s", upserted, run_id)
    return upserted


def write_price_history(run_id: str) -> int:
    """Write fact_price_history with derived time-series features.

    Derived features are computed using a LAG() window query over existing
    history for each product. Calendar features (day_of_week, is_weekend, etc.)
    and Brazilian seasonal features (days_to_black_friday, days_to_natal) are
    pre-computed at write time.

    Uses ON CONFLICT (product_id, run_id) DO NOTHING for idempotent retries.

    Args:
        run_id: UUID string.

    Returns:
        Number of rows inserted.
    """
    engine = get_engine()
    rows_inserted = 0

    with engine.begin() as conn:
        result = conn.execute(
            text("""
                INSERT INTO lakehouse.fact_price_history
                    (product_id, run_id, scraped_at,
                     discount_price, original_price, free_freight, rating, has_rating,
                     discount_pct, price_vs_prev, pct_change_vs_prev,
                     is_price_drop, is_price_spike,
                     scraped_date, day_of_week, week_of_year, month_of_year,
                     is_weekend, is_month_end,
                     days_to_black_friday, days_to_natal,
                     observation_number)
                SELECT
                    dp.product_id,
                    g.run_id::uuid,
                    g.scraped_at,
                    g.discount_price,
                    g.original_price,
                    COALESCE(g.free_freight, FALSE),
                    g.rating,
                    COALESCE(g.has_rating, FALSE),
                    -- discount_pct
                    CASE
                        WHEN g.original_price > 0 AND g.discount_price IS NOT NULL
                        THEN ROUND(((g.original_price - g.discount_price) / g.original_price) * 100, 2)
                        ELSE NULL
                    END,
                    -- price_vs_prev
                    g.discount_price - LAG(g.discount_price) OVER w,
                    -- pct_change_vs_prev
                    CASE
                        WHEN LAG(g.discount_price) OVER w > 0
                        THEN ROUND(
                            ((g.discount_price - LAG(g.discount_price) OVER w) /
                             LAG(g.discount_price) OVER w) * 100, 4)
                        ELSE NULL
                    END,
                    -- is_price_drop
                    g.discount_price < LAG(g.discount_price) OVER w,
                    -- is_price_spike (> 5% increase)
                    CASE
                        WHEN LAG(g.discount_price) OVER w > 0
                        THEN ((g.discount_price - LAG(g.discount_price) OVER w) /
                               LAG(g.discount_price) OVER w) > 0.05
                        ELSE FALSE
                    END,
                    -- time dimension features
                    g.scraped_at::date,
                    EXTRACT(DOW FROM g.scraped_at)::smallint,
                    EXTRACT(WEEK FROM g.scraped_at)::smallint,
                    EXTRACT(MONTH FROM g.scraped_at)::smallint,
                    EXTRACT(DOW FROM g.scraped_at) IN (0, 6),
                    -- is_month_end: last 3 days of month
                    EXTRACT(DAY FROM (DATE_TRUNC('month', g.scraped_at) + INTERVAL '1 month - 1 day')) -
                    EXTRACT(DAY FROM g.scraped_at) < 3,
                    -- days_to_black_friday (4th Friday of November)
                    (DATE_TRUNC('year', g.scraped_at) + INTERVAL '10 months' +
                     (4 - EXTRACT(DOW FROM DATE_TRUNC('year', g.scraped_at) + INTERVAL '10 months')) % 7 * INTERVAL '1 day'
                     + INTERVAL '21 days')::date - g.scraped_at::date,
                    -- days_to_natal (December 25)
                    (DATE_TRUNC('year', g.scraped_at) + INTERVAL '11 months 24 days')::date - g.scraped_at::date,
                    -- observation_number
                    ROW_NUMBER() OVER (PARTITION BY dp.product_id ORDER BY g.scraped_at)
                FROM lakehouse.gold_product g
                JOIN lakehouse.dim_product dp ON dp.product_key = g.product_key
                WHERE g.run_id = :run_id::uuid
                  AND g.product_key IS NOT NULL
                WINDOW w AS (PARTITION BY dp.product_id ORDER BY g.scraped_at
                             ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
                ON CONFLICT (product_id, run_id) DO NOTHING
            """),
            {"run_id": run_id},
        )
        rows_inserted = result.rowcount

    logger.info("Inserted %d fact_price_history rows for run_id=%s", rows_inserted, run_id)
    return rows_inserted
