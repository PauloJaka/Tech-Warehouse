"""Silver layer ingestion — NLP-enriched records with integer specs.

Reads bronze_product for the current run_id and category, applies the
NERRunner transformation, computes product_key, and writes to silver_product.
Also updates bronze_product.product_key for the processed rows.
"""
from __future__ import annotations

import hashlib
import logging
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text

from src.ingestion.connection import get_engine

logger = logging.getLogger(__name__)

CATEGORY_TO_MODEL: dict[str, str] = {
    "notebook":   "notebook",
    "smartphone": "smartphone",
    "tv":         "tv",
    "tablet":     "tablet",
    "smartwatch": "smartwatch",
}


def _make_product_key(model_name: str | None, category: str) -> str | None:
    """Compute SHA256(lower(model_name)|lower(category))[:32].

    Returns None if model_name is empty or None (product identity unresolvable).
    """
    if not model_name or not model_name.strip():
        return None
    raw = f"{model_name.lower().strip()}|{category.lower().strip()}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def load_silver(category: str, run_id: str) -> int:
    """Apply NER to bronze records for category/run and write to silver_product.

    Args:
        category: One of Notebook, Smartphone, TV, Tablet, Smartwatch.
        run_id: UUID string.

    Returns:
        Number of rows inserted into silver_product.
    """
    from src.transformation.silver.ner_runner import NERRunner

    engine = get_engine()
    category_key = category.lower()

    bronze_df = pd.read_sql(
        text("""
            SELECT id, run_id::text, title, title_normalized,
                   discount_price, original_price, brand, rating, has_rating,
                   link, free_freight, category, website, scraped_at
            FROM lakehouse.bronze_product
            WHERE run_id = :run_id::uuid
              AND LOWER(category) = :category
        """),
        con=engine,
        params={"run_id": run_id, "category": category_key},
    )

    if bronze_df.empty:
        logger.info("No bronze rows for category=%s run_id=%s", category, run_id)
        return 0

    # Apply NER transformation
    runner = NERRunner(category_key)
    enriched_df = runner.run(bronze_df)

    # Compute product_key from extracted model_name
    enriched_df["product_key"] = enriched_df["model_name"].apply(
        lambda m: _make_product_key(m, category_key)
    )

    now = datetime.now(tz=timezone.utc)
    enriched_df["processed_at"] = now

    insert_df = enriched_df[[
        "id", "run_id", "product_key", "title", "category", "website",
        "brand", "discount_price", "original_price", "rating", "has_rating",
        "free_freight", "link", "scraped_at",
        "model_name", "cpu", "gpu", "ram_gb", "storage_gb",
        "screen_size_inches", "resolution", "display_technology",
        "nlp_confidence", "ner_model_version", "processed_at",
    ]]

    insert_df.to_sql(
        name="silver_product",
        schema="lakehouse",
        con=engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=500,
    )

    # Back-fill product_key into bronze_product for resolved rows
    resolved = enriched_df[enriched_df["product_key"].notna()][["id", "product_key"]]
    if not resolved.empty:
        with engine.begin() as conn:
            for _, row in resolved.iterrows():
                conn.execute(
                    text("UPDATE lakehouse.bronze_product SET product_key = :pk WHERE id = :id"),
                    {"pk": row["product_key"], "id": int(row["id"])},
                )

    logger.info("Inserted %d silver rows for category=%s run_id=%s", len(insert_df), category, run_id)
    return len(insert_df)
