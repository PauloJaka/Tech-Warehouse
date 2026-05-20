"""Integration tests for src/ingestion/raw_loader.py.

These tests require a live PostgreSQL connection with the lakehouse schema.
Set DB_HOST, DB_USER, DB_PASSWORD, DB_NAME, DB_PORT environment variables.
Skip with: pytest -m 'not integration'
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pandas as pd
import pytest

pytestmark = pytest.mark.integration


@pytest.fixture
def sample_df() -> pd.DataFrame:
    """Minimal valid DataFrame matching the raw table schema."""
    return pd.DataFrame([
        {
            "title": "Notebook Test ACER Aspire 15 8GB 512GB",
            "discount_price": 2499.99,
            "original_price": 2999.99,
            "brand": "ACER",
            "rating": None,
            "has_rating": False,
            "link": "https://example.com/product/1",
            "free_freight": True,
            "category": "Notebook",
            "website": "TestSite",
            "scraped_at": datetime.now(tz=timezone.utc).isoformat(),
        }
    ])


@pytest.mark.integration
def test_create_scrape_run_returns_uuid():
    """create_scrape_run should return a valid UUID string."""
    from src.ingestion.raw_loader import create_scrape_run
    dag_run_id = f"test_run_{uuid.uuid4().hex}"
    run_id = create_scrape_run(dag_run_id)
    assert isinstance(run_id, str)
    assert len(run_id) == 36  # UUID format with hyphens


@pytest.mark.integration
def test_load_scrape_batch_inserts_rows(sample_df):
    """load_scrape_batch should insert rows and return count."""
    from src.ingestion.raw_loader import create_scrape_run, load_scrape_batch
    dag_run_id = f"test_batch_{uuid.uuid4().hex}"
    run_id = create_scrape_run(dag_run_id)
    count = load_scrape_batch(sample_df, run_id, "TestSite")
    assert count == 1


@pytest.mark.integration
def test_load_scrape_batch_empty_df_returns_zero():
    """Empty DataFrame should return 0 without error."""
    from src.ingestion.raw_loader import create_scrape_run, load_scrape_batch
    dag_run_id = f"test_empty_{uuid.uuid4().hex}"
    run_id = create_scrape_run(dag_run_id)
    count = load_scrape_batch(pd.DataFrame(), run_id, "TestSite")
    assert count == 0


def test_validate_batch_result_passes_with_rows():
    """validate_batch_result should not raise when rows > 0."""
    from src.ingestion.raw_loader import validate_batch_result
    validate_batch_result({"site": "TestSite", "rows": 100})  # should not raise


def test_validate_batch_result_raises_on_zero():
    """validate_batch_result should raise ValueError when rows == 0."""
    from src.ingestion.raw_loader import validate_batch_result
    with pytest.raises(ValueError, match="0 rows"):
        validate_batch_result({"site": "TestSite", "rows": 0})
