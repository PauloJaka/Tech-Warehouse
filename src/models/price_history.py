"""ORM model for lakehouse.dim_product and lakehouse.fact_price_history.

These two tables are the core of the time-series price prediction system.
dim_product provides stable product identity across scrape runs.
fact_price_history stores one price observation per (product, run) with
pre-computed time-series features for ML consumption.
"""
from __future__ import annotations

from sqlalchemy import (
    BigInteger, Boolean, Column, ForeignKey, Integer, Numeric,
    SmallInteger, String, Text, UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import DATE, TIMESTAMPTZ, UUID
from src.models.base import Base


class DimProduct(Base):
    """Stable product dimension.

    product_key = SHA256(lower(model_name) + '|' + lower(category))[:32]
    Populated after Silver NLP so model_name is available.
    first_seen_at / last_seen_at track product lifecycle.
    """

    __tablename__ = "dim_product"
    __table_args__ = {"schema": "lakehouse"}

    product_id = Column(BigInteger, primary_key=True, autoincrement=True)
    product_key = Column(String(64), nullable=False, unique=True, index=True)
    title_canonical = Column(Text, nullable=False)
    category = Column(String(30), nullable=False, index=True)
    website = Column(String(50), nullable=False)
    brand = Column(String(100), nullable=True)
    # NLP-enriched (updated when Silver runs)
    model_name = Column(String(100), nullable=True, index=True)
    cpu = Column(String(100), nullable=True)
    gpu = Column(String(100), nullable=True)
    ram_gb = Column(SmallInteger, nullable=True)
    storage_gb = Column(SmallInteger, nullable=True)
    screen_size_inches = Column(Numeric(4, 1), nullable=True)
    resolution = Column(String(30), nullable=True)
    display_technology = Column(String(30), nullable=True)
    # Gold classification (updated when Gold runs)
    specifics = Column(String(30), nullable=True)
    cpu_category = Column(String(60), nullable=True)
    # Lifecycle
    first_seen_at = Column(TIMESTAMPTZ, nullable=False)
    last_seen_at = Column(TIMESTAMPTZ, nullable=False)
    is_active = Column(Boolean, nullable=False, server_default="true")
    link_latest = Column(Text, nullable=True)


class FactPriceHistory(Base):
    """One price observation per (product, scrape run).

    Derived time-series features are computed at write time using LAG() window
    functions so the ML pipeline reads clean integers/booleans — never raw SQL.

    Brazilian seasonal features (days_to_black_friday, days_to_natal) provide
    commercial calendar context that strongly influences e-commerce pricing.

    UNIQUE (product_id, run_id) ensures idempotent re-runs via ON CONFLICT DO NOTHING.
    """

    __tablename__ = "fact_price_history"
    __table_args__ = (
        UniqueConstraint("product_id", "run_id", name="uq_price_history_product_run"),
        {"schema": "lakehouse"},
    )

    history_id = Column(BigInteger, primary_key=True, autoincrement=True)
    product_id = Column(
        BigInteger,
        ForeignKey("lakehouse.dim_product.product_id"),
        nullable=False,
        index=True,
    )
    run_id = Column(
        UUID(as_uuid=True),
        ForeignKey("lakehouse.scrape_run.run_id"),
        nullable=False,
    )
    scraped_at = Column(TIMESTAMPTZ, nullable=False, index=True)
    # Price observations
    discount_price = Column(Numeric(10, 2), nullable=True)
    original_price = Column(Numeric(10, 2), nullable=True)
    free_freight = Column(Boolean, nullable=False, server_default="false")
    rating = Column(Numeric(3, 2), nullable=True)
    has_rating = Column(Boolean, nullable=False, server_default="false")
    # Derived time-series features (computed via LAG at write time)
    discount_pct = Column(Numeric(5, 2), nullable=True, comment="(original - discount) / original * 100")
    price_vs_prev = Column(Numeric(10, 2), nullable=True, comment="Absolute change vs previous observation")
    pct_change_vs_prev = Column(Numeric(7, 4), nullable=True, comment="% change vs previous observation")
    is_price_drop = Column(Boolean, nullable=True)
    is_price_spike = Column(Boolean, nullable=True)
    # Time dimension features for ML
    scraped_date = Column(DATE, nullable=False, index=True)
    day_of_week = Column(SmallInteger, nullable=False, comment="0=Monday, 6=Sunday")
    week_of_year = Column(SmallInteger, nullable=False)
    month_of_year = Column(SmallInteger, nullable=False)
    is_weekend = Column(Boolean, nullable=False)
    is_month_end = Column(Boolean, nullable=False)
    # Brazilian commercial calendar features
    days_to_black_friday = Column(Integer, nullable=True, comment="Negative if Black Friday has passed in this scrape cycle")
    days_to_natal = Column(Integer, nullable=True, comment="Days to 25 December; negative if past")
    # Observation sequence
    observation_number = Column(Integer, nullable=False, comment="nth time this product has been observed")
