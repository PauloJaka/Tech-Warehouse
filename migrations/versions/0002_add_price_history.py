"""Add dim_product and fact_price_history tables for time-series price tracking.

Revision ID: 0002
Create Date: 2026-05-12
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import DATE, TIMESTAMPTZ, UUID

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add dim_product and fact_price_history."""

    # dim_product — stable product identity across runs
    op.create_table(
        "dim_product",
        sa.Column("product_id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("product_key", sa.String(64), nullable=False, unique=True),
        sa.Column("title_canonical", sa.Text, nullable=False),
        sa.Column("category", sa.String(30), nullable=False),
        sa.Column("website", sa.String(50), nullable=False),
        sa.Column("brand", sa.String(100), nullable=True),
        sa.Column("model_name", sa.String(100), nullable=True),
        sa.Column("cpu", sa.String(100), nullable=True),
        sa.Column("gpu", sa.String(100), nullable=True),
        sa.Column("ram_gb", sa.SmallInteger, nullable=True),
        sa.Column("storage_gb", sa.SmallInteger, nullable=True),
        sa.Column("screen_size_inches", sa.Numeric(4, 1), nullable=True),
        sa.Column("resolution", sa.String(30), nullable=True),
        sa.Column("display_technology", sa.String(30), nullable=True),
        sa.Column("specifics", sa.String(30), nullable=True),
        sa.Column("cpu_category", sa.String(60), nullable=True),
        sa.Column("first_seen_at", TIMESTAMPTZ, nullable=False),
        sa.Column("last_seen_at", TIMESTAMPTZ, nullable=False),
        sa.Column("is_active", sa.Boolean, nullable=False, server_default="true"),
        sa.Column("link_latest", sa.Text, nullable=True),
        schema="lakehouse",
    )
    op.create_index("ix_dim_product_key", "dim_product",
                    ["product_key"], schema="lakehouse")
    op.create_index("ix_dim_product_model", "dim_product",
                    ["model_name"], schema="lakehouse")
    op.create_index("ix_dim_category_brand", "dim_product",
                    ["category", "brand"], schema="lakehouse")

    # fact_price_history — one row per (product, scrape run)
    op.create_table(
        "fact_price_history",
        sa.Column("history_id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("product_id", sa.BigInteger,
                  sa.ForeignKey("lakehouse.dim_product.product_id"),
                  nullable=False),
        sa.Column("run_id", UUID(as_uuid=True),
                  sa.ForeignKey("lakehouse.scrape_run.run_id"),
                  nullable=False),
        sa.Column("scraped_at", TIMESTAMPTZ, nullable=False),
        sa.Column("discount_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("original_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("free_freight", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("rating", sa.Numeric(3, 2), nullable=True),
        sa.Column("has_rating", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("discount_pct", sa.Numeric(5, 2), nullable=True),
        sa.Column("price_vs_prev", sa.Numeric(10, 2), nullable=True),
        sa.Column("pct_change_vs_prev", sa.Numeric(7, 4), nullable=True),
        sa.Column("is_price_drop", sa.Boolean, nullable=True),
        sa.Column("is_price_spike", sa.Boolean, nullable=True),
        sa.Column("scraped_date", DATE, nullable=False),
        sa.Column("day_of_week", sa.SmallInteger, nullable=False),
        sa.Column("week_of_year", sa.SmallInteger, nullable=False),
        sa.Column("month_of_year", sa.SmallInteger, nullable=False),
        sa.Column("is_weekend", sa.Boolean, nullable=False),
        sa.Column("is_month_end", sa.Boolean, nullable=False),
        sa.Column("days_to_black_friday", sa.Integer, nullable=True),
        sa.Column("days_to_natal", sa.Integer, nullable=True),
        sa.Column("observation_number", sa.Integer, nullable=False),
        sa.UniqueConstraint("product_id", "run_id",
                            name="uq_price_history_product_run"),
        schema="lakehouse",
    )
    op.create_index("ix_fph_product_scraped", "fact_price_history",
                    ["product_id", "scraped_at"], schema="lakehouse")
    op.create_index("ix_fph_date_product", "fact_price_history",
                    ["scraped_date", "product_id"], schema="lakehouse")


def downgrade() -> None:
    """Drop fact_price_history and dim_product."""
    op.drop_table("fact_price_history", schema="lakehouse")
    op.drop_table("dim_product", schema="lakehouse")
