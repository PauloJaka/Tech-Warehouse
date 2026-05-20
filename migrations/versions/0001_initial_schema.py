"""Initial lakehouse schema — scrape_run, raw, bronze, silver, gold tables.

Revision ID: 0001
Create Date: 2026-05-12
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import TIMESTAMPTZ, UUID

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Create lakehouse schema and all initial tables."""
    op.execute("CREATE SCHEMA IF NOT EXISTS lakehouse")
    op.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")  # for gen_random_uuid()

    # scrape_run
    op.create_table(
        "scrape_run",
        sa.Column("run_id", UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("dag_run_id", sa.String(250), nullable=False, unique=True),
        sa.Column("started_at", TIMESTAMPTZ, nullable=False),
        sa.Column("finished_at", TIMESTAMPTZ, nullable=True),
        sa.Column("status", sa.String(20), nullable=False, server_default="running"),
        sa.Column("total_rows_raw", sa.BigInteger, nullable=True),
        sa.Column("notes", sa.Text, nullable=True),
        schema="lakehouse",
    )
    op.create_check_constraint(
        "ck_scrape_run_status",
        "scrape_run",
        "status IN ('running', 'completed', 'failed')",
        schema="lakehouse",
    )

    # raw (partitioned by scraped_at — partitions created by maintenance DAG)
    op.create_table(
        "raw",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("run_id", UUID(as_uuid=True),
                  sa.ForeignKey("lakehouse.scrape_run.run_id"), nullable=False),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("discount_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("original_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("brand", sa.String(100), nullable=True),
        sa.Column("rating", sa.Numeric(3, 2), nullable=True),
        sa.Column("has_rating", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("link", sa.Text, nullable=True),
        sa.Column("free_freight", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("category", sa.String(30), nullable=False),
        sa.Column("website", sa.String(50), nullable=False),
        sa.Column("scraped_at", TIMESTAMPTZ, nullable=False),
        sa.Column("is_duplicate", sa.Boolean, nullable=False, server_default="false"),
        schema="lakehouse",
    )
    op.create_index("ix_raw_run_id", "raw", ["run_id"], schema="lakehouse")
    op.create_index("ix_raw_scraped_at", "raw", ["scraped_at"], schema="lakehouse")

    # bronze_product
    op.create_table(
        "bronze_product",
        sa.Column("id", sa.BigInteger,
                  sa.ForeignKey("lakehouse.raw.id"), primary_key=True),
        sa.Column("run_id", UUID(as_uuid=True), nullable=False),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("title_normalized", sa.Text, nullable=False),
        sa.Column("discount_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("original_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("brand", sa.String(100), nullable=True),
        sa.Column("rating", sa.Numeric(3, 2), nullable=True),
        sa.Column("has_rating", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("link", sa.Text, nullable=True),
        sa.Column("free_freight", sa.Boolean, nullable=False),
        sa.Column("category", sa.String(30), nullable=False),
        sa.Column("website", sa.String(50), nullable=False),
        sa.Column("scraped_at", TIMESTAMPTZ, nullable=False),
        sa.Column("product_key", sa.String(64), nullable=True),
        sa.Column("is_new_product", sa.Boolean, nullable=True),
        schema="lakehouse",
    )
    op.create_index("ix_bronze_category_website", "bronze_product",
                    ["category", "website"], schema="lakehouse")
    op.create_index("ix_bronze_product_key", "bronze_product",
                    ["product_key"], schema="lakehouse")

    # silver_product
    op.create_table(
        "silver_product",
        sa.Column("id", sa.BigInteger,
                  sa.ForeignKey("lakehouse.bronze_product.id"), primary_key=True),
        sa.Column("run_id", UUID(as_uuid=True), nullable=False),
        sa.Column("product_key", sa.String(64), nullable=True),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("category", sa.String(30), nullable=False),
        sa.Column("website", sa.String(50), nullable=False),
        sa.Column("brand", sa.String(100), nullable=True),
        sa.Column("discount_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("original_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("rating", sa.Numeric(3, 2), nullable=True),
        sa.Column("has_rating", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("free_freight", sa.Boolean, nullable=True),
        sa.Column("link", sa.Text, nullable=True),
        sa.Column("scraped_at", TIMESTAMPTZ, nullable=False),
        sa.Column("model_name", sa.String(100), nullable=True),
        sa.Column("cpu", sa.String(100), nullable=True),
        sa.Column("gpu", sa.String(100), nullable=True),
        sa.Column("ram_gb", sa.SmallInteger, nullable=True),
        sa.Column("storage_gb", sa.SmallInteger, nullable=True),
        sa.Column("screen_size_inches", sa.Numeric(4, 1), nullable=True),
        sa.Column("resolution", sa.String(30), nullable=True),
        sa.Column("display_technology", sa.String(30), nullable=True),
        sa.Column("nlp_confidence", sa.Numeric(4, 3), nullable=True),
        sa.Column("ner_model_version", sa.String(30), nullable=True),
        sa.Column("processed_at", TIMESTAMPTZ, nullable=False),
        schema="lakehouse",
    )
    op.create_index("ix_silver_product_key", "silver_product",
                    ["product_key"], schema="lakehouse")
    op.create_index("ix_silver_category_website", "silver_product",
                    ["category", "website"], schema="lakehouse")

    # gold_product
    op.create_table(
        "gold_product",
        sa.Column("id", sa.BigInteger,
                  sa.ForeignKey("lakehouse.silver_product.id"), primary_key=True),
        sa.Column("run_id", UUID(as_uuid=True), nullable=False),
        sa.Column("product_key", sa.String(64), nullable=True),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("category", sa.String(30), nullable=False),
        sa.Column("website", sa.String(50), nullable=False),
        sa.Column("brand", sa.String(100), nullable=True),
        sa.Column("discount_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("original_price", sa.Numeric(10, 2), nullable=True),
        sa.Column("rating", sa.Numeric(3, 2), nullable=True),
        sa.Column("has_rating", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("free_freight", sa.Boolean, nullable=True),
        sa.Column("link", sa.Text, nullable=True),
        sa.Column("model_name", sa.String(100), nullable=True),
        sa.Column("cpu", sa.String(100), nullable=True),
        sa.Column("gpu", sa.String(100), nullable=True),
        sa.Column("ram_gb", sa.SmallInteger, nullable=True),
        sa.Column("storage_gb", sa.SmallInteger, nullable=True),
        sa.Column("screen_size_inches", sa.Numeric(4, 1), nullable=True),
        sa.Column("resolution", sa.String(30), nullable=True),
        sa.Column("display_technology", sa.String(30), nullable=True),
        sa.Column("scraped_at", TIMESTAMPTZ, nullable=False),
        sa.Column("specifics", sa.String(30), nullable=True),
        sa.Column("cpu_category", sa.String(60), nullable=True),
        sa.Column("classified_at", TIMESTAMPTZ, nullable=False),
        schema="lakehouse",
    )
    op.create_index("ix_gold_product_key", "gold_product",
                    ["product_key"], schema="lakehouse")
    op.create_index("ix_gold_category_specifics", "gold_product",
                    ["category", "specifics"], schema="lakehouse")


def downgrade() -> None:
    """Drop all lakehouse tables in reverse dependency order."""
    op.drop_table("gold_product", schema="lakehouse")
    op.drop_table("silver_product", schema="lakehouse")
    op.drop_table("bronze_product", schema="lakehouse")
    op.drop_table("raw", schema="lakehouse")
    op.drop_table("scrape_run", schema="lakehouse")
