"""ORM model for lakehouse.bronze_product — deduplicated, title-normalised."""
from __future__ import annotations

from sqlalchemy import BigInteger, Boolean, Column, ForeignKey, Numeric, String, Text
from sqlalchemy.dialects.postgresql import TIMESTAMPTZ, UUID
from src.models.base import Base


class BronzeProduct(Base):
    """Deduplicated raw records with normalised title ready for NLP."""

    __tablename__ = "bronze_product"
    __table_args__ = {"schema": "lakehouse"}

    id = Column(BigInteger, ForeignKey("lakehouse.raw.id"), primary_key=True)
    run_id = Column(UUID(as_uuid=True), nullable=False, index=True)
    title = Column(Text, nullable=False)
    title_normalized = Column(Text, nullable=False, comment="Lowercased and stripped — used as NLP input")
    discount_price = Column(Numeric(10, 2), nullable=True)
    original_price = Column(Numeric(10, 2), nullable=True)
    brand = Column(String(100), nullable=True)
    rating = Column(Numeric(3, 2), nullable=True)
    has_rating = Column(Boolean, nullable=False, server_default="false")
    link = Column(Text, nullable=True)
    free_freight = Column(Boolean, nullable=False)
    category = Column(String(30), nullable=False, index=True)
    website = Column(String(50), nullable=False, index=True)
    scraped_at = Column(TIMESTAMPTZ, nullable=False)
    product_key = Column(String(64), nullable=True, index=True, comment="SHA256(model_name|category)[:32] — populated after Silver NLP")
    is_new_product = Column(Boolean, nullable=True, comment="TRUE if product_key is new in dim_product")
