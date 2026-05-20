"""ORM model for lakehouse.silver_product — NLP-enriched, integer specs."""
from __future__ import annotations

from sqlalchemy import BigInteger, Boolean, Column, ForeignKey, Numeric, SmallInteger, String, Text
from sqlalchemy.dialects.postgresql import TIMESTAMPTZ, UUID
from src.models.base import Base


class SilverProduct(Base):
    """Bronze record enriched by SpaCy NER extraction.

    Integer columns (ram_gb, storage_gb) replace the legacy varchar variants
    so ML features are directly usable without parsing.
    """

    __tablename__ = "silver_product"
    __table_args__ = {"schema": "lakehouse"}

    id = Column(BigInteger, ForeignKey("lakehouse.bronze_product.id"), primary_key=True)
    run_id = Column(UUID(as_uuid=True), nullable=False, index=True)
    product_key = Column(String(64), nullable=True, index=True)
    title = Column(Text, nullable=False)
    category = Column(String(30), nullable=False, index=True)
    website = Column(String(50), nullable=False)
    brand = Column(String(100), nullable=True)
    discount_price = Column(Numeric(10, 2), nullable=True)
    original_price = Column(Numeric(10, 2), nullable=True)
    rating = Column(Numeric(3, 2), nullable=True)
    has_rating = Column(Boolean, nullable=False, server_default="false")
    free_freight = Column(Boolean, nullable=True)
    link = Column(Text, nullable=True)
    scraped_at = Column(TIMESTAMPTZ, nullable=False)
    # NLP extraction results
    model_name = Column(String(100), nullable=True)
    cpu = Column(String(100), nullable=True)
    gpu = Column(String(100), nullable=True)
    ram_gb = Column(SmallInteger, nullable=True, comment="Integer GB — never varchar")
    storage_gb = Column(SmallInteger, nullable=True, comment="Integer GB — 1 TB stored as 1024")
    screen_size_inches = Column(Numeric(4, 1), nullable=True)
    resolution = Column(String(30), nullable=True)
    display_technology = Column(String(30), nullable=True)
    nlp_confidence = Column(Numeric(4, 3), nullable=True)
    ner_model_version = Column(String(30), nullable=True, comment="Version of NER model used — supports model registry (Q8)")
    processed_at = Column(TIMESTAMPTZ, nullable=False)
    # dual_sim intentionally OMITTED — never populated, dropped per plan Q7
