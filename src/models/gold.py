"""ORM model for lakehouse.gold_product — classified, analytics-ready."""
from __future__ import annotations

from sqlalchemy import BigInteger, Boolean, Column, ForeignKey, Numeric, SmallInteger, String, Text
from sqlalchemy.dialects.postgresql import TIMESTAMPTZ, UUID
from src.models.base import Base


class GoldProduct(Base):
    """Silver record with business classification applied.

    Specifics field values by category:
      Notebook:    Gamer | Gamer-Without GPU | Casual | Macbook | Outros
      Smartphone:  iPhone | Gamer | Casual | Reserva | Outros
      TV:          (model-based)
      Tablet:      iPad | Gamer | Casual | Outros
      Smartwatch:  (model-based)
    """

    __tablename__ = "gold_product"
    __table_args__ = {"schema": "lakehouse"}

    id = Column(BigInteger, ForeignKey("lakehouse.silver_product.id"), primary_key=True)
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
    model_name = Column(String(100), nullable=True)
    cpu = Column(String(100), nullable=True)
    gpu = Column(String(100), nullable=True)
    ram_gb = Column(SmallInteger, nullable=True)
    storage_gb = Column(SmallInteger, nullable=True)
    screen_size_inches = Column(Numeric(4, 1), nullable=True)
    resolution = Column(String(30), nullable=True)
    display_technology = Column(String(30), nullable=True)
    scraped_at = Column(TIMESTAMPTZ, nullable=False)
    classified_at = Column(TIMESTAMPTZ, nullable=False)
    # Gold classifications
    specifics = Column(String(30), nullable=True)
    cpu_category = Column(String(60), nullable=True, comment="Only meaningful for Notebook category")
