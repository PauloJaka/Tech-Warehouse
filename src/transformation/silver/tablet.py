"""Tablet-specific NER post-processing helpers."""
from __future__ import annotations


def validate_ram_gb(ram_gb: int | None) -> int | None:
    """Accept only realistic RAM values for tablets (1–16 GB)."""
    if ram_gb is None:
        return None
    return ram_gb if 1 <= ram_gb <= 16 else None


def validate_storage_gb(storage_gb: int | None) -> int | None:
    """Accept only realistic storage values for tablets (8 GB – 1 TB = 1024 GB)."""
    if storage_gb is None:
        return None
    return storage_gb if 8 <= storage_gb <= 1024 else None


def is_ipad(title: str) -> bool:
    """Return True if the product title mentions iPad."""
    return "ipad" in title.lower()
