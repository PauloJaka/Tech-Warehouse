"""Notebook-specific NER post-processing helpers.

The NERRunner in ner_runner.py handles the generic extraction loop.
This module provides notebook-specific validation helpers used after
the NER pass to correct or constrain extracted values.
"""
from __future__ import annotations
import re

# MacBook regex — NER sometimes misses Apple model names
_MACBOOK_RE = re.compile(r"macbook\s+(\w+)", re.IGNORECASE)
_MACBOOK_CHIP_RE = re.compile(r"\b(m[1-4](?:\s+(?:pro|max|ultra))?)\b", re.IGNORECASE)


def validate_cpu(cpu: str | None) -> str | None:
    """Truncate CPU string to 100 chars max."""
    return cpu[:100] if cpu else None


def validate_ram_gb(ram_gb: int | None) -> int | None:
    """Accept only realistic RAM values for notebooks (2–128 GB)."""
    if ram_gb is None:
        return None
    return ram_gb if 2 <= ram_gb <= 128 else None


def validate_storage_gb(storage_gb: int | None) -> int | None:
    """Accept only realistic SSD values (16 GB – 8 TB = 8192 GB)."""
    if storage_gb is None:
        return None
    return storage_gb if 16 <= storage_gb <= 8192 else None


def detect_macbook_model(title: str) -> tuple[str | None, str | None]:
    """Return (model_name, cpu) for MacBook titles using regex fallback.

    Returns (None, None) if the title does not mention MacBook.
    """
    if "macbook" not in title.lower():
        return None, None
    m_model = _MACBOOK_RE.search(title)
    model_name = f"MacBook {m_model.group(1)}" if m_model else "MacBook"
    m_chip = _MACBOOK_CHIP_RE.search(title)
    cpu = m_chip.group(1) if m_chip else None
    return model_name, cpu
