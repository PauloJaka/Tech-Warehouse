"""Bronze transformation — title normalisation utility.

The actual bronze loading is in src/ingestion/bronze_loader.py.
This module exposes the normalise_title function for reuse.
"""
from __future__ import annotations
import unicodedata


def normalise_title(title: str) -> str:
    """Lowercase, strip combining accents, collapse whitespace.

    Args:
        title: Raw product title from scraper.

    Returns:
        NLP-ready normalised title string.
    """
    nfkd = unicodedata.normalize("NFKD", title)
    no_accent = "".join(c for c in nfkd if not unicodedata.combining(c))
    return " ".join(no_accent.lower().split())
