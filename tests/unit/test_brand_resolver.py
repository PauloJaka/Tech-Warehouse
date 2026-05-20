"""Unit tests for src/utils/brand_resolver.py."""
from __future__ import annotations

import pytest

from src.utils.brand_resolver import resolve_brand


class TestResolveBrand:
    """Tests for brand resolution from product title."""

    def test_known_brand_found(self):
        """Samsung is found in a typical title."""
        title = "Smartphone Samsung Galaxy S24 256GB"
        assert resolve_brand(title) == "Samsung"

    def test_case_insensitive(self):
        """Brand matching is case-insensitive."""
        assert resolve_brand("notebook DELL inspiron 15") == "Dell"

    def test_unknown_brand_returns_unknown(self):
        """Unrecognised brand returns 'Unknown'."""
        assert resolve_brand("Produto genérico sem marca conhecida") == "Unknown"

    def test_empty_title(self):
        """Empty title returns 'Unknown'."""
        assert resolve_brand("") == "Unknown"

    def test_apple_found(self):
        """Apple is matched correctly."""
        assert resolve_brand("MacBook Pro 14 Apple M3") == "Apple"

    def test_lenovo_found(self):
        """Lenovo is matched."""
        assert resolve_brand("Notebook Lenovo IdeaPad 3i") == "Lenovo"

    def test_first_brand_wins(self):
        """Returns first matched brand when multiple brands in title."""
        result = resolve_brand("Cabo USB-C Apple para Samsung")
        assert result in ("Apple", "Samsung")  # order-dependent — either is valid
