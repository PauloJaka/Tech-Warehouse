"""Unit tests for src/scrapers/price_parser.py."""
from __future__ import annotations

from decimal import Decimal

import pytest

from src.scrapers.price_parser import parse_brl_price


class TestParseBrlPrice:
    """Tests for BRL price string parsing."""

    def test_brl_format_thousands_dot_decimal_comma(self):
        """Standard BRL format: 1.299,90."""
        assert parse_brl_price("1.299,90") == Decimal("1299.90")

    def test_brl_format_decimal_comma_only(self):
        """BRL decimal-only: 899,00."""
        assert parse_brl_price("899,00") == Decimal("899.00")

    def test_us_format_decimal_dot(self):
        """US format also accepted: 899.00."""
        assert parse_brl_price("899.00") == Decimal("899.00")

    def test_with_currency_symbol(self):
        """Strip R$ and non-breaking space."""
        assert parse_brl_price("R$ 1.299,90") == Decimal("1299.90")

    def test_with_nbsp(self):
        """Non-breaking space variant."""
        assert parse_brl_price("R\xa0 1.299,90") is not None

    def test_none_input(self):
        """None returns None."""
        assert parse_brl_price(None) is None

    def test_empty_string(self):
        """Empty string returns None."""
        assert parse_brl_price("") is None

    def test_implausible_price_rejected(self):
        """Price >= 100000 is rejected as implausible."""
        assert parse_brl_price("100.000,00") is None

    def test_zero_price_rejected(self):
        """Zero price is rejected."""
        assert parse_brl_price("0,00") is None

    def test_non_numeric_returns_none(self):
        """Non-numeric string returns None."""
        assert parse_brl_price("Sem preço") is None

    def test_integer_price(self):
        """Integer price string."""
        assert parse_brl_price("899") == Decimal("899")
