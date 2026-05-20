"""BRL price string normaliser.

Centralises all price-string-to-Decimal conversion so every scraper uses
the same logic. Handles the common Brazilian number format (thousands dot,
decimal comma) and strips currency symbols.

Examples:
    parse_brl_price("1.299,90")  -> Decimal("1299.90")
    parse_brl_price("R$ 899,00") -> Decimal("899.00")
    parse_brl_price("899.00")    -> Decimal("899.00")
    parse_brl_price(None)        -> None
    parse_brl_price("99999999")  -> None  (implausible price rejected)
"""
from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation

_DIGITS_RE = re.compile(r"[\d.,]+")
_MAX_PRICE = Decimal("99999.99")


def parse_brl_price(text: str | None) -> Decimal | None:
    """Convert a BRL price string to Decimal, or None if unparseable/implausible.

    Args:
        text: Raw price string from the page, e.g. "1.299,90" or "R$ 899".

    Returns:
        Decimal price value, or None.
    """
    if not text:
        return None

    text = str(text).strip()
    # Strip currency symbol and whitespace variants
    text = text.replace("R$", "").replace("\xa0", "").strip()

    match = _DIGITS_RE.search(text.replace(" ", ""))
    if not match:
        return None

    raw = match.group()

    # Detect BRL format (thousands='.', decimal=',') vs US format
    if "," in raw and "." in raw:
        # "1.299,90" → BRL format
        raw = raw.replace(".", "").replace(",", ".")
    elif "," in raw:
        # "1299,90" → BRL decimal-only
        raw = raw.replace(",", ".")
    # else already "1299.90"

    try:
        value = Decimal(raw)
    except InvalidOperation:
        return None

    if value <= Decimal("0") or value > _MAX_PRICE:
        return None

    return value
