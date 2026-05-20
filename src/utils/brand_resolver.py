"""Brand resolution from product title.

Matches product titles against the known_brands list (case-insensitive).
Returns 'Unknown' when no match is found — never an empty string.

The brands list mirrors the original dags/utils/utils.py known_brands
with additional entries for completeness.
"""
from __future__ import annotations

KNOWN_BRANDS: list[str] = [
    "ACER", "ASUS", "Samsung", "Dell", "Apple", "HP", "Lenovo", "Sony",
    "Motorola", "Xiaomi", "HUAWEI", "LG", "Panasonic", "Philips", "TCL",
    "Hisense", "Multilaser", "Positivo", "Intelbras", "Semp", "AOC",
    "Corsair", "Razer", "MSI", "Gigabyte", "Kingston", "SanDisk",
    "Western Digital", "Seagate", "Intel", "AMD", "NVIDIA", "Realme",
    "OnePlus", "Oppo", "Vivo", "ZTE", "Nokia", "Alcatel", "Garmin",
    "Fitbit", "Amazfit", "Fossil", "Casio", "Tag Heuer", "Michael Kors",
    "Honor", "Nothing", "Itel", "Anker", "Logitech", "Microsoft",
    "Google", "Amazon", "Huawei", "Redmi", "Poco", "Realme",
    "JBL", "Bose", "Sennheiser", "Jabra", "Plantronics",
    "Epson", "Brother", "Canon", "HP", "Lexmark",
    "Dynabook", "Toshiba", "Fujitsu", "NEC",
    "Meizu", "Tecno", "Infinix", "Doogee",
]

# Deduplicate preserving order
_BRANDS_DEDUP: list[str] = list(dict.fromkeys(KNOWN_BRANDS))
_BRANDS_LOWER: list[tuple[str, str]] = [(b.lower(), b) for b in _BRANDS_DEDUP]


def resolve_brand(title: str) -> str:
    """Return the first known brand found in *title* (case-insensitive).

    Args:
        title: Product title string from the scraper.

    Returns:
        Matched brand in its canonical casing, or 'Unknown'.
    """
    if not title:
        return "Unknown"
    title_lower = title.lower()
    for brand_lower, brand_canonical in _BRANDS_LOWER:
        if brand_lower in title_lower:
            return brand_canonical
    return "Unknown"
