"""Gold classification dispatcher.

classify_row() is the single entry point called by gold_loader.py.
It dispatches to the correct category classifier and returns
(specifics, cpu_category) as a tuple.

Classification logic matches the original business rules exactly:
  Notebook:    Gamer > Gamer-Without GPU > Casual > Macbook > Outros
  Smartphone:  iPhone > Gamer > Casual > Reserva > Outros
  TV:          model-based → specifics only (no cpu_category)
  Tablet:      iPad > Casual > Outros
  Smartwatch:  model-based → specifics only
"""
from __future__ import annotations

import pandas as pd


def classify_row(row: pd.Series, category: str) -> tuple[str | None, str | None]:
    """Return (specifics, cpu_category) for *row* given *category*.

    Args:
        row: A row from silver_product DataFrame.
        category: Lowercase category string.

    Returns:
        Tuple (specifics, cpu_category). cpu_category is None for non-notebooks.
    """
    if category == "notebook":
        return _classify_notebook(row)
    elif category == "smartphone":
        return _classify_smartphone(row), None
    elif category == "tv":
        return _classify_tv(row), None
    elif category == "tablet":
        return _classify_tablet(row), None
    elif category == "smartwatch":
        return _classify_smartwatch(row), None
    return None, None


# ---------------------------------------------------------------------------
# Notebook
# ---------------------------------------------------------------------------

_HIGH_END_CPU_RE = None  # lazy-loaded


def _get_high_end_cpu_re():
    global _HIGH_END_CPU_RE
    if _HIGH_END_CPU_RE is None:
        import re
        _HIGH_END_CPU_RE = re.compile(
            r"\b(core\s+i[579]|ryzen\s+[579]|r[579])\b", re.IGNORECASE
        )
    return _HIGH_END_CPU_RE


def _classify_notebook(row: pd.Series) -> tuple[str, str]:
    """Classify notebook and return (specifics, cpu_category)."""
    title = str(row.get("title", "")).lower()
    gpu = row.get("gpu")
    cpu = str(row.get("cpu", "") or "")
    ram_gb = row.get("ram_gb") or 0
    storage_gb = row.get("storage_gb") or 0
    price = float(row.get("discount_price") or 0)

    # MacBook first (brand identity overrides spec-based classification)
    if "macbook" in title:
        specifics = "Macbook"
    # Gamer: has discrete GPU
    elif gpu and str(gpu).strip():
        specifics = "Gamer"
    # Gamer-Without GPU: high-end CPU + decent specs
    elif _get_high_end_cpu_re().search(cpu) and ram_gb >= 8 and storage_gb >= 256:
        specifics = "Gamer-Without GPU"
    # Casual: budget-friendly with adequate RAM
    elif price < 2500 and ram_gb >= 8:
        specifics = "Casual"
    else:
        specifics = "Outros"

    cpu_category = _classify_cpu(cpu)
    return specifics, cpu_category


def _classify_cpu(cpu: str) -> str:
    """Return a human-readable CPU category label."""
    import re
    cpu_lower = cpu.lower()
    if re.search(r"core\s+i9|i9[-\s]", cpu_lower):
        return "Intel Core i9"
    elif re.search(r"core\s+i7|i7[-\s]", cpu_lower):
        return "Intel Core i7"
    elif re.search(r"core\s+i5|i5[-\s]", cpu_lower):
        return "Intel Core i5"
    elif re.search(r"core\s+i3|i3[-\s]", cpu_lower):
        return "Intel Core i3"
    elif re.search(r"ryzen\s+9|r9[-\s]", cpu_lower):
        return "AMD Ryzen 9"
    elif re.search(r"ryzen\s+7|r7[-\s]", cpu_lower):
        return "AMD Ryzen 7"
    elif re.search(r"ryzen\s+5|r5[-\s]", cpu_lower):
        return "AMD Ryzen 5"
    elif re.search(r"ryzen\s+3|r3[-\s]", cpu_lower):
        return "AMD Ryzen 3"
    elif re.search(r"celeron|pentium|atom", cpu_lower):
        return "Intel Celeron/Pentium"
    elif re.search(r"m[1-4](?:\s+(?:pro|max|ultra))?", cpu_lower):
        return "Apple Silicon"
    elif cpu.strip():
        return "Other"
    return "Unknown"


# ---------------------------------------------------------------------------
# Smartphone
# ---------------------------------------------------------------------------

def _classify_smartphone(row: pd.Series) -> str:
    title = str(row.get("title", "")).lower()
    ram_gb = row.get("ram_gb") or 0
    price = float(row.get("discount_price") or 0)

    if "iphone" in title:
        return "iPhone"
    elif ram_gb >= 6:
        return "Gamer"
    elif price <= 1800 and ram_gb >= 4:
        return "Casual"
    elif price <= 1200:
        return "Reserva"
    return "Outros"


# ---------------------------------------------------------------------------
# TV
# ---------------------------------------------------------------------------

def _classify_tv(row: pd.Series) -> str:
    resolution = str(row.get("resolution") or "").lower()
    technology = str(row.get("display_technology") or "").lower()

    if "8k" in resolution:
        return "8K"
    elif "4k" in resolution or "uhd" in resolution:
        return "4K"
    elif "oled" in technology:
        return "OLED"
    elif "qled" in technology:
        return "QLED"
    elif "full hd" in resolution or "fhd" in resolution:
        return "Full HD"
    return "HD"


# ---------------------------------------------------------------------------
# Tablet
# ---------------------------------------------------------------------------

def _classify_tablet(row: pd.Series) -> str:
    title = str(row.get("title", "")).lower()
    ram_gb = row.get("ram_gb") or 0
    price = float(row.get("discount_price") or 0)

    if "ipad" in title:
        return "iPad"
    elif ram_gb >= 6 and price >= 1500:
        return "Gamer"
    elif price <= 1500:
        return "Casual"
    return "Outros"


# ---------------------------------------------------------------------------
# Smartwatch
# ---------------------------------------------------------------------------

def _classify_smartwatch(row: pd.Series) -> str:
    title = str(row.get("title", "")).lower()
    model = str(row.get("model_name") or "").lower()
    combined = title + " " + model

    if "apple watch" in combined:
        return "Apple Watch"
    elif "galaxy watch" in combined:
        return "Galaxy Watch"
    elif "amazfit" in combined:
        return "Amazfit"
    elif "garmin" in combined:
        return "Garmin"
    elif "fitbit" in combined:
        return "Fitbit"
    return "Outros"
