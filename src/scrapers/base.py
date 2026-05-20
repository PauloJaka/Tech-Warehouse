"""Base scraper abstractions.

All site-specific behaviour is declared as data (ScraperConfig) not code.
SeleniumScraper and RequestsScraper provide the two concrete implementations.
Every site config file in src/scrapers/sites/ returns a ScraperConfig instance —
zero scraping logic lives in the site files.
"""
from __future__ import annotations

import logging
import random
import re
import time
import unicodedata
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Literal

import pandas as pd

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class SiteCategory:
    """One product category for one site."""
    label: str   # canonical: "Notebook", "Smartphone", "TV", "Tablet", "Smartwatch"
    url: str     # full search URL for this category on this site


@dataclass
class ScraperConfig:
    """All site-specific scraping parameters as pure data.

    Adding a new site = adding a new ScraperConfig in src/scrapers/sites/.
    Zero new scraping code required.
    """
    site_name: str
    method: Literal["selenium", "requests"]
    pagination_type: Literal["page_number", "offset", "infinite_scroll"]
    base_url: str
    categories: list[SiteCategory]
    selectors: dict[str, str]            # {"container": "css", "title": "css", ...}
    max_pages: int = 5
    page_delay_range: tuple[float, float] = (1.0, 3.0)
    max_threads: int = 1                 # 1 GB RAM: always 1 for Selenium sites
    offset_step: int = 50                # Mercado Livre offset pagination
    scroll_iterations: int = 30          # FastShop reduced from 100; 5s pause each
    scroll_pause_s: float = 3.0
    requires_js: bool = True
    free_freight_selector: str | None = None
    rating_selector: str | None = None
    link_prefix: str = ""                # prepended to relative hrefs
    page_size: int | None = None         # KaBum: page_size=100 in URL
    page_param: str = "page"             # URL query param for page number
    price_strip_chars: str = "R$\xa0 "  # chars stripped before price parsing


@dataclass
class RawProduct:
    """One scraped product listing.

    rating is None for sites that do not expose ratings (Casas Bahia, Americanas,
    FastShop). has_rating is the explicit boolean flag — never use random floats.
    """
    title: str
    discount_price: Decimal | None
    original_price: Decimal | None
    brand: str                    # "Unknown" when not matched
    rating: Decimal | None        # None = site does not expose rating
    has_rating: bool              # explicit flag (Q10)
    link: str | None
    free_freight: bool
    category: str
    website: str
    scraped_at: datetime          # UTC timezone-aware


# ---------------------------------------------------------------------------
# Price parser
# ---------------------------------------------------------------------------

_PRICE_RE = re.compile(r"[\d.,]+")


def parse_brl_price(text: str | None) -> Decimal | None:
    """Convert a BRL price string to Decimal.

    Handles formats: "1.299,90", "1299,90", "1299.90", "R$ 1.299,90".
    Returns None for empty / unparseable input.
    """
    if not text:
        return None
    text = str(text).strip().strip("R$\xa0 \t\n")
    match = _PRICE_RE.search(text.replace(" ", ""))
    if not match:
        return None
    raw = match.group()
    # BRL format: thousands sep = ".", decimal sep = ","
    if "," in raw and "." in raw:
        raw = raw.replace(".", "").replace(",", ".")
    elif "," in raw:
        raw = raw.replace(",", ".")
    try:
        value = Decimal(raw)
        if value >= Decimal("100000"):   # reject implausible prices
            return None
        return value
    except InvalidOperation:
        return None


# ---------------------------------------------------------------------------
# Brand resolver (inline — avoids circular import with src.utils)
# ---------------------------------------------------------------------------

_KNOWN_BRANDS = [
    "ACER", "ASUS", "Samsung", "Dell", "Apple", "HP", "Lenovo", "Sony",
    "Motorola", "Xiaomi", "HUAWEI", "LG", "Panasonic", "Philips", "TCL",
    "Hisense", "Multilaser", "Positivo", "Intelbras", "Semp", "AOC",
    "Corsair", "Razer", "MSI", "Gigabyte", "Kingston", "SanDisk",
    "Western Digital", "Seagate", "Intel", "AMD", "NVIDIA", "Realme",
    "OnePlus", "Oppo", "Vivo", "ZTE", "Nokia", "Alcatel", "Garmin",
    "Fitbit", "Amazfit", "Fossil", "Casio", "Tag Heuer", "Michael Kors",
    "Samsung", "Xiaomi", "Huawei", "Honor", "Nothing", "Itel",
]


def resolve_brand(title: str) -> str:
    """Return the first known brand found in title (case-insensitive) or 'Unknown'."""
    title_lower = title.lower()
    for brand in _KNOWN_BRANDS:
        if brand.lower() in title_lower:
            return brand
    return "Unknown"


# ---------------------------------------------------------------------------
# Abstract base
# ---------------------------------------------------------------------------

class BaseScraper(ABC):
    """Abstract base scraper.

    Subclasses implement _fetch_page and _parse_products.
    All other behaviour (URL building, price parsing, brand resolution,
    DataFrame construction, retry delays) is provided here and shared.
    """

    def __init__(self, config: ScraperConfig) -> None:
        self.config = config
        self._log = logging.getLogger(f"{__name__}.{config.site_name}")

    # -- Abstract interface --------------------------------------------------

    @abstractmethod
    def _fetch_page(self, url: str) -> str:
        """Fetch *url* and return raw HTML string."""

    @abstractmethod
    def _parse_products(self, html: str, category: str) -> list[RawProduct]:
        """Parse *html* and return a list of RawProduct for *category*."""

    # -- URL building --------------------------------------------------------

    def _page_url(self, category_url: str, page: int) -> str:
        """Build paginated URL from category URL and page number."""
        cfg = self.config
        if cfg.pagination_type == "page_number":
            sep = "&" if "?" in category_url else "?"
            url = f"{category_url}{sep}{cfg.page_param}={page}"
            if cfg.page_size is not None:
                url += f"&page_size={cfg.page_size}"
            return url
        elif cfg.pagination_type == "offset":
            offset = (page - 1) * cfg.offset_step
            sep = "&" if "?" in category_url else "?"
            return f"{category_url}{sep}_Desde_{offset + 1}"
        return category_url   # infinite_scroll: URL unchanged, JS handles it

    # -- Shared helpers ------------------------------------------------------

    @staticmethod
    def _now_utc() -> datetime:
        return datetime.now(tz=timezone.utc)

    def _sleep(self) -> None:
        lo, hi = self.config.page_delay_range
        time.sleep(random.uniform(lo, hi))

    # -- Per-category scraping -----------------------------------------------

    def _scrape_category(self, cat: SiteCategory) -> list[RawProduct]:
        """Scrape all pages for one category. Sequential — no threads inside."""
        products: list[RawProduct] = []
        self._log.info("Scraping %s / %s", self.config.site_name, cat.label)

        if self.config.pagination_type == "infinite_scroll":
            try:
                html = self._fetch_page(cat.url)
                products.extend(self._parse_products(html, cat.label))
            except Exception as exc:
                self._log.error("Error scraping %s %s: %s", self.config.site_name, cat.label, exc)
        else:
            for page in range(1, self.config.max_pages + 1):
                url = self._page_url(cat.url, page)
                try:
                    html = self._fetch_page(url)
                    page_products = self._parse_products(html, cat.label)
                    products.extend(page_products)
                    self._log.debug("  Page %d → %d products", page, len(page_products))
                    if page < self.config.max_pages:
                        self._sleep()
                except Exception as exc:
                    self._log.warning("  Page %d error: %s — skipping", page, exc)
                    break

        return products

    # -- Main entry point ----------------------------------------------------

    def scrape(self) -> pd.DataFrame:
        """Scrape all categories sequentially and return a DataFrame.

        Called by Airflow tasks. Sequential loop respects the 1 GB RAM
        constraint — no concurrent Firefox/requests workers.
        """
        all_products: list[RawProduct] = []
        for cat in self.config.categories:
            products = self._scrape_category(cat)
            all_products.extend(products)
            self._log.info("  %s: %d products total so far", cat.label, len(all_products))

        if not all_products:
            self._log.warning("No products scraped for %s", self.config.site_name)
            return pd.DataFrame()

        rows = []
        for p in all_products:
            rows.append({
                "title": p.title,
                "discount_price": float(p.discount_price) if p.discount_price else None,
                "original_price": float(p.original_price) if p.original_price else None,
                "brand": p.brand,
                "rating": float(p.rating) if p.rating else None,
                "has_rating": p.has_rating,
                "link": p.link,
                "free_freight": p.free_freight,
                "category": p.category,
                "website": p.website,
                "scraped_at": p.scraped_at.isoformat(),
            })
        df = pd.DataFrame(rows)
        self._log.info("Scraped %d products from %s", len(df), self.config.site_name)
        return df
