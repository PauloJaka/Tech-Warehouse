"""Requests-based scraper implementation.

Uses a shared requests.Session with connection pooling and retry logic.
Significantly faster than Selenium for sites that serve static HTML.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from decimal import Decimal

from bs4 import BeautifulSoup

from src.scrapers.base import BaseScraper, RawProduct, ScraperConfig, parse_brl_price, resolve_brand
from src.scrapers.http_session import build_session

logger = logging.getLogger(__name__)


class RequestsScraper(BaseScraper):
    """Scraper that uses requests + BeautifulSoup (no browser required)."""

    def __init__(self, config: ScraperConfig) -> None:
        super().__init__(config)
        self._session = build_session()

    def _fetch_page(self, url: str) -> str:
        """Fetch *url* with the shared session and return response text."""
        resp = self._session.get(url, timeout=30)
        resp.raise_for_status()
        return resp.text

    def _parse_products(self, html: str, category: str) -> list[RawProduct]:
        """Parse HTML with BeautifulSoup using config selectors."""
        soup = BeautifulSoup(html, "html.parser")
        sel = self.config.selectors
        container_sel = sel.get("container", "")
        items = soup.select(container_sel) if container_sel else []

        products: list[RawProduct] = []
        now = datetime.now(tz=timezone.utc)

        for item in items:
            try:
                title_el = item.select_one(sel.get("title", ""))
                price_el = item.select_one(sel.get("discount_price", ""))
                if not title_el or not price_el:
                    continue

                title = title_el.get_text(strip=True)
                if not title:
                    continue

                discount_price = parse_brl_price(price_el.get_text(strip=True))

                orig_el = item.select_one(sel.get("original_price", "")) if sel.get("original_price") else None
                original_price = parse_brl_price(orig_el.get_text(strip=True)) if orig_el else None

                # Rating
                rating_sel = sel.get("rating") or self.config.rating_selector
                rating_el = item.select_one(rating_sel) if rating_sel else None
                raw_rating: Decimal | None = None
                has_rating = False
                if rating_el:
                    try:
                        txt = rating_el.get_text(strip=True).replace(",", ".")
                        parts = txt.split()
                        raw_rating = Decimal(parts[0]) if parts else None
                        has_rating = raw_rating is not None
                    except Exception:
                        pass

                # Free freight
                ff_sel = sel.get("free_freight") or self.config.free_freight_selector
                free_freight = False
                if ff_sel:
                    ff_el = item.select_one(ff_sel)
                    if ff_el:
                        free_freight = True
                    else:
                        # Fallback: text search
                        ff_text = sel.get("free_freight_text", "")
                        if ff_text and ff_text.lower() in item.get_text().lower():
                            free_freight = True

                # Link
                link_el = item.select_one(sel.get("link", "a")) if sel.get("link") else item.find("a")
                href = link_el.get("href") if link_el else None
                if href and self.config.link_prefix and not href.startswith("http"):
                    href = self.config.link_prefix + href

                products.append(RawProduct(
                    title=title,
                    discount_price=discount_price,
                    original_price=original_price,
                    brand=resolve_brand(title),
                    rating=raw_rating,
                    has_rating=has_rating,
                    link=href,
                    free_freight=free_freight,
                    category=category,
                    website=self.config.site_name,
                    scraped_at=now,
                ))
            except Exception as exc:
                logger.debug("Skipping item: %s", exc)
                continue

        return products
