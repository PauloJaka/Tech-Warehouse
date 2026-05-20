"""Selenium-based scraper implementation.

Uses SeleniumDriverPool for thread-local Firefox reuse.
BeautifulSoup parses the page_source so XPath/CSS selectors stay in ScraperConfig.
"""
from __future__ import annotations

import logging
import time
from decimal import Decimal
from datetime import datetime, timezone

from bs4 import BeautifulSoup
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

from src.scrapers.base import BaseScraper, RawProduct, ScraperConfig, parse_brl_price, resolve_brand
from src.scrapers.driver_pool import SeleniumDriverPool

logger = logging.getLogger(__name__)


class SeleniumScraper(BaseScraper):
    """Scraper that uses a headless Firefox browser via Selenium."""

    def __init__(self, config: ScraperConfig, gecko_path: str, firefox_binary: str | None = None) -> None:
        super().__init__(config)
        self._gecko_path = gecko_path
        self._firefox_binary = firefox_binary

    def _fetch_page(self, url: str) -> str:
        """Load *url* in the thread-local Firefox driver and return page_source."""
        driver = SeleniumDriverPool.get_driver(self._gecko_path, self._firefox_binary)
        driver.get(url)

        # Wait for the product container selector if defined
        container_sel = self.config.selectors.get("container")
        if container_sel:
            try:
                WebDriverWait(driver, 15).until(
                    EC.presence_of_element_located((By.CSS_SELECTOR, container_sel))
                )
            except Exception:
                logger.warning("Timeout waiting for container on %s", url)

        # Infinite scroll: perform multiple scroll iterations
        if self.config.pagination_type == "infinite_scroll":
            self._scroll_page(driver)

        return driver.page_source

    def _scroll_page(self, driver) -> None:
        """Scroll down repeatedly to trigger lazy loading (FastShop pattern)."""
        last_height = driver.execute_script("return document.body.scrollHeight")
        for i in range(self.config.scroll_iterations):
            driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
            time.sleep(self.config.scroll_pause_s)
            new_height = driver.execute_script("return document.body.scrollHeight")
            if new_height == last_height:
                logger.debug("Scroll finished after %d iterations (height stable)", i + 1)
                break
            last_height = new_height

    def _parse_products(self, html: str, category: str) -> list[RawProduct]:
        """Parse page HTML with BeautifulSoup using selectors from config."""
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
                        txt = rating_el.get("aria-label") or rating_el.get_text(strip=True)
                        parts = txt.replace(",", ".").split()
                        raw_rating = Decimal(parts[0]) if parts else None
                        has_rating = raw_rating is not None
                    except Exception:
                        pass

                # Free freight
                ff_sel = sel.get("free_freight") or self.config.free_freight_selector
                free_freight = bool(item.select_one(ff_sel)) if ff_sel else False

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

    def scrape(self) -> "pd.DataFrame":
        """Scrape all categories, quit the Firefox driver, return DataFrame."""
        import pandas as pd
        try:
            return super().scrape()
        finally:
            SeleniumDriverPool.release_driver()
