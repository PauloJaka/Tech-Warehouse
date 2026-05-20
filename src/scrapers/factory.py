"""ScraperFactory — builds the correct BaseScraper subclass for a site.

The factory is the single place that decides whether a site uses Selenium or
requests. Callers only ever deal with the BaseScraper interface.

Usage:
    scraper = ScraperFactory.build("amazon")
    df = scraper.scrape()
"""
from __future__ import annotations

import logging

from src.config.scraper_registry import get_config
from src.config.settings import Settings
from src.scrapers.selenium_scraper import SeleniumScraper
from src.scrapers.requests_scraper import RequestsScraper
from src.scrapers.base import BaseScraper, ScraperConfig

logger = logging.getLogger(__name__)


class ScraperFactory:
    """Static factory — returns the right BaseScraper subclass for a site name."""

    @staticmethod
    def build(site_name: str) -> BaseScraper:
        """Build and return a scraper for *site_name*.

        Args:
            site_name: One of the keys in SITE_NAMES from scraper_registry.

        Returns:
            Configured BaseScraper instance ready to call .scrape() on.

        Raises:
            ValueError: If site_name is not registered.
        """
        config: ScraperConfig = get_config(site_name)
        settings = Settings()

        if config.method == "selenium":
            logger.info("Building SeleniumScraper for %s", site_name)
            return SeleniumScraper(
                config=config,
                gecko_path=settings.gecko_driver_path,
                firefox_binary=settings.firefox_binary_path,
            )
        elif config.method == "requests":
            logger.info("Building RequestsScraper for %s", site_name)
            return RequestsScraper(config=config)
        else:
            raise ValueError(f"Unknown scraper method {config.method!r} for site {site_name!r}")
