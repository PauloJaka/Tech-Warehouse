"""Unit tests for src/scrapers/factory.py."""
from __future__ import annotations

import pytest

from src.config.scraper_registry import SITE_NAMES


class TestScraperFactory:
    """Tests for ScraperFactory.build()."""

    def test_all_registered_sites_have_configs(self):
        """Every site in SITE_NAMES has a config in the registry."""
        from src.config.scraper_registry import get_config
        for site in SITE_NAMES:
            config = get_config(site)
            assert config is not None, f"No config for site: {site}"
            assert config.site_name, f"site_name empty for: {site}"

    def test_unknown_site_raises(self):
        """Requesting an unknown site raises ValueError."""
        from src.config.scraper_registry import get_config
        with pytest.raises(ValueError, match="Unknown site"):
            get_config("nonexistent_site")

    def test_all_configs_have_categories(self):
        """Every config has at least one SiteCategory."""
        from src.config.scraper_registry import get_config
        for site in SITE_NAMES:
            config = get_config(site)
            assert len(config.categories) > 0, f"No categories for: {site}"

    def test_selenium_sites_have_max_threads_one(self):
        """Selenium sites must have max_threads=1 (1 GB RAM constraint)."""
        from src.config.scraper_registry import get_config
        for site in SITE_NAMES:
            config = get_config(site)
            if config.method == "selenium":
                assert config.max_threads == 1, (
                    f"{site} is Selenium but max_threads={config.max_threads}. "
                    "Must be 1 on 1 GB RAM host."
                )

    def test_all_selectors_have_title_and_price(self):
        """Every site config defines title and discount_price selectors."""
        from src.config.scraper_registry import get_config
        for site in SITE_NAMES:
            config = get_config(site)
            assert "title" in config.selectors, f"Missing 'title' selector for {site}"
            assert "discount_price" in config.selectors, f"Missing 'discount_price' selector for {site}"
