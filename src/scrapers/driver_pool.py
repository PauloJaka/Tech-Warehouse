"""Thread-local Selenium Firefox driver pool.

One Firefox instance is created per OS thread and reused for all pages scraped
within that thread. This avoids spawning a new browser per category/page,
which is the primary cause of memory exhaustion on the 1 GB RAM host.

Image loading is disabled to cut page-load time by 60-80% — product titles
and prices are in HTML, images are never needed.

Usage:
    driver = SeleniumDriverPool.get_driver(config)
    try:
        driver.get(url)
        html = driver.page_source
    finally:
        SeleniumDriverPool.release_driver()   # call at end of scraper task
"""
from __future__ import annotations

import logging
import threading

from selenium import webdriver
from selenium.webdriver.firefox.options import Options
from selenium.webdriver.firefox.service import Service

logger = logging.getLogger(__name__)

_thread_local = threading.local()


class SeleniumDriverPool:
    """Thread-local Firefox driver pool."""

    @classmethod
    def get_driver(cls, gecko_path: str, firefox_binary: str | None = None) -> webdriver.Firefox:
        """Return the thread-local Firefox driver, creating it if needed."""
        if not hasattr(_thread_local, "driver") or _thread_local.driver is None:
            _thread_local.driver = cls._create_driver(gecko_path, firefox_binary)
            logger.debug("Created new Firefox driver in thread %s", threading.current_thread().name)
        return _thread_local.driver

    @classmethod
    def release_driver(cls) -> None:
        """Quit the thread-local driver and clear the reference."""
        driver = getattr(_thread_local, "driver", None)
        if driver is not None:
            try:
                driver.quit()
                logger.debug("Firefox driver quit in thread %s", threading.current_thread().name)
            except Exception as exc:
                logger.warning("Error quitting Firefox driver: %s", exc)
            finally:
                _thread_local.driver = None

    @staticmethod
    def _create_driver(gecko_path: str, firefox_binary: str | None) -> webdriver.Firefox:
        """Instantiate a headless Firefox with memory-optimised preferences."""
        options = Options()
        options.add_argument("--headless")

        if firefox_binary:
            options.binary_location = firefox_binary

        # Disable images — 60-80% faster page loads, no data needed for scraping
        options.set_preference("permissions.default.image", 2)
        # Disable disk cache — unnecessary in a container
        options.set_preference("browser.cache.disk.enable", False)
        options.set_preference("browser.cache.memory.enable", False)
        # Reduce memory footprint
        options.set_preference("javascript.options.mem.max", 256)
        options.set_preference("browser.sessionhistory.max_total_viewers", 0)
        options.set_preference("network.http.connection-timeout", 30)

        service = Service(executable_path=gecko_path)
        driver = webdriver.Firefox(service=service, options=options)
        driver.set_page_load_timeout(45)
        return driver
