"""Shared HTTP session factory for requests-based scrapers.

A single session is created per scraper task and reused for every page,
avoiding a new TCP handshake per request. The retry adapter handles transient
errors (429 rate limit, 5xx server errors) with exponential backoff.

Usage:
    session = build_session()
    response = session.get(url, timeout=30)
"""
from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def build_session(
    total_retries: int = 3,
    backoff_factor: float = 1.5,
) -> requests.Session:
    """Build a requests.Session with connection pooling and retry logic.

    Args:
        total_retries: Maximum number of retries on transient failures.
        backoff_factor: Multiplier for exponential backoff between retries.

    Returns:
        Configured requests.Session instance ready for use.
    """
    session = requests.Session()

    retry_strategy = Retry(
        total=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        max_retries=retry_strategy,
        pool_connections=3,
        pool_maxsize=5,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:120.0) "
            "Gecko/20100101 Firefox/120.0"
        ),
        "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8",
        "Accept-Encoding": "gzip, deflate, br",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    })

    return session
