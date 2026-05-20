"""Casas Bahia scraper configuration."""
from src.scrapers.base import ScraperConfig, SiteCategory

CASAS_BAHIA_CONFIG = ScraperConfig(
    site_name="CasasBahia",
    method="selenium",
    pagination_type="page_number",
    base_url="https://www.casasbahia.com.br",
    categories=[
        SiteCategory("Notebook",   "https://www.casasbahia.com.br/informatica/notebooks"),
        SiteCategory("Smartphone", "https://www.casasbahia.com.br/celulares/smartphones"),
        SiteCategory("TV",         "https://www.casasbahia.com.br/tv-e-video/smart-tv"),
        SiteCategory("Tablet",     "https://www.casasbahia.com.br/informatica/tablets"),
        SiteCategory("Smartwatch", "https://www.casasbahia.com.br/relogios/smartwatch"),
    ],
    selectors={
        "container":      ".dsvia-product-card",
        "title":          ".product-card__title",
        "discount_price": ".product-card__highlight-price",
        "original_price": ".product-card__previous-price[aria-hidden='true']",
        "link":           "a.product-card__link",
    },
    max_pages=10,
    page_delay_range=(3.0, 6.0),
    max_threads=1,
    # No rating_selector — Casas Bahia does not expose ratings on listing pages
    requires_js=True,
)
