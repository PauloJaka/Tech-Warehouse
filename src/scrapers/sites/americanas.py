"""Americanas scraper configuration."""
from src.scrapers.base import ScraperConfig, SiteCategory

AMERICANAS_CONFIG = ScraperConfig(
    site_name="Americanas",
    method="selenium",
    pagination_type="page_number",
    base_url="https://www.americanas.com.br",
    categories=[
        SiteCategory("Notebook",   "https://www.americanas.com.br/busca/notebook"),
        SiteCategory("Smartphone", "https://www.americanas.com.br/busca/smartphone"),
        SiteCategory("TV",         "https://www.americanas.com.br/busca/smart-tv"),
        SiteCategory("Tablet",     "https://www.americanas.com.br/busca/tablet"),
        SiteCategory("Smartwatch", "https://www.americanas.com.br/busca/smartwatch"),
    ],
    selectors={
        "container":      ".inStockCard__Wrapper-sc-1ngt5zo-0",
        "title":          ".product-name__Name-sc-1lzft7f-0, h3[class*='Name']",
        "discount_price": "[class*='Price'] [class*='value'], [class*='price-value']",
        "original_price": "[class*='oldPrice'], [class*='old-price']",
        "link":           "a[href*='/produto/']",
    },
    max_pages=8,
    page_delay_range=(2.0, 5.0),
    max_threads=1,
    # No rating_selector — Americanas does not expose ratings on listing pages
    # has_rating will be False for all Americanas products
    requires_js=True,
)
