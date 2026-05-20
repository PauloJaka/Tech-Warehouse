"""Magazine Luiza scraper configuration."""
from src.scrapers.base import ScraperConfig, SiteCategory

MAGALU_CONFIG = ScraperConfig(
    site_name="Magalu",
    method="selenium",
    pagination_type="page_number",
    base_url="https://www.magazineluiza.com.br",
    categories=[
        SiteCategory("Notebook",   "https://www.magazineluiza.com.br/busca/Notebook/"),
        SiteCategory("Smartphone", "https://www.magazineluiza.com.br/busca/Smartphone/"),
        SiteCategory("TV",         "https://www.magazineluiza.com.br/busca/Smart+TV/"),
        SiteCategory("Tablet",     "https://www.magazineluiza.com.br/busca/Tablet/"),
        SiteCategory("Smartwatch", "https://www.magazineluiza.com.br/busca/Smartwatch/"),
    ],
    selectors={
        "container":      "li[data-testid='product-card-container']",
        "title":          "h2[data-testid='product-title']",
        "discount_price": "p[data-testid='price-value']",
        "original_price": "p[data-testid='price-original']",
        "rating":         "span[format='score-count']",
        "link":           "a[data-testid='product-card-container']",
    },
    max_pages=9,
    page_delay_range=(4.0, 6.0),
    max_threads=1,
    link_prefix="https://www.magazineluiza.com.br",
    requires_js=True,
)
