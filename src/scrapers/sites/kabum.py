"""KaBum scraper configuration."""
from src.scrapers.base import ScraperConfig, SiteCategory

KABUM_CONFIG = ScraperConfig(
    site_name="KaBum",
    method="selenium",
    pagination_type="page_number",
    base_url="https://www.kabum.com.br",
    categories=[
        SiteCategory("Notebook",   "https://www.kabum.com.br/computadores/notebooks"),
        SiteCategory("Smartphone", "https://www.kabum.com.br/celular-e-smartphone"),
        SiteCategory("TV",         "https://www.kabum.com.br/tv-e-video/tvs"),
        SiteCategory("Tablet",     "https://www.kabum.com.br/tablets"),
        SiteCategory("Smartwatch", "https://www.kabum.com.br/relogios-e-smartwatch/smartwatch"),
    ],
    selectors={
        "container":      "article.productCard",
        "title":          "span.nameCard",
        "discount_price": "span.priceCard",
        "original_price": "span.oldPriceCard",
        "rating":         "div.sc-e32b6973-3 span",
        "link":           "a[href*='/produto/']",
    },
    max_pages=3,
    page_param="page_number",
    page_size=100,
    page_delay_range=(8.0, 12.0),    # KaBum is slow; 10s average between pages
    max_threads=1,
    requires_js=True,
)
