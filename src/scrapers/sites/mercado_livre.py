"""Mercado Livre Brasil scraper configuration."""
from src.scrapers.base import ScraperConfig, SiteCategory

MERCADO_LIVRE_CONFIG = ScraperConfig(
    site_name="MercadoLivre",
    method="requests",
    pagination_type="offset",
    base_url="https://lista.mercadolivre.com.br",
    categories=[
        SiteCategory("Notebook",   "https://lista.mercadolivre.com.br/notebook"),
        SiteCategory("Smartphone", "https://lista.mercadolivre.com.br/celulares-smartphones/smartphone"),
        SiteCategory("TV",         "https://lista.mercadolivre.com.br/smart-tv"),
        SiteCategory("Tablet",     "https://lista.mercadolivre.com.br/tablets"),
        SiteCategory("Smartwatch", "https://lista.mercadolivre.com.br/smartwatch"),
    ],
    selectors={
        "container":         ".ui-search-result__wrapper",
        "title":             ".ui-search-item__title",
        "discount_price":    ".andes-money-amount__fraction",
        "original_price":    ".ui-search-price__original-value .andes-money-amount__fraction",
        "rating":            ".ui-search-reviews__rating-number",
        "link":              ".ui-search-link",
        "free_freight_text": "Frete grátis",
    },
    max_pages=8,
    offset_step=50,
    page_delay_range=(0.5, 1.5),
    max_threads=2,
    requires_js=False,
)
