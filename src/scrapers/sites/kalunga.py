"""Kalunga scraper configuration."""
from src.scrapers.base import ScraperConfig, SiteCategory

KALUNGA_CONFIG = ScraperConfig(
    site_name="Kalunga",
    method="requests",
    pagination_type="page_number",
    base_url="https://www.kalunga.com.br",
    categories=[
        SiteCategory("Notebook",   "https://www.kalunga.com.br/lista/produto/notebook"),
        SiteCategory("Smartphone", "https://www.kalunga.com.br/lista/produto/smartphones"),
        SiteCategory("TV",         "https://www.kalunga.com.br/lista/produto/smart-tv"),
        SiteCategory("Tablet",     "https://www.kalunga.com.br/lista/produto/tablet"),
        SiteCategory("Smartwatch", "https://www.kalunga.com.br/lista/produto/smartwatch"),
    ],
    selectors={
        "container":      ".blocoproduto__row > div",
        "title":          ".blocoproduto__title",
        "discount_price": ".blocoproduto__price--promotional, .blocoproduto__price",
        "original_price": ".blocoproduto__price--de",
        "rating":         ".blocoproduto__rating",
        "link":           "a.blocoproduto__image-link, a.blocoproduto__title-link",
        "free_freight":   ".seloslot__list--fretegratismunicipios",
    },
    max_pages=10,
    page_delay_range=(0.5, 1.5),
    max_threads=2,
    link_prefix="https://www.kalunga.com.br",
    requires_js=False,
)
