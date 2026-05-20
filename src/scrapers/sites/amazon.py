"""Amazon Brasil scraper configuration."""
from src.scrapers.base import ScraperConfig, SiteCategory

AMAZON_CONFIG = ScraperConfig(
    site_name="Amazon",
    method="selenium",
    pagination_type="page_number",
    base_url="https://www.amazon.com.br/s",
    categories=[
        SiteCategory("Notebook",   "https://www.amazon.com.br/s?k=Notebook"),
        SiteCategory("Smartphone", "https://www.amazon.com.br/s?k=Smartphone"),
        SiteCategory("TV",         "https://www.amazon.com.br/s?k=Smart+TV"),
        SiteCategory("Tablet",     "https://www.amazon.com.br/s?k=Tablet"),
        SiteCategory("Smartwatch", "https://www.amazon.com.br/s?k=Smartwatch"),
    ],
    selectors={
        "container":      ".s-main-slot .s-result-item[data-component-type='s-search-result']",
        "title":          "h2 a span",
        "discount_price": ".a-price-whole",
        "original_price": ".a-price.a-text-price .a-offscreen",
        "rating":         ".a-icon-alt",
        "link":           "a.a-link-normal.s-underline-text",
        "free_freight":   "span[aria-label='Opção de frete GRÁTIS disponível']",
    },
    max_pages=5,
    page_delay_range=(1.5, 3.0),
    max_threads=1,
    requires_js=True,
)
