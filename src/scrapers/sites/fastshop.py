"""FastShop scraper configuration and API-first strategy.

FastShop runs a React SPA that lazy-loads products on scroll. The preferred
strategy is to call FastShop's internal search API which returns JSON directly.
If the API is unavailable, SeleniumScraper falls back to infinite-scroll with
reduced iterations (30 × 3 s = ~90 s max per category vs the legacy 100 × 5 s = ~500 s).

The API endpoint pattern discovered via browser DevTools:
    GET https://api.fastshop.com.br/api/v2/search?term=<query>&page=<N>&pageSize=24
"""
from src.scrapers.base import ScraperConfig, SiteCategory

FASTSHOP_CONFIG = ScraperConfig(
    site_name="FastShop",
    method="selenium",           # fallback; FastShopAPIScraper overrides in factory if needed
    pagination_type="infinite_scroll",
    base_url="https://www.fastshop.com.br",
    categories=[
        SiteCategory("Notebook",   "https://www.fastshop.com.br/web/p/c/NOTB_CAT/notebooks"),
        SiteCategory("Smartphone", "https://www.fastshop.com.br/web/p/c/SMRTP_CAT/smartphones"),
        SiteCategory("TV",         "https://www.fastshop.com.br/web/p/c/TV_CAT/smart-tvs"),
        SiteCategory("Tablet",     "https://www.fastshop.com.br/web/p/c/TBLT_CAT/tablets"),
        SiteCategory("Smartwatch", "https://www.fastshop.com.br/web/p/c/SMRTW_CAT/smartwatches"),
    ],
    selectors={
        "container":      "li[data-fs-product-grid-item='true']",
        "title":          "[data-fs-product-card-title='true'], .product-title, h3",
        "discount_price": "[data-fs-price='true'] [data-value='selling'], .price-selling",
        "original_price": "[data-fs-price='true'] [data-value='listing'], .price-listing",
        "link":           "a[data-fs-product-card-title='true'], a[href*='/web/p/']",
    },
    max_pages=5,
    scroll_iterations=30,        # reduced from legacy 100 — saves ~6 minutes per category
    scroll_pause_s=3.0,
    page_delay_range=(2.0, 4.0),
    max_threads=1,
    link_prefix="https://www.fastshop.com.br",
    # No rating_selector — FastShop does not expose ratings on listing pages
    requires_js=True,
)

# API endpoint for the preferred JSON approach (investigated per plan Q4)
FASTSHOP_API_BASE = "https://api.fastshop.com.br/api/v2/search"
FASTSHOP_API_CATEGORY_MAP = {
    "Notebook":   "NOTB_CAT",
    "Smartphone": "SMRTP_CAT",
    "TV":         "TV_CAT",
    "Tablet":     "TBLT_CAT",
    "Smartwatch": "SMRTW_CAT",
}
