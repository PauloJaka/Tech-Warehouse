"""Registry mapping site names to their ScraperConfig instances."""
from __future__ import annotations

SITE_NAMES: list[str] = [
    "amazon",
    "mercado_livre",
    "magalu",
    "americanas",
    "casas_bahia",
    "kalunga",
    "fastshop",
    "kabum",
]


def get_config(site_name: str):
    """Return the ScraperConfig for *site_name*.

    Import is deferred so the registry itself never imports Selenium/requests
    at module load time, keeping the Airflow scheduler fast.
    """
    if site_name == "amazon":
        from src.scrapers.sites.amazon import AMAZON_CONFIG
        return AMAZON_CONFIG
    elif site_name == "mercado_livre":
        from src.scrapers.sites.mercado_livre import MERCADO_LIVRE_CONFIG
        return MERCADO_LIVRE_CONFIG
    elif site_name == "magalu":
        from src.scrapers.sites.magalu import MAGALU_CONFIG
        return MAGALU_CONFIG
    elif site_name == "americanas":
        from src.scrapers.sites.americanas import AMERICANAS_CONFIG
        return AMERICANAS_CONFIG
    elif site_name == "casas_bahia":
        from src.scrapers.sites.casas_bahia import CASAS_BAHIA_CONFIG
        return CASAS_BAHIA_CONFIG
    elif site_name == "kalunga":
        from src.scrapers.sites.kalunga import KALUNGA_CONFIG
        return KALUNGA_CONFIG
    elif site_name == "fastshop":
        from src.scrapers.sites.fastshop import FASTSHOP_CONFIG
        return FASTSHOP_CONFIG
    elif site_name == "kabum":
        from src.scrapers.sites.kabum import KABUM_CONFIG
        return KABUM_CONFIG
    else:
        raise ValueError(f"Unknown site: {site_name!r}. Valid sites: {SITE_NAMES}")
