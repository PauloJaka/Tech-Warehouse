"""Application settings loaded from environment / .env file."""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Database
    db_user: str
    db_password: str
    db_host: str
    db_port: int = 5432
    db_name: str

    # Selenium / Firefox
    gecko_driver_path: str = "/usr/local/bin/geckodriver"
    firefox_binary_path: str = "/opt/firefox/firefox"

    # Scraper resource limits (1 GB RAM host — DO NOT increase without testing)
    max_selenium_threads: int = 1   # one Firefox per scraper task
    max_requests_threads: int = 2   # safe for requests-based sites

    # Airflow schedule — 6, 12, 18 BRT = 9, 15, 21 UTC
    scrape_schedule: str = "0 9,15,21 * * *"

    # NER model registry path
    ner_models_base_path: str = "/opt/airflow/dags/utils/trained_models"

    log_level: str = "INFO"

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )
