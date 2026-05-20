"""Tech Warehouse price scraping DAG.

Runs 3 times daily at 6, 12, and 18 BRT (9, 15, 21 UTC).
Scrapers run sequentially due to 1 GB RAM host constraint.
Silver and Gold transformation tasks run in parallel by category.

Task flow:
  start_run
    → scrape_amazon → scrape_mercado_livre → ... → scrape_kabum (sequential)
    → validate_all_sites
    → process_bronze
    → [silver_notebook, silver_smartphone, silver_tv, silver_tablet, silver_smartwatch] (parallel)
    → [gold_notebook, gold_smartphone, gold_tv, gold_tablet, gold_smartwatch] (parallel)
    → write_price_history
    → resolve_dim_product
    → finalize_run
"""
from __future__ import annotations

import logging
from datetime import timedelta

from airflow.decorators import dag, task
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

SITES = [
    "amazon",
    "mercado_livre",
    "magalu",
    "americanas",
    "casas_bahia",
    "kalunga",
    "fastshop",
    "kabum",
]

CATEGORIES = ["notebook", "smartphone", "tv", "tablet", "smartwatch"]

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": False,
    "email_on_retry": False,
}


@dag(
    dag_id="scrape_price_data",
    schedule="0 9,15,21 * * *",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["scraping", "etl", "price-data"],
    doc_md=__doc__,
)
def scrape_price_data():
    """Tech Warehouse price data pipeline — 3× daily."""

    @task
    def start_run(**context) -> str:
        """Create scrape_run row and return run_id UUID string."""
        from src.ingestion.raw_loader import create_scrape_run
        dag_run_id = context["dag_run"].run_id
        run_id = create_scrape_run(dag_run_id)
        logger.info("Pipeline started: run_id=%s", run_id)
        return run_id

    @task(
        execution_timeout=timedelta(hours=2),
        retries=2,
        retry_delay=timedelta(minutes=10),
    )
    def scrape_site(site_name: str, scrape_run_id: str) -> dict:
        """Scrape one site and load results into lakehouse.raw."""
        from src.scrapers.factory import ScraperFactory
        from src.ingestion.raw_loader import load_scrape_batch

        scraper = ScraperFactory.build(site_name)
        df = scraper.scrape()
        rows = load_scrape_batch(df, scrape_run_id, site_name)
        return {"site": site_name, "rows": rows}

    @task
    def validate_all_sites(scrape_results: list[dict]) -> str:
        """Validate that every site produced at least one row."""
        from src.ingestion.raw_loader import validate_batch_result
        failed = []
        for result in scrape_results:
            try:
                validate_batch_result(result)
            except ValueError as e:
                logger.error("Validation failed: %s", e)
                failed.append(result.get("site", "unknown"))
        if failed:
            raise ValueError(f"Sites returned 0 rows: {failed}")
        logger.info("All %d sites validated successfully", len(scrape_results))
        return "ok"

    @task
    def process_bronze(scrape_run_id: str, _validation_done: str) -> str:
        """Deduplicate raw and write to bronze_product."""
        from src.ingestion.bronze_loader import process_bronze as _process_bronze
        rows = _process_bronze(scrape_run_id)
        logger.info("Bronze: %d rows", rows)
        return scrape_run_id

    @task(execution_timeout=timedelta(minutes=30))
    def silver_category(category: str, scrape_run_id: str) -> dict:
        """Apply NER transformation for one category and write to silver_product."""
        from src.ingestion.silver_loader import load_silver
        rows = load_silver(category, scrape_run_id)
        logger.info("Silver %s: %d rows", category, rows)
        return {"category": category, "rows": rows, "scrape_run_id": scrape_run_id}

    @task(execution_timeout=timedelta(minutes=15))
    def gold_category(category: str, scrape_run_id: str, _silver_done: list) -> dict:
        """Apply Gold classification for one category and write to gold_product."""
        from src.ingestion.gold_loader import load_gold
        rows = load_gold(category, scrape_run_id)
        logger.info("Gold %s: %d rows", category, rows)
        return {"category": category, "rows": rows, "scrape_run_id": scrape_run_id}

    @task
    def write_price_history(scrape_run_id: str, _gold_done: list) -> str:
        """Write fact_price_history with derived time-series features."""
        from src.ingestion.gold_loader import write_price_history as _write_ph
        rows = _write_ph(scrape_run_id)
        logger.info("Price history: %d rows", rows)
        return scrape_run_id

    @task
    def resolve_dim_products(scrape_run_id: str, _ph_done: str) -> str:
        """Upsert dim_product from gold records for this run."""
        from src.ingestion.gold_loader import resolve_dim_product
        rows = resolve_dim_product(scrape_run_id)
        logger.info("Dim product: %d upserted", rows)
        return scrape_run_id

    @task(trigger_rule="all_done")
    def finalize_run(scrape_run_id: str, _dim_done: str) -> None:
        """Mark scrape_run as completed (or failed if upstream failed)."""
        from src.ingestion.raw_loader import finalize_scrape_run
        finalize_scrape_run(scrape_run_id, "completed", total_rows=0)
        logger.info("Run finalised: scrape_run_id=%s", scrape_run_id)

    # ------------------------------------------------------------------
    # Wire the task graph
    # ------------------------------------------------------------------

    scrape_run_id = start_run()

    # Sequential scraper chain — one site at a time (1 GB RAM constraint)
    scrape_results = []
    prev_task = scrape_run_id

    for site in SITES:
        t = scrape_site.override(task_id=f"scrape_{site}")(
            site_name=site,
            scrape_run_id=scrape_run_id,
        )
        if scrape_results:
            scrape_results[-1] >> t
        else:
            prev_task >> t
        scrape_results.append(t)

    validation = validate_all_sites(scrape_results)
    bronze = process_bronze(scrape_run_id=scrape_run_id, _validation_done=validation)

    # Parallel Silver by category
    silver_tasks = [
        silver_category.override(task_id=f"silver_{cat}")(
            category=cat,
            scrape_run_id=scrape_run_id,
        )
        for cat in CATEGORIES
    ]
    for st in silver_tasks:
        bronze >> st

    # Parallel Gold by category (waits for ALL silver)
    gold_tasks = [
        gold_category.override(task_id=f"gold_{cat}")(
            category=cat,
            scrape_run_id=scrape_run_id,
            _silver_done=silver_tasks,
        )
        for cat in CATEGORIES
    ]

    price_history = write_price_history(scrape_run_id=scrape_run_id, _gold_done=gold_tasks)
    dim = resolve_dim_products(scrape_run_id=scrape_run_id, _ph_done=price_history)
    finalize_run(scrape_run_id=scrape_run_id, _dim_done=dim)


# Instantiate the DAG
scrape_price_data_dag = scrape_price_data()
