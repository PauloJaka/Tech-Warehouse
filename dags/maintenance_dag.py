"""Maintenance DAG — raw table partition cleanup and VACUUM.

Runs weekly on Sunday at 2 AM UTC. Drops raw table partitions older than
90 days to manage storage on the 1 GB RAM host. Also runs VACUUM ANALYZE
on all lakehouse tables to keep query performance optimal.

This DAG is safe to skip — it performs no data transformation, only cleanup.
"""
from __future__ import annotations

import logging
from datetime import timedelta

from airflow.decorators import dag, task
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)


@dag(
    dag_id="maintenance_lakehouse",
    schedule="0 2 * * 0",  # Sunday 2 AM UTC
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["maintenance", "admin"],
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "email_on_failure": False,
    },
    doc_md=__doc__,
)
def maintenance_lakehouse():
    """Weekly maintenance: partition cleanup and VACUUM."""

    @task
    def vacuum_analyze() -> None:
        """Run VACUUM ANALYZE on all lakehouse tables.

        Reclaims space from deleted/updated rows and updates table statistics
        for the query planner. Critical for performance on a low-RAM host.
        """
        from src.ingestion.connection import get_engine
        from sqlalchemy import text

        engine = get_engine()
        tables = [
            "lakehouse.raw",
            "lakehouse.bronze_product",
            "lakehouse.silver_product",
            "lakehouse.gold_product",
            "lakehouse.dim_product",
            "lakehouse.fact_price_history",
            "lakehouse.scrape_run",
        ]
        # VACUUM cannot run inside a transaction block
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            for table in tables:
                logger.info("VACUUM ANALYZE %s", table)
                conn.execute(text(f"VACUUM ANALYZE {table}"))  # noqa: S608 — table names from allowlist

    @task
    def drop_old_partitions(retention_days: int = 90) -> list[str]:
        """Drop raw table monthly partitions older than *retention_days*.

        Args:
            retention_days: Partitions with data older than this are dropped.

        Returns:
            List of dropped partition names.
        """
        from src.ingestion.connection import get_engine
        from sqlalchemy import text
        import datetime

        engine = get_engine()
        cutoff = datetime.date.today() - datetime.timedelta(days=retention_days)

        with engine.connect() as conn:
            partitions = conn.execute(
                text("""
                    SELECT schemaname || '.' || tablename AS full_name
                    FROM pg_tables
                    WHERE schemaname = 'lakehouse'
                      AND tablename LIKE 'raw_%'
                    ORDER BY tablename
                """)
            ).fetchall()

        dropped = []
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            for (partition_name,) in partitions:
                # Partition naming convention: raw_YYYY_MM
                parts = partition_name.split("_")
                if len(parts) >= 3:
                    try:
                        year = int(parts[-2])
                        month = int(parts[-1])
                        partition_date = datetime.date(year, month, 1)
                        if partition_date < cutoff.replace(day=1):
                            logger.info("Dropping partition: %s", partition_name)
                            conn.execute(text(f"DROP TABLE IF EXISTS {partition_name}"))  # noqa: S608
                            dropped.append(partition_name)
                    except (ValueError, IndexError):
                        continue

        logger.info("Dropped %d old partitions", len(dropped))
        return dropped

    @task
    def log_table_sizes() -> None:
        """Log row counts and sizes for all lakehouse tables for monitoring."""
        from src.ingestion.connection import get_engine
        from sqlalchemy import text

        engine = get_engine()
        with engine.connect() as conn:
            rows = conn.execute(
                text("""
                    SELECT
                        schemaname || '.' || tablename AS table_name,
                        pg_size_pretty(pg_total_relation_size(schemaname || '.' || tablename)) AS size,
                        n_live_tup AS live_rows
                    FROM pg_stat_user_tables
                    WHERE schemaname = 'lakehouse'
                    ORDER BY pg_total_relation_size(schemaname || '.' || tablename) DESC
                """)
            ).fetchall()

        for table_name, size, live_rows in rows:
            logger.info("Table %-50s size=%-10s rows=%d", table_name, size, live_rows)

    vacuum = vacuum_analyze()
    partitions = drop_old_partitions()
    sizes = log_table_sizes()

    vacuum >> partitions >> sizes


maintenance_dag = maintenance_lakehouse()
