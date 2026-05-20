"""RunContext dataclass — carries run metadata through the pipeline.

Passed via Airflow XCom so every task shares the same run_id and dag_run_id
without re-querying the database.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass
class RunContext:
    """Immutable metadata for one DAG run.

    Attributes:
        run_id: UUID string from scrape_run table. Primary key for all rows.
        dag_run_id: Airflow's run_id string (e.g. 'scheduled__2025-05-12T09:00:00').
        started_at: UTC datetime when start_run task executed.
    """
    run_id: str
    dag_run_id: str
    started_at: datetime
