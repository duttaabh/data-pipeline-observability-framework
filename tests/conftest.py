from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
DAGS_DIR = REPO_ROOT / "dags"
SQL_DIR = REPO_ROOT / "sql"
INVENTORY_DIR = REPO_ROOT / "config" / "inventory"

# DAG helper packages (orders_lib) are importable from dags/, as on MWAA.
sys.path.insert(0, str(DAGS_DIR))

# Airflow reads its configuration on import, so point it at a throwaway home first.
os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="obs-airflow-home-"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS_DIR)


@pytest.fixture(scope="session")
def dag_bag():
    """All DAGs in dags/, parsed the way the MWAA DAG processor parses them.

    BundleDagBag puts dags/ on sys.path, as Airflow 3's DAG processor and task runner do, so DAG
    files can import helper packages such as orders_lib.
    """
    from airflow.dag_processing.dagbag import BundleDagBag

    return BundleDagBag(dag_folder=str(DAGS_DIR), bundle_path=DAGS_DIR)


@pytest.fixture(scope="session")
def airflow_db() -> None:
    """A SQLite Airflow metadata database, needed by dag.test()."""
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)
