# obs-sdk

Shared SDK for the data pipeline observability PoC. See [../docs/poc-plan.md](../docs/poc-plan.md).

| Module | Purpose |
|---|---|
| `obs_sdk.settings` | Settings from `AIRFLOW__OBS__*` environment variables (set by the CDK stack on MWAA) |
| `obs_sdk.store` | Writes and reads the `obs` tables: Redshift Data API store, in-memory store for tests |
| `obs_sdk.inventory` | Job inventory YAML loader and validator, sync to `obs.job_inventory` |
| `obs_sdk.run_logging` | Run events, log links (Airflow UI, CloudWatch), fail-open run logger |
| `obs_sdk.integrations.airflow` | Airflow callbacks and `log_metrics()` for DAG authors |

## Instrumenting a DAG

```python
from obs_sdk.integrations.airflow import dag_callbacks, log_metrics, task_callbacks

@dag(dag_id="my_pipeline", default_args={**task_callbacks(), "retries": 1}, **dag_callbacks())
def my_pipeline():
    @task
    def load():
        ...
        log_metrics(records_inserted=980, records_rejected=20)
```

Every DAG must also have an entry in `config/inventory/<dag_id>.yml` with business names for the pipeline and each task.

## Tests

```bash
pip install -e ".[test]"
pytest -q
```
