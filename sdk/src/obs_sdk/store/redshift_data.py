"""Store backed by the Amazon Redshift Data API.

The Data API needs no network connection or driver: calls go over HTTPS with IAM credentials.
Without a secret_arn it authenticates as the caller's IAM identity (on MWAA, the execution
role becomes database user "IAMR:<role name>"). With a secret_arn it uses the credentials in
that Secrets Manager secret (the setup script uses the Redshift admin secret).

Data API constraints this module handles:
- Statements are asynchronous, so every call waits for the statement to finish.
- A parameter can't be NULL or an empty string, so those are written as SQL literals.
- A batch (BatchExecuteStatement) runs as one transaction and shares one parameter list.
"""

from __future__ import annotations

import contextlib
import json
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from .base import Row, StoreError, check_column, check_table, row_columns

_TERMINAL_FAILURES = {"FAILED", "ABORTED"}


class _Params:
    """Collects named Data API parameters and returns the SQL text for each value."""

    def __init__(self) -> None:
        self.items: list[dict[str, str]] = []

    def sql(self, value: Any) -> str:
        if value is None:
            return "NULL"
        if isinstance(value, (dict, list)):
            return f"json_parse({self._add(json.dumps(value, default=str, separators=(',', ':')))})"
        text = _to_text(value)
        if text == "":
            return "''"
        return self._add(text)

    def _add(self, text: str) -> str:
        name = f"p{len(self.items)}"
        self.items.append({"name": name, "value": text})
        return f":{name}"


def _to_text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (int, float, Decimal, str)):
        return str(value)
    raise TypeError(f"Unsupported value type for Redshift: {type(value).__name__}")


def _field_value(field: Mapping[str, Any]) -> Any:
    if field.get("isNull"):
        return None
    for key in ("stringValue", "longValue", "doubleValue", "booleanValue", "blobValue"):
        if key in field:
            return field[key]
    return None


class RedshiftDataStore:
    def __init__(
        self,
        *,
        workgroup: str,
        database: str,
        region: str | None = None,
        secret_arn: str | None = None,
        client: Any = None,
        timeout_seconds: float = 60.0,
        max_rows_per_statement: int = 100,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "redshift-data",
                region_name=region,
                config=Config(retries={"mode": "standard", "max_attempts": 5}),
            )
        self._client = client
        self._target: dict[str, str] = {"WorkgroupName": workgroup, "Database": database}
        if secret_arn:
            self._target["SecretArn"] = secret_arn
        self._timeout = timeout_seconds
        self._max_rows = max_rows_per_statement
        # ID of the last statement run, for linking results to Redshift's query history.
        self.last_statement_id: str | None = None
        self._sleep = sleep
        self._clock = clock

    @classmethod
    def from_settings(cls, settings: Any) -> RedshiftDataStore:
        return cls(
            workgroup=settings.redshift_workgroup,
            database=settings.redshift_database,
            region=settings.region,
            timeout_seconds=settings.statement_timeout_seconds,
        )

    # Low-level API (also used by the setup script) -------------------------------------

    def execute(self, sql: str, params: Sequence[Mapping[str, str]] = ()) -> str:
        """Run one statement and wait for it. Returns the statement ID."""
        request: dict[str, Any] = {**self._target, "Sql": sql}
        if params:
            request["Parameters"] = list(params)
        statement_id = self._client.execute_statement(**request)["Id"]
        self.last_statement_id = statement_id
        self._wait(statement_id)
        return statement_id

    def execute_batch(self, sqls: Sequence[str], params: Sequence[Mapping[str, str]] = ()) -> str:
        """Run statements in order as one transaction and wait. Returns the batch statement ID."""
        if len(sqls) == 1:
            return self.execute(sqls[0], params)
        request: dict[str, Any] = {**self._target, "Sqls": list(sqls)}
        if params:
            request["Parameters"] = list(params)
        statement_id = self._client.batch_execute_statement(**request)["Id"]
        self.last_statement_id = statement_id
        self._wait(statement_id)
        return statement_id

    def query(self, sql: str, params: Sequence[Mapping[str, str]] = ()) -> list[dict[str, Any]]:
        """Run a SELECT and return all rows as dicts keyed by lowercase column name."""
        statement_id = self.execute(sql, params)
        rows: list[dict[str, Any]] = []
        request: dict[str, Any] = {"Id": statement_id}
        while True:
            page = self._client.get_statement_result(**request)
            columns = [column["name"].lower() for column in page.get("ColumnMetadata", [])]
            for record in page.get("Records", []):
                rows.append({column: _field_value(field) for column, field in zip(columns, record, strict=True)})
            token = page.get("NextToken")
            if not token:
                return rows
            request["NextToken"] = token

    # ObsStore API ----------------------------------------------------------------------

    def insert(self, inserts: Mapping[str, Sequence[Row]]) -> None:
        params = _Params()
        sqls: list[str] = []
        for table, rows in inserts.items():
            sqls.extend(self._insert_sqls(check_table(table), rows, params))
        if sqls:
            self.execute_batch(sqls, params.items)

    def replace(self, table: str, key_column: str, key_values: Sequence[str], rows: Sequence[Row]) -> None:
        check_table(table)
        check_column(key_column)
        if not key_values:
            raise ValueError("replace() needs at least one key value")
        params = _Params()
        keys = ", ".join(params.sql(value) for value in key_values)
        sqls = [f"delete from {table} where {key_column} in ({keys})"]
        sqls.extend(self._insert_sqls(table, rows, params))
        self.execute_batch(sqls, params.items)

    def select(self, table: str, where: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        check_table(table)
        params = _Params()
        conditions = []
        for column, value in (where or {}).items():
            check_column(column)
            conditions.append(f"{column} is null" if value is None else f"{column} = {params.sql(value)}")
        sql = f"select * from {table}" + (f" where {' and '.join(conditions)}" if conditions else "")
        return self.query(sql, params.items)

    # Internals -------------------------------------------------------------------------

    def _insert_sqls(self, table: str, rows: Sequence[Row], params: _Params) -> list[str]:
        columns = row_columns(rows)
        sqls = []
        for start in range(0, len(rows), self._max_rows):
            chunk = rows[start : start + self._max_rows]
            values = ", ".join("(" + ", ".join(params.sql(row[column]) for column in columns) + ")" for row in chunk)
            sqls.append(f"insert into {table} ({', '.join(columns)}) values {values}")
        return sqls

    def _wait(self, statement_id: str) -> None:
        deadline = self._clock() + self._timeout
        delay = 0.2
        while True:
            description = self._client.describe_statement(Id=statement_id)
            status = description["Status"]
            if status == "FINISHED":
                return
            if status in _TERMINAL_FAILURES:
                raise StoreError(f"Redshift statement {statement_id} {status}: {description.get('Error', 'no error message')}")
            if self._clock() >= deadline:
                with contextlib.suppress(Exception):
                    self._client.cancel_statement(Id=statement_id)
                raise StoreError(f"Redshift statement {statement_id} still {status} after {self._timeout:.0f}s")
            self._sleep(delay)
            delay = min(delay * 1.5, 2.0)
