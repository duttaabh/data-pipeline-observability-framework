"""Test helpers. Requires the "test" extra (duckdb, sqlglot).

DuckDBStore stands in for Redshift in tests. It runs the repo's real DDL, migrations and views,
and the SDK's and pipelines' Redshift SQL, on an in-process DuckDB database. Statements are
translated with sqlglot, except MERGE, which DuckDB runs as written. It implements both the
ObsStore interface and RedshiftDataStore's execute / execute_batch / query, with Data API style
named parameters ([{"name": ..., "value": ...}]).

COPY isn't supported; tests load staging tables with insert_rows().
"""

from __future__ import annotations

import json
import re
import threading
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .sql_scripts import stage_statements
from .store.base import Row, check_column, check_table, row_columns

_NAMED = re.compile(r"\$(\w+)")


def translate(statement: str) -> str:
    """Redshift SQL to DuckDB SQL."""
    import sqlglot

    stripped = statement.lstrip().lower()
    if stripped.startswith("copy "):
        raise NotImplementedError("COPY isn't supported by DuckDBStore; load staging tables with insert_rows()")
    if stripped.startswith("merge"):
        return re.sub(r"(?<!:):(\w+)", r"$\1", statement)
    # DuckDB has no SUPER type; JSON is the closest equivalent.
    statement = re.sub(r"\bsuper\b", "json", statement, flags=re.IGNORECASE)
    translated = sqlglot.transpile(statement, read="redshift", write="duckdb")[0]
    translated = re.sub(r"\bOBJECT\(", "json_object(", translated)
    # Redshift's SUPER -> text function; a DuckDB JSON value is already text.
    return re.sub(r"\bJSON_SERIALIZE\(", "to_json(", translated, flags=re.IGNORECASE)


def _value(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str)
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


class DuckDBStore:
    def __init__(self, sql_dir: str | Path) -> None:
        import duckdb

        self._connection = duckdb.connect()
        self._lock = threading.RLock()
        self.last_statement_id: str | None = None
        self.statements: list[str] = []
        for stage in ("ddl", "migrations", "views"):
            for statement in stage_statements(sql_dir, stage):
                self._connection.execute(translate(statement))

    # RedshiftDataStore interface ---------------------------------------------------------

    def execute(self, sql: str, params: Sequence[Mapping[str, str]] = ()) -> str:
        with self._lock:
            self._run(sql, params)
        return self._new_statement_id()

    def execute_batch(self, sqls: Sequence[str], params: Sequence[Mapping[str, str]] = ()) -> str:
        with self._lock:
            self._connection.execute("begin transaction")
            try:
                for sql in sqls:
                    self._run(sql, params)
                self._connection.execute("commit")
            except Exception:
                self._connection.execute("rollback")
                raise
        return self._new_statement_id()

    def query(self, sql: str, params: Sequence[Mapping[str, str]] = ()) -> list[dict[str, Any]]:
        with self._lock:
            cursor = self._run(sql, params)
            columns = [column[0] for column in cursor.description]
            rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        self._new_statement_id()
        return rows

    # ObsStore interface ------------------------------------------------------------------

    def insert(self, inserts: Mapping[str, Sequence[Row]]) -> None:
        with self._lock:
            self._connection.execute("begin transaction")
            try:
                for table, rows in inserts.items():
                    self._insert(check_table(table), rows)
                self._connection.execute("commit")
            except Exception:
                self._connection.execute("rollback")
                raise

    def replace(self, table: str, key_column: str, key_values: Sequence[str], rows: Sequence[Row]) -> None:
        check_table(table)
        check_column(key_column)
        with self._lock:
            self._connection.execute("begin transaction")
            try:
                placeholders = ", ".join("?" for _ in key_values)
                self._connection.execute(f"delete from {table} where {key_column} in ({placeholders})", list(key_values))
                self._insert(table, rows)
                self._connection.execute("commit")
            except Exception:
                self._connection.execute("rollback")
                raise

    def select(self, table: str, where: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        check_table(table)
        conditions = dict(where or {})
        clauses = [f"{check_column(column)} = ?" for column in conditions]
        sql = f"select * from {table}" + (f" where {' and '.join(clauses)}" if clauses else "")
        with self._lock:
            cursor = self._connection.execute(sql, [_value(v) for v in conditions.values()])
            columns = [column[0] for column in cursor.description]
            return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    # Test helpers ------------------------------------------------------------------------

    def insert_rows(self, table: str, rows: Sequence[Sequence[Any]]) -> None:
        """Bulk insert positional rows (e.g. a stand-in for COPY into a staging table)."""
        if not rows:
            return
        placeholders = ", ".join("?" for _ in rows[0])
        with self._lock:
            self._connection.executemany(f"insert into {check_table(table)} values ({placeholders})", [list(r) for r in rows])

    def _run(self, sql: str, params: Sequence[Mapping[str, str]]):
        self.statements.append(sql)
        translated = translate(sql)
        values = {p["name"]: p["value"] for p in params}
        used = {name: values[name] for name in set(_NAMED.findall(translated)) if name in values}
        return self._connection.execute(translated, used) if used else self._connection.execute(translated)

    def _insert(self, table: str, rows: Sequence[Row]) -> None:
        columns = row_columns(rows)
        if not columns:
            return
        placeholders = ", ".join("?" for _ in columns)
        sql = f"insert into {table} ({', '.join(columns)}) values ({placeholders})"
        self._connection.executemany(sql, [[_value(row[column]) for column in columns] for row in rows])

    def _new_statement_id(self) -> str:
        self.last_statement_id = str(uuid.uuid4())
        return self.last_statement_id
