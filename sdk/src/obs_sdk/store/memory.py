"""In-memory store for tests and local runs."""

from __future__ import annotations

import copy
import threading
from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

from .base import Row, check_column, check_table, row_columns


class MemoryStore:
    def __init__(self) -> None:
        self.tables: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._lock = threading.Lock()

    def insert(self, inserts: Mapping[str, Sequence[Row]]) -> None:
        staged = {check_table(table): [dict(row) for row in rows] for table, rows in inserts.items()}
        for rows in staged.values():
            row_columns(rows)
        with self._lock:
            for table, rows in staged.items():
                self.tables[table].extend(copy.deepcopy(rows))

    def replace(self, table: str, key_column: str, key_values: Sequence[str], rows: Sequence[Row]) -> None:
        check_table(table)
        check_column(key_column)
        row_columns(rows)
        keys = set(key_values)
        with self._lock:
            kept = [row for row in self.tables[table] if row.get(key_column) not in keys]
            self.tables[table] = kept + [copy.deepcopy(dict(row)) for row in rows]

    def select(self, table: str, where: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        check_table(table)
        conditions = dict(where or {})
        for column in conditions:
            check_column(column)
        with self._lock:
            return [
                copy.deepcopy(row)
                for row in self.tables.get(table, [])
                if all(row.get(column) == value for column, value in conditions.items())
            ]
