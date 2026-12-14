"""Storage interface used by the SDK.

The interface is deliberately small (insert, replace, select) so the run logger and the
inventory loader don't depend on Redshift, and tests can use an in-memory store.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

Row = Mapping[str, Any]

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")
_TABLE = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")


class StoreError(RuntimeError):
    """A statement failed or timed out."""


class ObsStore(Protocol):
    def insert(self, inserts: Mapping[str, Sequence[Row]]) -> None:
        """Insert rows into one or more tables, all in one transaction."""

    def replace(self, table: str, key_column: str, key_values: Sequence[str], rows: Sequence[Row]) -> None:
        """Delete rows whose key_column is in key_values, then insert rows, in one transaction."""

    def select(self, table: str, where: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        """Return rows matching all equality conditions in where."""


def check_table(name: str) -> str:
    """Table names are SDK constants, never user input; reject anything that isn't schema.table."""
    if not _TABLE.match(name):
        raise ValueError(f"Invalid table name {name!r}; expected lowercase schema.table")
    return name


def check_column(name: str) -> str:
    if not _IDENTIFIER.match(name):
        raise ValueError(f"Invalid column name {name!r}; expected a lowercase identifier")
    return name


def row_columns(rows: Sequence[Row]) -> list[str]:
    """Columns of a batch of rows. All rows in a batch must have the same columns."""
    if not rows:
        return []
    columns = list(rows[0].keys())
    for row in rows[1:]:
        if list(row.keys()) != columns:
            raise ValueError("All rows inserted together must have the same columns in the same order")
    return [check_column(column) for column in columns]
