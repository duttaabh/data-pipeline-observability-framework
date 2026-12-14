"""Read the repo's SQL files (sql/ddl, sql/views, sql/grants) as lists of statements."""

from __future__ import annotations

import re
from pathlib import Path

SQL_STAGES = ("ddl", "migrations", "views", "grants")

_LINE_COMMENT = re.compile(r"--[^\n]*")


def split_statements(text: str) -> list[str]:
    """Split a SQL script on semicolons, dropping "--" comments and empty statements.

    The repo's scripts don't put semicolons or "--" inside string literals, which keeps this simple.
    """
    without_comments = _LINE_COMMENT.sub("", text)
    return [statement.strip() for statement in without_comments.split(";") if statement.strip()]


def stage_files(sql_dir: str | Path, stage: str) -> list[Path]:
    if stage not in SQL_STAGES:
        raise ValueError(f"Unknown SQL stage {stage!r}; expected one of {SQL_STAGES}")
    return sorted((Path(sql_dir) / stage).glob("*.sql"))


def stage_statements(sql_dir: str | Path, stage: str) -> list[str]:
    """All statements of one stage, from its files in name order (e.g. sql/ddl/010_*.sql)."""
    statements: list[str] = []
    for path in stage_files(sql_dir, stage):
        statements.extend(split_statements(path.read_text(encoding="utf-8")))
    return statements
