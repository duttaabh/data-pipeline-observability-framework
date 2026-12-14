#!/usr/bin/env python3
"""Set the severity of one rule in a data quality rules file, keeping the rest of the file as is.

    python3 scripts/phases/rule_severity.py config/dq_rules/orders_pipeline.yml daily_sales_logic error

Used by phase5-ai-checks.sh for scenario 10. Load the rules afterwards (warehouse.py load-rules).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path


def set_severity(text: str, rule_id: str, severity: str) -> str:
    lines = text.splitlines(keepends=True)
    start = next((i for i, line in enumerate(lines) if re.match(rf"^(\s*)- id: {re.escape(rule_id)}\s*$", line)), None)
    if start is None:
        raise SystemExit(f"No rule {rule_id}")
    indent = " " * (len(lines[start]) - len(lines[start].lstrip()) + 2)
    end = next((i for i in range(start + 1, len(lines)) if not lines[i].startswith(indent)), len(lines))
    body = [line for line in lines[start + 1:end] if not line.startswith(f"{indent}severity:")]
    type_line = next(i for i, line in enumerate(body) if line.startswith(f"{indent}type:"))
    body.insert(type_line + 1, f"{indent}severity: {severity}\n")
    return "".join(lines[: start + 1] + body + lines[end:])


def main(argv: list[str]) -> int:
    if len(argv) != 3 or argv[2] not in ("error", "warn"):
        raise SystemExit(__doc__)
    path = Path(argv[0])
    path.write_text(set_severity(path.read_text(), argv[1], argv[2]))
    print(f"{argv[1]}: severity {argv[2]} in {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
