"""Synthetic order data for the simulated source system.

One day of orders is written as gzip CSV part files of ROWS_PER_PART rows each. Generation is
deterministic: the same date, part, row count, seed and defects always give the same bytes, so
re-running a day is idempotent.

Only the standard library is used, and rows are written in chunks, so a task generating a
500,000-row part needs a few MB of memory.

Defects can be injected on purpose for the data quality demo scenarios (Phases 4 and 5).
"""

from __future__ import annotations

import csv
import gzip
import io
import random
import time
from collections import Counter
from dataclasses import asdict, dataclass, field, fields
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from itertools import accumulate
from typing import Any, BinaryIO

from .reference import CHANNELS, COUNTRIES, CUSTOMER_COUNT, SOURCE_COLUMNS, STATUSES

CHUNK_ROWS = 50_000
_COUNTRY_WEIGHTS = list(accumulate(country.weight for country in COUNTRIES))
_STATUS_VALUES = [status for status, _ in STATUSES]
_STATUS_WEIGHTS = list(accumulate(weight for _, weight in STATUSES))
_CHANNEL_VALUES = [channel for channel, _ in CHANNELS]
_CHANNEL_WEIGHTS = list(accumulate(weight for _, weight in CHANNELS))
_MISSING_CHANNEL_SHARE = 0.02
_MAX_ORDER_USD = 5000.0


@dataclass(frozen=True)
class Defects:
    """Problems to inject. Shares are fractions of rows (0.01 = 1%)."""

    null_customer: float = 0.0          # customer_id empty
    unknown_customer: float = 0.0       # customer_id not in the customers file
    negative_amount: float = 0.0
    bad_amount_format: float = 0.0      # e.g. "12,50" (comma decimal separator)
    bad_currency: float = 0.0           # e.g. "usd" or "US$"
    unknown_status: float = 0.0         # e.g. "refunded"
    duplicate: float = 0.0              # an extra copy of an earlier row (same order_id)
    cents_country: str | None = None    # amounts for this country are 100x (cents, not units)
    defect_country: str | None = None   # the row defects above apply only to this country's rows
    renamed_columns: dict[str, str] = field(default_factory=dict)  # header changes, e.g. {"amount": "order_amount"}

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> Defects:
        data = dict(data or {})
        known = {f.name for f in fields(cls)}
        unknown = set(data) - known
        if unknown:
            raise ValueError(f"Unknown defects {sorted(unknown)}; allowed: {sorted(known)}")
        defects = cls(**data)
        for f in fields(cls):
            value = getattr(defects, f.name)
            if isinstance(value, float) and not 0.0 <= value <= 1.0:
                raise ValueError(f"Defect share {f.name} must be between 0 and 1, got {value}")
        for name in ("cents_country", "defect_country"):
            code = getattr(defects, name)
            if code and code not in {c.code for c in COUNTRIES}:
                raise ValueError(f"{name} {code!r} isn't one of the generated countries")
        bad_columns = set(defects.renamed_columns) - set(SOURCE_COLUMNS)
        if bad_columns:
            raise ValueError(f"renamed_columns has unknown columns {sorted(bad_columns)}")
        return defects

    def to_dict(self) -> dict[str, Any]:
        return {key: value for key, value in asdict(self).items() if value not in (0.0, None, {})}

    @property
    def any_row_defects(self) -> bool:
        return any(
            getattr(self, name) > 0
            for name in ("null_customer", "unknown_customer", "negative_amount", "bad_amount_format",
                         "bad_currency", "unknown_status", "duplicate")
        )


@dataclass
class PartStats:
    part: int
    rows: int = 0
    injected: Counter = field(default_factory=Counter)

    def to_dict(self) -> dict[str, Any]:
        return {"part": self.part, "rows": self.rows, "injected": dict(self.injected)}


@lru_cache(maxsize=1)
def customer_countries() -> list[int]:
    """Country index of every customer, deterministic. Orders use their customer's country."""
    rng = random.Random("obs-poc|customers")
    return rng.choices(range(len(COUNTRIES)), cum_weights=_COUNTRY_WEIGHTS, k=CUSTOMER_COUNT)


def customer_id(index: int) -> str:
    return f"C{index:07d}"


def header(defects: Defects) -> list[str]:
    return [defects.renamed_columns.get(column, column) for column in SOURCE_COLUMNS]


def generate_part(
    order_date: date,
    part: int,
    rows: int,
    out: BinaryIO,
    *,
    seed: str = "obs-poc",
    defects: Defects | None = None,
    chunk_rows: int = CHUNK_ROWS,
) -> PartStats:
    """Write one gzip CSV part (with a header row) to `out`. Returns what was written."""
    defects = defects or Defects()
    rng = random.Random(f"{seed}|{order_date.isoformat()}|{part}")
    countries_of = customer_countries()
    day_start = datetime(order_date.year, order_date.month, order_date.day, tzinfo=timezone.utc)
    # UTC epoch second at which the local day starts, per country.
    local_day_start = [
        (day_start - timedelta(minutes=country.utc_offset_minutes)).timestamp() for country in COUNTRIES
    ]
    cents_index = next((i for i, c in enumerate(COUNTRIES) if c.code == defects.cents_country), None)
    id_prefix = f"O{order_date:%Y%m%d}{part:03d}"
    stats = PartStats(part=part)

    with gzip.GzipFile(fileobj=out, mode="wb", compresslevel=6, mtime=0) as compressed:
        text = io.TextIOWrapper(compressed, encoding="utf-8", newline="")
        writer = csv.writer(text, lineterminator="\n")
        writer.writerow(header(defects))
        for start in range(0, rows, chunk_rows):
            n = min(chunk_rows, rows - start)
            batch = _rows(rng, start, n, id_prefix, countries_of, local_day_start, cents_index)
            if defects.any_row_defects:
                batch = _inject(rng, batch, defects, stats.injected)
            elif cents_index is not None:
                stats.injected["cents_country_rows"] += sum(1 for row in batch if row[6] == defects.cents_country)
            writer.writerows(batch)
            stats.rows += len(batch)
        text.flush()
        text.detach()
    return stats


def _rows(rng, start, n, id_prefix, countries_of, local_day_start, cents_index) -> list[list[str]]:
    customers = [rng.randrange(CUSTOMER_COUNT) for _ in range(n)]
    statuses = rng.choices(_STATUS_VALUES, cum_weights=_STATUS_WEIGHTS, k=n)
    channels = rng.choices(_CHANNEL_VALUES, cum_weights=_CHANNEL_WEIGHTS, k=n)
    batch = []
    for i in range(n):
        customer = customers[i]
        country_index = countries_of[customer]
        country = COUNTRIES[country_index]
        epoch = local_day_start[country_index] + rng.random() * 86400.0
        amount = min(rng.lognormvariate(3.8, 0.9), _MAX_ORDER_USD) * country.fx_per_usd
        if country_index == cents_index:
            amount *= 100
        channel = "" if rng.random() < _MISSING_CHANNEL_SHARE else channels[i]
        batch.append(
            [
                f"{id_prefix}{start + i:07d}",
                customer_id(customer),
                time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(epoch)),
                f"{amount:.2f}",
                country.currency,
                statuses[i],
                country.code,
                channel,
            ]
        )
    return batch


def _inject(rng: random.Random, batch: list[list[str]], defects: Defects, injected: Counter) -> list[list[str]]:
    out = []
    for row in batch:
        if defects.cents_country and row[6] == defects.cents_country:
            injected["cents_country_rows"] += 1
        if defects.defect_country and row[6] != defects.defect_country:
            out.append(row)
            continue
        if rng.random() < defects.null_customer:
            row[1] = ""
            injected["null_customer"] += 1
        elif rng.random() < defects.unknown_customer:
            row[1] = f"X{rng.randrange(10**7):07d}"
            injected["unknown_customer"] += 1
        if rng.random() < defects.negative_amount:
            row[3] = f"-{row[3]}"
            injected["negative_amount"] += 1
        elif rng.random() < defects.bad_amount_format:
            row[3] = row[3].replace(".", ",")
            injected["bad_amount_format"] += 1
        if rng.random() < defects.bad_currency:
            row[4] = rng.choice([row[4].lower(), row[4][:2] + "$"])
            injected["bad_currency"] += 1
        if rng.random() < defects.unknown_status:
            row[5] = "refunded"
            injected["unknown_status"] += 1
        out.append(row)
        if out and rng.random() < defects.duplicate:
            out.append(list(rng.choice(out)))
            injected["duplicate"] += 1
    return out


def generate_customers(out: BinaryIO) -> int:
    """Write the customers reference file (gzip CSV with a header). Returns the row count."""
    countries_of = customer_countries()
    rng = random.Random("obs-poc|customer-signups")
    first_signup = date(2020, 1, 1).toordinal()
    with gzip.GzipFile(fileobj=out, mode="wb", compresslevel=6, mtime=0) as compressed:
        text = io.TextIOWrapper(compressed, encoding="utf-8", newline="")
        writer = csv.writer(text, lineterminator="\n")
        writer.writerow(["customer_id", "country", "signup_date"])
        for start in range(0, CUSTOMER_COUNT, CHUNK_ROWS):
            writer.writerows(
                [
                    customer_id(index),
                    COUNTRIES[countries_of[index]].code,
                    date.fromordinal(first_signup + rng.randrange(2000)).isoformat(),
                ]
                for index in range(start, min(start + CHUNK_ROWS, CUSTOMER_COUNT))
            )
        text.flush()
        text.detach()
    return CUSTOMER_COUNT
