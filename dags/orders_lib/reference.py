"""Reference data shared by the source generator and the pipeline (one source of truth)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date

# Columns of the source extract, in file order. The data quality contract (Phase 4) matches this.
SOURCE_COLUMNS = ("order_id", "customer_id", "order_ts", "amount", "currency", "status", "country", "channel")

ROWS_PER_PART = 500_000
CUSTOMER_COUNT = 1_000_000
# Customer reference file (gzip CSV: customer_id, country, signup_date), in the source and bronze buckets.
CUSTOMERS_KEY = "customers/customers.csv.gz"

# Order statuses and their share of orders. Revenue excludes cancelled orders.
STATUSES = (("placed", 20), ("shipped", 30), ("delivered", 40), ("cancelled", 7), ("returned", 3))
CHANNELS = (("web", 55), ("mobile", 35), ("store", 10))


@dataclass(frozen=True)
class Country:
    code: str
    currency: str
    # Fixed offset of "store-local" time from UTC. Fixed offsets (no daylight saving) keep the
    # generator and the SQL that derives order_date in exact agreement.
    utc_offset_minutes: int
    # Rough units of local currency per USD, so amounts look plausible per currency.
    fx_per_usd: float
    weight: int


COUNTRIES = (
    Country("US", "USD", -300, 1.0, 30),
    Country("CA", "CAD", -300, 1.35, 6),
    Country("MX", "MXN", -360, 17.0, 5),
    Country("BR", "BRL", -180, 5.0, 6),
    Country("GB", "GBP", 0, 0.8, 10),
    Country("DE", "EUR", 60, 0.92, 10),
    Country("FR", "EUR", 60, 0.92, 8),
    Country("IN", "INR", 330, 83.0, 12),
    Country("JP", "JPY", 540, 150.0, 8),
    Country("AU", "AUD", 600, 1.5, 5),
)
COUNTRY_BY_CODE = {country.code: country for country in COUNTRIES}

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def parse_order_date(value: str) -> date:
    """Validate a YYYY-MM-DD order date. It's interpolated into S3 paths and COPY commands."""
    if not isinstance(value, str) or not _DATE.match(value):
        raise ValueError(f"order_date must be YYYY-MM-DD, got {value!r}")
    return date.fromisoformat(value)


def part_count(rows: int, rows_per_part: int = ROWS_PER_PART) -> int:
    return max(1, -(-rows // rows_per_part))


def source_prefix(order_date: date) -> str:
    """S3 prefix of one day's extract, in both the source and bronze buckets."""
    return f"orders/order_date={order_date.isoformat()}/"


def part_key(order_date: date, part: int) -> str:
    return f"{source_prefix(order_date)}part-{part:05d}.csv.gz"


def manifest_key(order_date: date) -> str:
    return f"{source_prefix(order_date)}_manifest.json"
