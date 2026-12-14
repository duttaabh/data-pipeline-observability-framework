"""Reference data of the simulated CRM (customer source system), shared by its generator and the
customer pipelines (one source of truth)."""

from __future__ import annotations

import re
from datetime import date

from orders_lib.reference import CUSTOMER_COUNT  # the customers orders are placed by: C0000000 to C0999999

# Columns of the full customer snapshot, in file order.
SNAPSHOT_COLUMNS = ("customer_id", "full_name", "email", "segment", "loyalty_tier", "country", "signup_date")
# Columns of a day's change file, in file order. Each row is the customer's full profile after
# the change (new: a signup; update: a profile change). The data quality contract matches this.
CHANGE_COLUMNS = ("customer_id", "change_type", "full_name", "email", "segment", "loyalty_tier", "country",
                  "signup_date", "changed_at")
# Attributes whose change makes a new version of the customer in the dimension (SCD type 2).
TRACKED_ATTRIBUTES = ("full_name", "email", "segment", "loyalty_tier", "country")

CHANGE_TYPES = ("new", "update")
SEGMENTS = (("consumer", 80), ("small_business", 15), ("corporate", 5))
LOYALTY_TIERS = (("none", 50), ("bronze", 25), ("silver", 15), ("gold", 8), ("platinum", 2))
EMAIL_DOMAINS = ("example.com", "mail.example", "post.example", "inbox.example")

# The snapshot is the CRM's state at the start of this date; changes are generated from then on.
CHANGES_START = date(2026, 12, 5)  # the first order date loaded
# Signups a day, on average; each day varies by up to 3%.
NEW_CUSTOMERS_PER_DAY = 2_000
# Share of existing customers whose profile changes on a day, on average (1% of 1 million:
# 10,000); each day varies by up to 3%.
UPDATE_SHARE = 0.01
DAILY_VARIATION = 0.03
# Valid-to date of a customer's current version in the dimension.
OPEN_END = date(9999, 12, 31)

SNAPSHOT_KEY = "crm/customers/snapshot/customers.csv.gz"

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def parse_business_date(value: str) -> date:
    """Validate a YYYY-MM-DD business date. It's interpolated into S3 paths and COPY commands."""
    if not isinstance(value, str) or not _DATE.match(value):
        raise ValueError(f"business_date must be YYYY-MM-DD, got {value!r}")
    day = date.fromisoformat(value)
    if day < CHANGES_START:
        raise ValueError(f"business_date {day} is before the CRM snapshot ({CHANGES_START}); changes start then")
    return day


def changes_prefix(day: date) -> str:
    """S3 prefix of one day's customer changes, in both the source and bronze buckets."""
    return f"crm/customers/business_date={day.isoformat()}/"


def changes_key(day: date) -> str:
    return f"{changes_prefix(day)}changes.csv.gz"


def manifest_key(day: date) -> str:
    return f"{changes_prefix(day)}_manifest.json"


def new_customer_index(day: date, i: int) -> int:
    """Index of the day's i-th new customer: after the existing ones, unique per day (each day has
    room for twice the average signups)."""
    return CUSTOMER_COUNT + (day - CHANGES_START).days * 2 * NEW_CUSTOMERS_PER_DAY + i
