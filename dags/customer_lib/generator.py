"""Synthetic customer data for the simulated CRM (customer source system).

- A full snapshot of the existing customers (the CRM's state at the start of CHANGES_START):
  C0000000 to C0999999, the customers that orders are placed by, with the same country and
  signup date as orders_lib's customers file.
- One change file per business date: the day's signups (about NEW_CUSTOMERS_PER_DAY new
  customers) and profile changes (about UPDATE_SHARE of the existing customers: a loyalty tier or
  segment re-classification, or a new email). Each row is the customer's full profile after the
  change, as a CRM extract would be. A re-classification is drawn from the same distribution as
  the snapshot, so the segment and tier mix stays stable over time; it can keep the customer's
  value, and the dimension then makes no new version.

Generation is deterministic: the same date, seed and defects always give the same bytes. To
know a customer's profile before a day, the generator replays the clean changes of the days
since CHANGES_START, so an update row carries the customer's earlier changes too.

Defects can be injected for the data quality demo scenarios. They change only that day's file,
never the replayed history.
"""

from __future__ import annotations

import csv
import gzip
import io
import random
from collections import Counter
from dataclasses import asdict, dataclass, field, fields
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from itertools import accumulate
from typing import Any, BinaryIO

from orders_lib.generator import customer_countries
from orders_lib.reference import COUNTRIES

from .reference import (
    CHANGE_COLUMNS, CHANGES_START, CUSTOMER_COUNT, DAILY_VARIATION, EMAIL_DOMAINS, LOYALTY_TIERS,
    NEW_CUSTOMERS_PER_DAY, SEGMENTS, SNAPSHOT_COLUMNS, UPDATE_SHARE, new_customer_index,
)

CHUNK_ROWS = 50_000
_FIRST = ("Ana", "Ben", "Chen", "Dara", "Eli", "Fatima", "Gus", "Hana", "Ivan", "Jade", "Kofi", "Lena", "Mateo",
          "Nia", "Omar", "Priya", "Quinn", "Rosa", "Sven", "Yuki")
_LAST = ("Silva", "Smith", "Wang", "Garcia", "Muller", "Kim", "Okafor", "Rossi", "Tanaka", "Novak", "Singh", "Dubois",
         "Ali", "Cohen", "Jensen", "Lopez", "Brown", "Ivanova", "Haddad", "Moreau", "Sato", "Kowalski", "Nguyen",
         "Costa", "Fischer")
_SEGMENT_VALUES = [s for s, _ in SEGMENTS]
_SEGMENT_WEIGHTS = list(accumulate(w for _, w in SEGMENTS))
_TIER_VALUES = [t for t, _ in LOYALTY_TIERS]
_TIER_WEIGHTS = list(accumulate(w for _, w in LOYALTY_TIERS))
_COUNTRY_WEIGHTS = list(accumulate(c.weight for c in COUNTRIES))
# Which attribute a profile change touches, and how often.
_CHANGED_FIELDS = ("loyalty_tier", "segment", "email")
_CHANGED_FIELD_WEIGHTS = (60, 80, 100)


@dataclass(frozen=True)
class Defects:
    """Problems to inject into a day's change file. Shares are fractions of rows (0.01 = 1%)."""

    duplicate: float = 0.0        # an extra, conflicting row for the same customer (another tier, an earlier time)
    bad_email: float = 0.0        # email without "@"
    unknown_segment: float = 0.0  # segment "vip", which the CRM doesn't have

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> Defects:
        data = dict(data or {})
        unknown = set(data) - {f.name for f in fields(cls)}
        if unknown:
            raise ValueError(f"Unknown defects {sorted(unknown)}; allowed: {sorted(f.name for f in fields(cls))}")
        defects = cls(**data)
        for f in fields(cls):
            value = getattr(defects, f.name)
            if not isinstance(value, (int, float)) or isinstance(value, bool) or not 0.0 <= value <= 1.0:
                raise ValueError(f"Defect share {f.name} must be between 0 and 1, got {value!r}")
        return defects

    def to_dict(self) -> dict[str, Any]:
        return {key: value for key, value in asdict(self).items() if value}


@dataclass
class ChangeStats:
    rows: int = 0
    new: int = 0
    updates: int = 0
    injected: Counter = field(default_factory=Counter)

    def to_dict(self) -> dict[str, Any]:
        return {"rows": self.rows, "new": self.new, "updates": self.updates, "injected": dict(self.injected)}


def customer_id(index: int) -> str:
    return f"C{index:07d}"


def full_name(index: int) -> str:
    return f"{_FIRST[index % len(_FIRST)]} {_LAST[(index // len(_FIRST)) % len(_LAST)]}"


def email(index: int, domain: str) -> str:
    first, last = full_name(index).lower().split(" ")
    return f"{first}.{last}.{index}@{domain}"


@lru_cache(maxsize=1)
def _signup_ordinals() -> list[int]:
    """Signup date (ordinal) of every existing customer: the same sequence as orders_lib's customers file."""
    rng = random.Random("obs-poc|customer-signups")
    first_signup = date(2020, 1, 1).toordinal()
    return [first_signup + rng.randrange(2000) for _ in range(CUSTOMER_COUNT)]


@lru_cache(maxsize=1)
def _snapshot_choices() -> tuple[list[str], list[str]]:
    rng = random.Random("obs-poc|crm-snapshot")
    segments = rng.choices(_SEGMENT_VALUES, cum_weights=_SEGMENT_WEIGHTS, k=CUSTOMER_COUNT)
    tiers = rng.choices(_TIER_VALUES, cum_weights=_TIER_WEIGHTS, k=CUSTOMER_COUNT)
    return segments, tiers


def snapshot_profile(index: int) -> dict[str, str]:
    """An existing customer's profile in the snapshot."""
    segments, tiers = _snapshot_choices()
    return {
        "customer_id": customer_id(index),
        "full_name": full_name(index),
        "email": email(index, EMAIL_DOMAINS[index % len(EMAIL_DOMAINS)]),
        "segment": segments[index],
        "loyalty_tier": tiers[index],
        "country": COUNTRIES[customer_countries()[index]].code,
        "signup_date": date.fromordinal(_signup_ordinals()[index]).isoformat(),
    }


def generate_snapshot(out: BinaryIO) -> int:
    """Write the full customer snapshot (gzip CSV with a header). Returns the row count."""
    with gzip.GzipFile(fileobj=out, mode="wb", compresslevel=6, mtime=0) as compressed:
        text = io.TextIOWrapper(compressed, encoding="utf-8", newline="")
        writer = csv.writer(text, lineterminator="\n")
        writer.writerow(SNAPSHOT_COLUMNS)
        for start in range(0, CUSTOMER_COUNT, CHUNK_ROWS):
            writer.writerows(
                [snapshot_profile(i)[c] for c in SNAPSHOT_COLUMNS] for i in range(start, min(start + CHUNK_ROWS, CUSTOMER_COUNT))
            )
        text.flush()
        text.detach()
    return CUSTOMER_COUNT


def _day_changes(day: date, seed: str, state: dict[int, dict[str, str]]) -> list[dict[str, str]]:
    """The day's clean changes, as full profiles. Updates `state` (index -> current profile)."""
    rng = random.Random(f"{seed}|crm|{day.isoformat()}")
    day_start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)

    def changed_at() -> str:
        return (day_start + timedelta(seconds=rng.randrange(86400))).strftime("%Y-%m-%d %H:%M:%S")

    def about(average: float) -> int:
        return round(average * (1 + rng.uniform(-DAILY_VARIATION, DAILY_VARIATION)))

    rows = []
    for i in range(about(NEW_CUSTOMERS_PER_DAY)):
        index = new_customer_index(day, i)
        profile = {
            "customer_id": customer_id(index),
            "full_name": full_name(index),
            "email": email(index, rng.choice(EMAIL_DOMAINS)),
            "segment": rng.choices(_SEGMENT_VALUES, cum_weights=_SEGMENT_WEIGHTS)[0],
            "loyalty_tier": "none",
            "country": rng.choices(COUNTRIES, cum_weights=_COUNTRY_WEIGHTS)[0].code,
            "signup_date": day.isoformat(),
        }
        state[index] = profile
        rows.append({**profile, "change_type": "new", "changed_at": changed_at()})
    for index in sorted(rng.sample(range(CUSTOMER_COUNT), about(CUSTOMER_COUNT * UPDATE_SHARE))):
        profile = dict(state.get(index) or snapshot_profile(index))
        changed = rng.choices(_CHANGED_FIELDS, cum_weights=_CHANGED_FIELD_WEIGHTS)[0]
        if changed == "loyalty_tier":
            profile["loyalty_tier"] = rng.choices(_TIER_VALUES, cum_weights=_TIER_WEIGHTS)[0]
        elif changed == "segment":
            profile["segment"] = rng.choices(_SEGMENT_VALUES, cum_weights=_SEGMENT_WEIGHTS)[0]
        else:
            current = profile["email"].rsplit("@", 1)[1]
            profile["email"] = email(index, rng.choice([d for d in EMAIL_DOMAINS if d != current]))
        state[index] = profile
        rows.append({**profile, "change_type": "update", "changed_at": changed_at()})
    return rows


def changes(day: date, *, seed: str = "obs-poc") -> list[dict[str, str]]:
    """The day's clean change rows, after replaying the changes of the days before it."""
    state: dict[int, dict[str, str]] = {}
    replay = CHANGES_START
    while replay < day:
        _day_changes(replay, seed, state)
        replay += timedelta(days=1)
    return _day_changes(day, seed, state)


def generate_changes(day: date, out: BinaryIO, *, seed: str = "obs-poc", defects: Defects | None = None) -> ChangeStats:
    """Write the day's change file (gzip CSV with a header) to `out`. Returns what was written."""
    defects = defects or Defects()
    rows = changes(day, seed=seed)
    stats = ChangeStats(new=sum(r["change_type"] == "new" for r in rows), updates=sum(r["change_type"] == "update" for r in rows))
    rng = random.Random(f"{seed}|crm-defects|{day.isoformat()}")
    out_rows = []
    for row in rows:
        row = dict(row)
        if rng.random() < defects.bad_email:
            row["email"] = row["email"].replace("@", "-at-")
            stats.injected["bad_email"] += 1
        if rng.random() < defects.unknown_segment:
            row["segment"] = "vip"
            stats.injected["unknown_segment"] += 1
        out_rows.append(row)
        if rng.random() < defects.duplicate:
            # A conflicting copy: another tier, recorded a minute earlier.
            earlier = datetime.strptime(row["changed_at"], "%Y-%m-%d %H:%M:%S") - timedelta(minutes=1)
            other = rng.choice([t for t in _TIER_VALUES if t != row["loyalty_tier"]])
            out_rows.append({**row, "loyalty_tier": other, "changed_at": earlier.strftime("%Y-%m-%d %H:%M:%S")})
            stats.injected["duplicate"] += 1
    with gzip.GzipFile(fileobj=out, mode="wb", compresslevel=6, mtime=0) as compressed:
        text = io.TextIOWrapper(compressed, encoding="utf-8", newline="")
        writer = csv.writer(text, lineterminator="\n")
        writer.writerow(CHANGE_COLUMNS)
        writer.writerows([row[c] for c in CHANGE_COLUMNS] for row in out_rows)
        text.flush()
        text.detach()
    stats.rows = len(out_rows)
    return stats
