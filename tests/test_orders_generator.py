"""The simulated source system's data generator."""

from __future__ import annotations

import csv
import gzip
import io
from collections import Counter
from datetime import date, datetime, timedelta

import pytest

from orders_lib import generator, reference
from orders_lib.generator import Defects

DAY = date(2026, 12, 1)


def generate(rows: int = 20_000, part: int = 0, **kwargs) -> tuple[list[str], list[list[str]], generator.PartStats]:
    buffer = io.BytesIO()
    stats = generator.generate_part(DAY, part, rows, buffer, chunk_rows=7_000, **kwargs)
    reader = csv.reader(io.StringIO(gzip.decompress(buffer.getvalue()).decode()))
    header, *data = list(reader)
    return header, data, stats


def test_writes_the_contract_columns_and_row_count() -> None:
    header, rows, stats = generate()
    assert header == list(reference.SOURCE_COLUMNS)
    assert len(rows) == stats.rows == 20_000
    assert all(len(row) == len(header) for row in rows)


def test_output_is_deterministic_and_ids_are_unique_across_parts() -> None:
    _, first, _ = generate(part=3)
    _, again, _ = generate(part=3)
    _, other, _ = generate(part=4)
    assert first == again
    ids = [row[0] for row in first + other]
    assert len(ids) == len(set(ids))


def test_store_local_date_of_every_order_is_the_extract_date() -> None:
    """The pipeline derives order_date as order_ts + the country's UTC offset; it must give the file's date."""
    _, rows, _ = generate()
    for order_id, _, order_ts, _, currency, _, country, _ in rows:
        info = reference.COUNTRY_BY_CODE[country]
        local = datetime.fromisoformat(order_ts) + timedelta(minutes=info.utc_offset_minutes)
        assert local.date() == DAY, (order_id, order_ts, country)
        assert currency == info.currency


def test_values_are_in_the_expected_domains() -> None:
    _, rows, _ = generate()
    statuses = Counter(row[5] for row in rows)
    assert set(statuses) == {status for status, _ in reference.STATUSES}
    assert 0.05 < statuses["cancelled"] / len(rows) < 0.09
    assert all(float(row[3]) > 0 for row in rows)
    assert {row[7] for row in rows} == {"", "web", "mobile", "store"}
    assert all(row[1].startswith("C") and len(row[1]) == 8 for row in rows)


def test_defects_are_injected_and_counted() -> None:
    defects = Defects.from_dict(
        {"null_customer": 0.01, "negative_amount": 0.02, "duplicate": 0.01, "bad_currency": 0.01, "unknown_status": 0.01}
    )
    _, rows, stats = generate(defects=defects)
    assert stats.rows == len(rows) == 20_000 + stats.injected["duplicate"]
    ids = Counter(row[0] for row in rows)
    assert sum(count - 1 for count in ids.values()) == stats.injected["duplicate"]
    # A duplicate can copy a row that already has a defect, so count defects once per order.
    unique = list({row[0]: row for row in reversed(rows)}.values())
    assert sum(1 for row in unique if row[1] == "") == stats.injected["null_customer"] > 100
    assert sum(1 for row in unique if row[3].startswith("-")) == stats.injected["negative_amount"] > 200
    assert sum(1 for row in unique if row[5] == "refunded") == stats.injected["unknown_status"] > 100


def test_cents_country_and_renamed_columns() -> None:
    header, rows, stats = generate(defects=Defects.from_dict({"cents_country": "DE", "renamed_columns": {"amount": "order_amount"}}))
    assert header[3] == "order_amount"
    _, clean_rows, _ = generate()
    clean_de = [float(r[3]) for r in clean_rows if r[6] == "DE"]
    cents_de = [float(r[3]) for r in rows if r[6] == "DE"]
    assert stats.injected["cents_country_rows"] == len(cents_de)
    assert sum(cents_de) == pytest.approx(sum(clean_de) * 100, rel=0.001)


def test_defects_can_be_limited_to_one_country() -> None:
    _, rows, stats = generate(defects=Defects.from_dict({"null_customer": 0.05, "defect_country": "BR"}))
    broken = [row for row in rows if row[1] == ""]
    assert len(broken) == stats.injected["null_customer"] > 20
    assert {row[6] for row in broken} == {"BR"}


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        ({"typo": 0.1}, "Unknown defects"),
        ({"defect_country": "ZZ"}, "defect_country"),
        ({"negative_amount": 1.5}, "between 0 and 1"),
        ({"cents_country": "ZZ"}, "cents_country"),
        ({"renamed_columns": {"price": "x"}}, "unknown columns"),
    ],
)
def test_invalid_defects_are_rejected(spec: dict, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Defects.from_dict(spec)


def test_customers_file_covers_every_customer_id() -> None:
    buffer = io.BytesIO()
    assert generator.generate_customers(buffer) == reference.CUSTOMER_COUNT
    reader = csv.reader(io.StringIO(gzip.decompress(buffer.getvalue()).decode()))
    header = next(reader)
    first = next(reader)
    assert header == ["customer_id", "country", "signup_date"]
    assert first[0] == "C0000000" and first[1] in reference.COUNTRY_BY_CODE


def test_part_count_and_order_date_validation() -> None:
    assert reference.part_count(10_000_000) == 20
    assert reference.part_count(10_000_001) == 21
    assert reference.part_count(1) == 1
    assert reference.part_key(DAY, 7) == "orders/order_date=2026-12-01/part-00007.csv.gz"
    with pytest.raises(ValueError):
        reference.parse_order_date("2026-12-01'; drop table x; --")
