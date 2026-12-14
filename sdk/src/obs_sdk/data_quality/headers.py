"""Read the header row of gzip CSV files in S3 without downloading them (for schema_validation)."""

from __future__ import annotations

import csv
import io
import zlib
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

HEADER_BYTES = 64 * 1024


def header_from_gzip_prefix(data: bytes) -> list[str]:
    """First CSV line of a gzip stream, given only its first bytes."""
    text = zlib.decompressobj(wbits=16 + zlib.MAX_WBITS).decompress(data).decode("utf-8", errors="replace")
    first_line = text.split("\n", 1)[0].rstrip("\r")
    return next(csv.reader(io.StringIO(first_line)), [])


def read_csv_headers(s3: Any, bucket: str, keys: Sequence[str], *, threads: int = 8) -> dict[str, list[str]]:
    def read(key: str) -> tuple[str, list[str]]:
        body = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{HEADER_BYTES - 1}")["Body"].read()
        return key, header_from_gzip_prefix(body)

    with ThreadPoolExecutor(max_workers=threads) as pool:
        return dict(pool.map(read, keys))
