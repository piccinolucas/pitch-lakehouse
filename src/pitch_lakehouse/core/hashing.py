"""Row hash spec. Every engine must produce the same SHA-256 for the same logical
row, or a table written by one engine and merged by the other would look fully
changed. reference_row_hash is what the tests compare each engine against.

Canonical form of a value, by logical type:
    string     the value itself
    int64      decimal digits, e.g. "42"
    float64    value rounded to micro-units, as an integer: 0.0761 -> "76100"
               (avoids "1e-05" vs "1.0E-5" differences between engines)
    bool       "true" / "false"
    timestamp  microseconds since the Unix epoch (UTC), e.g. "1668960000000000"
    date       ISO 8601, e.g. "2022-11-20"
    null       NULL_TOKEN

Columns are hashed in contract order, joined by SEPARATOR.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime
from typing import Any

# ASCII unit separator: cannot appear in normal text
# separador de unidad ASCII: no aparece en texto normal
SEPARATOR = "\x1f"
NULL_TOKEN = "\\N"
FLOAT_SCALE = 1_000_000
HASH_COLUMN = "_row_hash"


def canonical_value(value: Any, logical_type: str) -> str:
    if value is None:
        return NULL_TOKEN
    if logical_type == "string":
        return str(value)
    if logical_type == "int64":
        return str(int(value))
    if logical_type == "float64":
        return str(int(round(float(value) * FLOAT_SCALE)))
    if logical_type == "bool":
        return "true" if value else "false"
    if logical_type == "timestamp":
        ts = value if value.tzinfo else value.replace(tzinfo=UTC)
        delta = ts - datetime(1970, 1, 1, tzinfo=UTC)
        return str((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds)
    if logical_type == "date":
        return (value if isinstance(value, date) else date.fromisoformat(str(value))).isoformat()
    raise ValueError(f"Unknown logical type {logical_type!r}")


def reference_row_hash(row: dict[str, Any], columns: dict[str, str]) -> str:
    payload = SEPARATOR.join(canonical_value(row.get(c), t) for c, t in columns.items())
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
