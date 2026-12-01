"""Small, explicit contracts shared by KnownThen's store and query engine.

All temporal comparisons use integer epoch microseconds.  In particular, neither
parsing nor formatting passes through a floating-point Unix timestamp.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
from typing import Any


CONTRACT_VERSION = "1.0.0"
MAX_BYTES = 8 * 1024 * 1024
MAX_ROWS = 50_000

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}\Z", re.ASCII)
_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:[Zz]|[+-][0-9]{2}:[0-9]{2})\Z",
    re.ASCII,
)


class LedgerError(Exception):
    """An expected input, conflict, or lookup failure with an HTTP-friendly code."""

    def __init__(
        self,
        code: str,
        message: str,
        status: int = 400,
        details: Any = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.details = details


def canonical_json(obj: Any) -> str:
    """Stable JSON for JSON-compatible values; NaN and infinities are errors."""
    return json.dumps(
        obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def digest(obj: Any) -> str:
    """SHA-256 of canonical UTF-8 JSON, not a signature or an authenticity claim."""
    return hashlib.sha256(canonical_json(obj).encode("utf-8")).hexdigest()


def validate_id(value: Any, field: str = "id") -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise LedgerError(
            "invalid_id",
            f"{field} must be 1–128 ASCII letters/digits or . _ : -, starting with a letter or digit.",
            details={"field": field},
        )
    return value


def parse_time(value: str) -> int:
    """Parse a timezone-bearing ISO timestamp without rounding submicroseconds.

    Accepted spelling: YYYY-MM-DDTHH:MM:SS[.ffffff](Z|+HH:MM|-HH:MM).
    Calendar and offset values are checked as well as the lexical shape.
    """
    if not isinstance(value, str) or not _TIMESTAMP.fullmatch(value):
        raise LedgerError(
            "invalid_timestamp",
            "Timestamp must include seconds and a timezone (Z or ±HH:MM), with at most six fractional digits.",
        )
    # datetime.fromisoformat normalizes offsets such as +01:60; reject those
    # instead of accepting a different declared offset silently.
    if value[-1] not in "Zz":
        if int(value[-5:-3]) > 23 or int(value[-2:]) > 59:
            raise LedgerError("invalid_timestamp", "Timestamp timezone offset is out of range.")
    normalized = value.replace("t", "T")
    if normalized[-1] in "Zz":
        normalized = normalized[:-1] + "+00:00"
    try:
        instant = datetime.fromisoformat(normalized).astimezone(timezone.utc)
        delta = instant - _EPOCH
    except (ValueError, OverflowError) as exc:
        raise LedgerError("invalid_timestamp", "Timestamp has an invalid date, time, or UTC range.") from exc
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def format_time(value: int) -> str:
    """Canonical UTC spelling, always with six fractional digits and Z."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise LedgerError("invalid_timestamp", "Epoch microseconds must be an integer.")
    try:
        instant = _EPOCH + timedelta(microseconds=value)
    except (OverflowError, ValueError) as exc:
        raise LedgerError("invalid_timestamp", "Epoch microseconds are outside the supported calendar range.") from exc
    return instant.isoformat(timespec="microseconds").replace("+00:00", "Z")
