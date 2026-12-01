"""Independent, deliberately simple reference semantics for KnownThen.

This module imports no KnownThen implementation modules and executes no SQL.
It accepts already-valid facts with either integer epoch microseconds or ISO
timestamps, and returns only the semantic rows of a query.  It is an executable
specification for tests and benchmark verification, not a second production
engine.  Receipt metadata and run identifiers are intentionally irrelevant.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MICROSECONDS = 1_000_000


def _microseconds(value: int | str) -> int:
    """Convert without floating-point epoch arithmetic or production helpers."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if not isinstance(value, str):
        raise TypeError("Reference timestamps must be ISO strings or integer microseconds")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("Reference timestamps must include a timezone")
    delta = parsed.astimezone(timezone.utc) - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * _MICROSECONDS + delta.microseconds


def _iso(value: int) -> str:
    # timedelta keeps negative epochs and subsecond boundaries exact.
    from datetime import timedelta

    return (_EPOCH + timedelta(microseconds=value)).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")


def evaluate_rows(
    facts: Iterable[Mapping[str, Any]],
    requests: Sequence[Mapping[str, Any]],
    specs: Sequence[Mapping[str, Any]],
    mode: str = "as_known",
) -> list[dict[str, Any]]:
    """Evaluate valid input with loops and dictionaries, independently of SQL.

    The reference first resolves the highest *visible numeric revision* of each
    (source, record_id).  Only then does it apply retraction, event time and TTL.
    That ordering is essential: filtering early can resurrect an old revision.
    The visibility cutoff is inclusive; the TTL lower boundary is exclusive.
    """
    if mode not in {"as_known", "event_time"}:
        raise ValueError(f"Unknown reference mode: {mode}")

    by_entity: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for raw in facts:
        fact = dict(raw)
        fact["event_at"] = _microseconds(fact["event_at"])
        fact["known_at"] = _microseconds(fact["known_at"])
        by_entity[fact["entity_id"]].append(fact)

    output: list[dict[str, Any]] = []
    for request in sorted(requests, key=lambda item: item["request_id"]):
        decision = _microseconds(request["decision_at"])
        winners: dict[tuple[str, str], dict[str, Any]] = {}
        for fact in by_entity.get(request["entity_id"], []):
            if mode == "as_known" and fact["known_at"] > decision:
                continue
            identity = (fact["source"], fact["record_id"])
            previous = winners.get(identity)
            if previous is None or fact["revision"] > previous["revision"]:
                winners[identity] = fact

        values: dict[str, int | None] = {}
        for spec in sorted(specs, key=lambda item: item["name"]):
            eligible: list[dict[str, Any]] = []
            lookback = spec.get("lookback_seconds")
            lower = None if lookback is None else decision - lookback * _MICROSECONDS
            for fact in winners.values():
                if fact["feature"] != spec["feature"] or fact["op"] == "retract":
                    continue
                if fact["event_at"] > decision:
                    continue
                if lower is not None and fact["event_at"] <= lower:
                    continue
                eligible.append(fact)

            aggregation = spec["aggregation"]
            if aggregation == "count":
                value: int | None = len(eligible)
            elif aggregation == "sum":
                value = sum(fact["value"] for fact in eligible)
            elif aggregation == "latest":
                if not eligible:
                    value = None
                else:
                    # min + sign reversal makes every tie component explicit.
                    latest = min(
                        eligible,
                        key=lambda fact: (
                            -fact["event_at"],
                            -fact["known_at"],
                            -fact["revision"],
                            fact["source"],
                            fact["record_id"],
                            fact.get("fact_hash", ""),
                        ),
                    )
                    value = latest["value"]
            else:
                raise ValueError(f"Unknown reference aggregation: {aggregation}")
            values[spec["name"]] = value

        output.append(
            {
                "request_id": request["request_id"],
                "entity_id": request["entity_id"],
                "decision_at": _iso(decision),
                "values": values,
            }
        )
    return output
