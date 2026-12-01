"""Historical reconstruction, immutable run manifests, and evidence.

``known_at`` is a trusted source declaration, not proof of ingestion time.
SQL computes values; the Python evidence path identifies and checks their
contributors. Neither reporting pagination nor diagnostic samples affect SQL.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import re
import sqlite3
from typing import Any

from .contracts import (
    CONTRACT_VERSION,
    LedgerError,
    canonical_json,
    digest,
    format_time,
    parse_time,
    validate_id,
)

ENGINE_VERSION = "1.0.0"
_SQL = Path(__file__).with_name("queries.sql").read_text(encoding="utf-8")
_SQL_SHA256 = hashlib.sha256(_SQL.encode("utf-8")).hexdigest()
_NAME = re.compile(r"[a-zA-Z][a-zA-Z0-9_.-]{0,63}\Z")
_FACT_FIELDS = (
    "fact_hash", "source", "record_id", "entity_id", "feature", "revision",
    "event_at", "known_at", "value", "op",
)


def _error(code: str, message: str, *, status: int = 400, details=None):
    raise LedgerError(code, message, status=status, details=details)


def _fields(item: Any, expected: set[str], label: str) -> None:
    if not isinstance(item, dict) or set(item) != expected:
        _error("invalid_query", f"{label} must contain exactly {', '.join(sorted(expected))}.")


def _name(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        _error("invalid_query", f"{label} must be a name of 1–64 ASCII letters, digits, '.', '_' or '-', starting with a letter.")
    return value


def _normalize(requests, specs, mode):
    if mode not in ("as_known", "event_time"):
        _error("invalid_query", "mode must be as_known or event_time.")
    if not isinstance(requests, list) or not 1 <= len(requests) <= 500:
        _error("invalid_query", "Provide between 1 and 500 requests.")
    if not isinstance(specs, list) or not 1 <= len(specs) <= 12:
        _error("invalid_query", "Provide between 1 and 12 feature specs.")
    normalized_requests, normalized_specs = [], []
    request_ids, spec_names = set(), set()
    for item in requests:
        _fields(item, {"request_id", "entity_id", "decision_at"}, "A request")
        request_id = validate_id(item["request_id"], "request_id")
        entity_id = validate_id(item["entity_id"], "entity_id")
        if request_id in request_ids:
            _error("invalid_query", f"Duplicate request_id: {request_id}.")
        request_ids.add(request_id)
        normalized_requests.append({
            "request_id": request_id,
            "entity_id": entity_id,
            "decision_at": format_time(parse_time(item["decision_at"])),
        })
    for item in specs:
        _fields(item, {"name", "feature", "aggregation", "lookback_seconds"}, "A feature spec")
        name = _name(item["name"], "Feature spec name")
        feature = _name(item["feature"], "Feature name")
        if name in spec_names:
            _error("invalid_query", f"Duplicate feature spec name: {name}.")
        spec_names.add(name)
        if item["aggregation"] not in ("latest", "sum", "count"):
            _error("invalid_query", "aggregation must be latest, sum or count.")
        lookback = item["lookback_seconds"]
        if lookback is not None and (type(lookback) is not int or lookback <= 0):
            _error("invalid_query", "lookback_seconds must be null or a positive integer.")
        normalized_specs.append({
            "name": name, "feature": feature,
            "aggregation": item["aggregation"], "lookback_seconds": lookback,
        })
    normalized_requests.sort(key=lambda item: item["request_id"])
    normalized_specs.sort(key=lambda item: item["name"])
    return normalized_requests, normalized_specs


def _snapshot(ledger, conn, batch_ids):
    available = sorted(ledger.current_batch_ids(conn))
    if batch_ids is None:
        selected = available
    else:
        if not isinstance(batch_ids, list):
            _error("invalid_snapshot", "batch_ids must be a list or null.")
        for batch_id in batch_ids:
            validate_id(batch_id, "batch_id")
        if len(set(batch_ids)) != len(batch_ids):
            _error("invalid_snapshot", "batch_ids must not contain duplicates.")
        selected = sorted(batch_ids)
        missing = sorted(set(selected) - set(available))
        if missing:
            _error("invalid_snapshot", "Snapshot contains missing or unpublished batches.", details={"batch_ids": missing})
    rows = conn.execute(
        "SELECT f.* FROM facts AS f JOIN json_each(?) AS b ON f.batch_id=b.value "
        "ORDER BY f.source, f.record_id, f.revision, f.fact_hash",
        (canonical_json(selected),),
    ).fetchall()
    return selected, [dict(row) for row in rows]


def _canonical_fact(row):
    result = {field: row[field] for field in _FACT_FIELDS}
    result["event_at"] = format_time(row["event_at"])
    result["known_at"] = format_time(row["known_at"])
    return result


def _input_hash(facts):
    ordered = sorted(facts, key=lambda row: (row["source"], row["record_id"], row["revision"], row["fact_hash"]))
    return digest([_canonical_fact(row) for row in ordered])


def _query_rows(conn, requests, specs, mode, batch_ids):
    sql_requests = [{**request, "decision_at": parse_time(request["decision_at"])} for request in requests]
    # Date inputs lie in datetime's year 1..9999 range. A trillion seconds
    # covers that entire span; saturating only this SQL representation avoids
    # integer overflow without changing any supported window's membership.
    sql_specs = [{
        **spec,
        "lookback_us": None if spec["lookback_seconds"] is None
        else min(spec["lookback_seconds"], 1_000_000_000_000) * 1_000_000,
    } for spec in specs]
    cells = conn.execute(_SQL, {
        "requests": canonical_json(sql_requests), "specs": canonical_json(sql_specs),
        "mode": mode, "batch_ids": canonical_json(batch_ids),
    }).fetchall()
    rows = {request["request_id"]: {**request, "values": {}} for request in requests}
    for cell in cells:
        rows[cell["request_id"]]["values"][cell["spec_name"]] = cell["value"]
    if len(cells) != len(requests) * len(specs):
        _error("query_invariant", "Query did not preserve every request/spec cell.", status=500)
    return list(rows.values())


def _compute_reports(ledger, requests, specs, modes, batch_ids):
    reports = []
    try:
        with ledger.connect() as conn:
            conn.execute("BEGIN")
            selected, facts = _snapshot(ledger, conn, batch_ids)
            input_hash = _input_hash(facts)
            for mode in modes:
                rows = _query_rows(conn, requests, specs, mode, selected)
                manifest = {
                    "engine_version": ENGINE_VERSION,
                    "contract_version": CONTRACT_VERSION,
                    "sql_sha256": _SQL_SHA256,
                    "mode": mode,
                    "input_sha256": input_hash,
                    "request_sha256": digest({"requests": requests, "feature_specs": specs, "mode": mode}),
                    "output_sha256": digest(rows),
                    "batch_ids": selected,
                    "requests": requests,
                    "feature_specs": specs,
                }
                reports.append({
                    "run_id": digest(manifest), "mode": mode,
                    "request_count": len(requests), "feature_count": len(specs),
                    "rows": rows, "manifest": manifest,
                    "created_at": format_time(parse_time(datetime.now(timezone.utc).isoformat())),
                })
    except sqlite3.Error as exc:
        raise LedgerError("query_failed", "SQLite could not complete the feature reconstruction.", status=500) from exc
    return reports, facts


def build_report(ledger, requests, specs, mode="as_known", batch_ids=None, persist=True):
    """Compute from one immutable published-batch snapshot and optionally save."""
    if type(persist) is not bool:
        _error("invalid_query", "persist must be a boolean.")
    normalized_requests, normalized_specs = _normalize(requests, specs, mode)
    reports, _ = _compute_reports(ledger, normalized_requests, normalized_specs, [mode], batch_ids)
    report = reports[0]
    return ledger.save_run(report) if persist else report


def _validate_saved_report(report):
    manifest = report.get("manifest", {})
    expected = {"engine_version": ENGINE_VERSION, "contract_version": CONTRACT_VERSION, "sql_sha256": _SQL_SHA256}
    differences = {key: {"saved": manifest.get(key), "current": value} for key, value in expected.items() if manifest.get(key) != value}
    if differences:
        _error("replay_version_mismatch", "This run requires a different engine, contract or SQL version.", status=409, details=differences)
    if (
        digest(manifest) != report.get("run_id")
        or manifest.get("mode") != report.get("mode")
        or digest(report.get("rows")) != manifest.get("output_sha256")
    ):
        _error("run_integrity_error", "The saved run does not match its manifest.", status=409)
    return manifest


def replay_run(ledger, run_id):
    """Replay the original snapshot without replacing its saved report."""
    validate_id(run_id, "run_id")
    original = ledger.get_run(run_id)
    manifest = _validate_saved_report(original)
    replayed = build_report(
        ledger, manifest["requests"], manifest["feature_specs"], original["mode"],
        batch_ids=manifest["batch_ids"], persist=False,
    )
    replayed_manifest = replayed["manifest"]
    input_matches = manifest["input_sha256"] == replayed_manifest["input_sha256"]
    return {
        "matches": input_matches and manifest["output_sha256"] == replayed_manifest["output_sha256"],
        "run_id": run_id,
        "original_hash": manifest["output_sha256"],
        "replayed_hash": replayed_manifest["output_sha256"],
        "input_matches": input_matches,
    }


def _rank(row):
    return (-row["event_at"], -row["known_at"], -row["revision"], row["source"], row["record_id"], row["fact_hash"])


def _cell_evidence(facts, request, spec, mode):
    decision = parse_time(request["decision_at"])
    candidates = [row for row in facts if row["entity_id"] == request["entity_id"] and row["feature"] == spec["feature"]]
    candidates.sort(key=lambda row: (row["source"], row["record_id"], -row["revision"], row["fact_hash"]))
    winners = {}
    for row in candidates:
        if mode == "as_known" and row["known_at"] > decision:
            continue
        key = row["source"], row["record_id"]
        if key not in winners or row["revision"] > winners[key]["revision"]:
            winners[key] = row
    statuses, eligible = {}, []
    for row in candidates:
        key = row["source"], row["record_id"]
        if mode == "as_known" and row["known_at"] > decision:
            status = "not_known_yet"
        elif winners[key]["fact_hash"] != row["fact_hash"]:
            status = "superseded_revision"
        elif row["op"] == "retract":
            status = "retracted"
        elif row["event_at"] > decision:
            status = "future_event"
        elif spec["lookback_seconds"] is not None and row["event_at"] <= decision - spec["lookback_seconds"] * 1_000_000:
            status = "expired"
        else:
            status = "contributing"
            eligible.append(row)
        statuses[row["fact_hash"]] = status
    eligible.sort(key=_rank)
    contributors = eligible
    if spec["aggregation"] == "latest":
        contributors = eligible[:1]
        for row in eligible[1:]:
            statuses[row["fact_hash"]] = "older_event"
    if spec["aggregation"] == "latest":
        value = contributors[0]["value"] if contributors else None
    elif spec["aggregation"] == "count":
        value = len(contributors)
    else:
        value = sum(row["value"] for row in contributors)
    return {
        "candidates": candidates, "statuses": statuses, "contributors": contributors,
        "winners": winners, "value": value,
    }


def _change_reason(facts, request, spec):
    known = _cell_evidence(facts, request, spec, "as_known")
    event = _cell_evidence(facts, request, spec, "event_time")
    aggregation = spec["aggregation"]
    contributions = []
    for evidence in (known, event):
        contributions.append({
            (row["source"], row["record_id"]): 1 if aggregation == "count" else row["value"]
            for row in evidence["contributors"]
        })
    before_contributions, after_contributions = contributions
    # An absent latest value is null, distinct from a selected zero. For sums
    # and counts an absent record contributes zero; retracting a zero-valued
    # record therefore cannot explain a changed sum.
    absent = None if aggregation == "latest" else 0
    affected = before_contributions.keys() | after_contributions.keys()
    decision = parse_time(request["decision_at"])
    reasons = set()
    for key in affected:
        if before_contributions.get(key, absent) == after_contributions.get(key, absent):
            continue
        after = event["winners"].get(key)
        before = known["winners"].get(key)
        if after is None or after["known_at"] <= decision:
            continue
        if before is not None and after["fact_hash"] == before["fact_hash"]:
            continue
        if aggregation == "latest":
            # Selection can change merely because another record outranks an
            # updated former winner. Restore this key's visible version while
            # holding all other event-time winners fixed: if the scalar stays
            # the same, do not label that shadowed update as its cause. Jointly
            # redundant changes may leave no single cause; use the fallback.
            restored = [row for identity, row in event["winners"].items() if identity != key]
            if before is not None:
                restored.append(before)
            if _cell_evidence(restored, request, spec, "event_time")["value"] == event["value"]:
                continue
        if after["op"] == "retract":
            reasons.add("late_retraction")
        elif before is not None:
            reasons.add("late_revision")
        else:
            reasons.add("late_arrival")
    for reason in ("late_retraction", "late_revision", "late_arrival"):
        if reason in reasons:
            return reason
    return "availability_cutoff"


def compare_modes(ledger, requests, specs, batch_ids=None):
    """Compare semantic cell values using exactly one read-transaction snapshot."""
    normalized_requests, normalized_specs = _normalize(requests, specs, "as_known")
    reports, facts = _compute_reports(ledger, normalized_requests, normalized_specs, ["as_known", "event_time"], batch_ids)
    known, event = [ledger.save_run(report) for report in reports]
    grouped_facts = defaultdict(list)
    for fact in facts:
        grouped_facts[(fact["entity_id"], fact["feature"])].append(fact)
    changes = []
    for request, known_row, event_row in zip(normalized_requests, known["rows"], event["rows"]):
        for spec in normalized_specs:
            name = spec["name"]
            before, after = known_row["values"][name], event_row["values"][name]
            if before != after:
                changes.append({
                    "request_id": request["request_id"], "feature": name,
                    "as_known": before, "event_time": after,
                    "reason": _change_reason(grouped_facts[(request["entity_id"], spec["feature"])], request, spec),
                })
    return {
        "as_known": known, "event_time": event,
        "changed_cells": len(changes),
        "compared_cells": len(normalized_requests) * len(normalized_specs),
        "changes": changes,
    }


def explain_cell(ledger, run_id, request_id, feature_name, offset=0, limit=200):
    """Return exact contributor hashes and a bounded page of candidate evidence."""
    validate_id(run_id, "run_id")
    validate_id(request_id, "request_id")
    _name(feature_name, "Feature spec name")
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 0 <= limit <= 200:
        _error("invalid_pagination", "offset must be nonnegative and limit must be between 0 and 200.")
    report = ledger.get_run(run_id)
    manifest = _validate_saved_report(report)
    request = next((row for row in manifest["requests"] if row["request_id"] == request_id), None)
    spec = next((row for row in manifest["feature_specs"] if row["name"] == feature_name), None)
    if request is None or spec is None:
        _error("cell_not_found", "The requested cell is not part of this run.", status=404)
    with ledger.connect() as conn:
        conn.execute("BEGIN")
        _, facts = _snapshot(ledger, conn, manifest["batch_ids"])
    if _input_hash(facts) != manifest["input_sha256"]:
        _error("run_integrity_error", "The saved snapshot no longer matches its input fingerprint.", status=409)
    evidence = _cell_evidence(facts, request, spec, report["mode"])
    saved_row = next(row for row in report["rows"] if row["request_id"] == request_id)
    value = saved_row["values"][feature_name]
    if evidence["value"] != value:
        _error("witness_mismatch", "Candidate evidence does not reproduce the saved cell.", status=409)
    candidates = evidence["candidates"]
    page = candidates[offset:offset + limit]
    return {
        "request_id": request_id, "entity_id": request["entity_id"],
        "feature": feature_name, "source_feature": spec["feature"],
        "mode": report["mode"], "decision_at": request["decision_at"], "value": value,
        "aggregation": spec["aggregation"], "lookback_seconds": spec["lookback_seconds"],
        "candidate_count": len(candidates), "contributor_count": len(evidence["contributors"]),
        "contributors": [row["fact_hash"] for row in evidence["contributors"]],
        "candidates": [{**_canonical_fact(row), "status": evidence["statuses"][row["fact_hash"]]} for row in page],
        "offset": offset, "limit": limit,
        "truncated": offset > 0 or len(page) < len(candidates),
        "has_more": offset + len(page) < len(candidates),
    }
