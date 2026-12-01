"""Immutable, file-backed event revisions and their ingestion evidence.

A batch is classified completely before any facts are inserted.  BEGIN IMMEDIATE
serializes writers, so an identical concurrent delivery observes the first
transaction's batch rather than publishing a second copy.  The database is local;
this is not a distributed delivery or exactly-once guarantee.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sqlite3
from typing import Any

from .contracts import (
    CONTRACT_VERSION, MAX_BYTES, MAX_ROWS, LedgerError, canonical_json, digest,
    format_time, parse_time, validate_id,
)


_COLUMNS = (
    "record_id", "entity_id", "feature", "revision", "event_at", "known_at", "value", "op"
)
_FACT_COLUMNS = ("source",) + _COLUMNS
_NAME = re.compile(r"[a-zA-Z][a-zA-Z0-9_.-]{0,63}\Z", re.ASCII)
_INTEGER = re.compile(r"[+-]?[0-9]+\Z", re.ASCII)
_SCHEMA_VERSION = 1

# The total import is bounded first, so a single field cannot exceed this limit.
# Raising the process-wide csv parser limit avoids a lower, platform-default cap
# accidentally changing the contract for otherwise bounded inputs.
csv.field_size_limit(MAX_BYTES)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _name(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise LedgerError(
            "invalid_name",
            f"{field_name} must be 1–64 ASCII letters/digits or . _ -, starting with a letter.",
            details={"field": field_name},
        )
    return value


def _integer(text: str, field_name: str, minimum: int, maximum: int) -> int:
    if not _INTEGER.fullmatch(text):
        raise LedgerError("invalid_integer", f"{field_name} must be a decimal integer.")
    sign = "-" if text.startswith("-") else ""
    digits = text.lstrip("+-").lstrip("0") or "0"
    # Bound conversion before int(), including Python's long-integer digit cap.
    if len(digits) > len(str(max(abs(minimum), abs(maximum)))):
        raise LedgerError("integer_out_of_range", f"{field_name} is outside its allowed range.")
    number = int(sign + digits)
    if not minimum <= number <= maximum:
        raise LedgerError("integer_out_of_range", f"{field_name} must be between {minimum} and {maximum}.")
    return number


def _error(code: str, field_name: str | None, message: str) -> dict[str, Any]:
    return {"code": code, "field": field_name, "message": message}


def _page(value: Any, name: str, maximum: int | None = None, minimum: int = 1) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise LedgerError("invalid_pagination", f"{name} must be an integer of at least {minimum}.")
    if maximum is not None and value > maximum:
        raise LedgerError("invalid_pagination", f"{name} must not exceed {maximum}.")
    return value


@dataclass
class _InputRow:
    number: int
    raw: Any
    partial: dict[str, Any] = field(default_factory=dict)
    errors: list[dict[str, Any]] = field(default_factory=list)
    fact_hash: str | None = None


def _read_csv(text: str) -> tuple[list[str], list[list[str]]]:
    reader = csv.reader(io.StringIO(text.removeprefix("\ufeff"), newline=""), strict=True)
    try:
        header = next(reader, [])
        rows = []
        for cells in reader:
            if len(rows) == MAX_ROWS:
                raise LedgerError("too_many_rows", f"CSV accepts at most {MAX_ROWS:,} data records.", 413)
            rows.append(cells)
    except csv.Error as exc:
        raise LedgerError("malformed_csv", "CSV quoting or record syntax is malformed.") from exc
    return header, rows


def _validate_row(number: int, cells: list[str], header: list[str], source: str) -> _InputRow:
    if len(cells) != len(_COLUMNS):
        return _InputRow(number, cells, errors=[_error(
            "row_width", "row", "Each data record must contain exactly eight cells; blank records are invalid."
        )])
    raw = dict(zip(header, cells))
    row = _InputRow(number, raw, partial={"source": source})

    def capture(key: str, validator: Any) -> None:
        try:
            row.partial[key] = validator(raw[key])
        except LedgerError as exc:
            row.errors.append(_error(exc.code, key, exc.message))

    capture("record_id", lambda x: validate_id(x, "record_id"))
    capture("entity_id", lambda x: validate_id(x, "entity_id"))
    capture("feature", lambda x: _name(x, "feature"))
    capture("revision", lambda x: _integer(x, "revision", 1, 1_000_000))
    capture("event_at", parse_time)
    capture("known_at", parse_time)
    if raw["op"] not in ("upsert", "retract"):
        row.errors.append(_error("invalid_operation", "op", "op must be upsert or retract."))
    else:
        row.partial["op"] = raw["op"]
        if raw["op"] == "retract":
            row.partial["value"] = None
            if raw["value"] != "":
                row.errors.append(_error("retraction_value", "value", "A retraction must have a blank value."))
        else:
            capture("value", lambda x: _integer(x, "value", -1_000_000_000, 1_000_000_000))
    if not row.errors:
        row.fact_hash = digest(row.partial)
    return row


class _ClosingConnection(sqlite3.Connection):
    """Keep SQLite's transaction context behavior, and also close its handle."""

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


class Ledger:
    def __init__(self, path: str | os.PathLike[str]) -> None:
        try:
            path_string = os.fspath(path)
        except TypeError as exc:
            raise LedgerError("invalid_path", "Ledger requires a filesystem path.") from exc
        if not isinstance(path_string, str) or not path_string or path_string == ":memory:" or path_string.startswith("file:"):
            raise LedgerError("invalid_path", "Use a persistent filesystem path, not an in-memory or URI database.")
        self.path = str(Path(path_string).absolute())
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=10, isolation_level=None, factory=_ClosingConnection)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 10000")
        conn.execute("PRAGMA synchronous = FULL")
        return conn

    def _initialize(self) -> None:
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("BEGIN IMMEDIATE")
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, _SCHEMA_VERSION):
                raise LedgerError("schema_version_mismatch", "Database schema version is not supported.", 409)
            statements = [
                """CREATE TABLE IF NOT EXISTS batches (
                    batch_id TEXT PRIMARY KEY, source TEXT NOT NULL, policy TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('published','published_with_quarantine','blocked')),
                    total_rows INTEGER NOT NULL, accepted_rows INTEGER NOT NULL,
                    duplicate_rows INTEGER NOT NULL, quarantined_rows INTEGER NOT NULL,
                    withheld_rows INTEGER NOT NULL, input_sha256 TEXT NOT NULL,
                    contract_version TEXT NOT NULL, created_at TEXT NOT NULL,
                    errors_json TEXT NOT NULL, columns_json TEXT NOT NULL,
                    UNIQUE(source, input_sha256, policy, contract_version)
                )""",
                """CREATE TABLE IF NOT EXISTS facts (
                    fact_hash TEXT PRIMARY KEY, source TEXT NOT NULL, record_id TEXT NOT NULL,
                    entity_id TEXT NOT NULL, feature TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision BETWEEN 1 AND 1000000),
                    event_at INTEGER NOT NULL, known_at INTEGER NOT NULL,
                    value INTEGER, op TEXT NOT NULL CHECK(op IN ('upsert','retract')),
                    batch_id TEXT NOT NULL REFERENCES batches(batch_id), row_number INTEGER NOT NULL,
                    UNIQUE(source, record_id, revision),
                    CHECK((op='upsert' AND value IS NOT NULL AND value BETWEEN -1000000000 AND 1000000000)
                       OR (op='retract' AND value IS NULL))
                )""",
                "CREATE INDEX IF NOT EXISTS facts_entity_feature_time ON facts(entity_id,feature,known_at,event_at)",
                "CREATE INDEX IF NOT EXISTS facts_batch ON facts(batch_id)",
                """CREATE TABLE IF NOT EXISTS quarantined (
                    batch_id TEXT NOT NULL REFERENCES batches(batch_id), row_number INTEGER NOT NULL,
                    raw_json TEXT NOT NULL, errors_json TEXT NOT NULL,
                    PRIMARY KEY(batch_id,row_number)
                )""",
                """CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY, semantic_sha256 TEXT NOT NULL,
                    created_at TEXT NOT NULL, report_json TEXT NOT NULL
                )""",
                """CREATE TRIGGER IF NOT EXISTS facts_identity_guard BEFORE INSERT ON facts
                    WHEN EXISTS(SELECT 1 FROM facts WHERE source=NEW.source AND record_id=NEW.record_id
                      AND (entity_id!=NEW.entity_id OR feature!=NEW.feature))
                    BEGIN SELECT RAISE(ABORT,'logical record identity is immutable'); END""",
                """CREATE TRIGGER IF NOT EXISTS facts_no_update BEFORE UPDATE ON facts
                    BEGIN SELECT RAISE(ABORT,'facts are immutable'); END""",
                """CREATE TRIGGER IF NOT EXISTS facts_no_delete BEFORE DELETE ON facts
                    BEGIN SELECT RAISE(ABORT,'facts are immutable'); END""",
            ]
            for statement in statements:
                conn.execute(statement)
            conn.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")

    def _before_commit(self) -> None:
        """Failure-injection seam for tests; never accepted from an API request."""

    @staticmethod
    def _batch(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["errors"] = json.loads(result.pop("errors_json"))
        result.pop("columns_json", None)
        return result

    def ingest_csv(self, csv_text: str, source: str = "demo", policy: str = "quarantine") -> dict[str, Any]:
        source = _name(source, "source")
        if policy not in ("quarantine", "strict"):
            raise LedgerError("invalid_policy", "policy must be quarantine or strict.")
        if not isinstance(csv_text, str):
            raise LedgerError("invalid_csv", "CSV input must be text.")
        try:
            encoded = csv_text.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise LedgerError("invalid_csv", "CSV input must contain valid Unicode scalar values.") from exc
        if len(encoded) > MAX_BYTES:
            raise LedgerError("input_too_large", "CSV input exceeds the 8 MiB UTF-8 limit.", 413)
        input_sha = hashlib.sha256(encoded).hexdigest()
        batch_id = digest({"source": source, "input_sha256": input_sha, "policy": policy, "contract_version": CONTRACT_VERSION})
        header, cells = _read_csv(csv_text)
        schema_errors = []
        if len(header) != len(_COLUMNS) or set(header) != set(_COLUMNS):
            schema_errors.append(_error(
                "invalid_columns", "header",
                "CSV must contain record_id,entity_id,feature,revision,event_at,known_at,value,op exactly once, with no additional columns."
            ))
        if schema_errors:
            # Preserve the header once on the batch, not copied into every row.
            rows = [_InputRow(i, values, errors=list(schema_errors)) for i, values in enumerate(cells, 2)]
        else:
            rows = [_validate_row(i, values, header, source) for i, values in enumerate(cells, 2)]

        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            previous = conn.execute("SELECT * FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
            if previous is not None:
                return {**self._batch(previous), "reused": True}

            by_record: dict[str, list[_InputRow]] = {}
            by_version: dict[tuple[str, int], list[_InputRow]] = {}
            for row in rows:
                record_id = row.partial.get("record_id")
                if record_id is not None:
                    by_record.setdefault(record_id, []).append(row)
                if row.fact_hash is not None:
                    by_version.setdefault((record_id, row.partial["revision"]), []).append(row)

            # Classify whole logical identities, never let input order choose a winner.
            for record_id, members in by_record.items():
                identities = {(r.partial["entity_id"], r.partial["feature"]) for r in members
                              if "entity_id" in r.partial and "feature" in r.partial}
                existing = conn.execute(
                    "SELECT entity_id,feature FROM facts WHERE source=? AND record_id=? LIMIT 1",
                    (source, record_id),
                ).fetchone()
                conflict = len(identities) > 1
                existing_conflict = existing is not None and any(identity != tuple(existing) for identity in identities)
                if conflict or existing_conflict:
                    error = _error("identity_conflict", "record_id", "Entity and feature must remain unchanged for every revision of a logical record.")
                    for row in members:
                        row.errors.append(error)

            existing_versions: dict[tuple[str, int], str | None] = {}
            for key, members in by_version.items():
                existing = conn.execute(
                    "SELECT fact_hash FROM facts WHERE source=? AND record_id=? AND revision=?",
                    (source, key[0], key[1]),
                ).fetchone()
                existing_hash = existing[0] if existing else None
                existing_versions[key] = existing_hash
                hashes = {r.fact_hash for r in members}
                if len(hashes) > 1 or (existing_hash is not None and hashes != {existing_hash}):
                    error = _error("version_conflict", "revision", "A version key has conflicting canonical payloads; no conflicting member is published.")
                    for row in members:
                        row.errors.append(error)

            rejected = [r for r in rows if r.errors]
            new_facts: dict[str, _InputRow] = {}
            duplicates = 0
            for row in rows:
                if row.errors:
                    continue
                key = (row.partial["record_id"], row.partial["revision"])
                if existing_versions[key] is not None or row.fact_hash in new_facts:
                    duplicates += 1
                else:
                    new_facts[row.fact_hash] = row
            errors = list(schema_errors)
            valid_count = len(rows) - len(rejected)
            blocked = bool(schema_errors) or valid_count == 0 or (policy == "strict" and bool(rejected))
            if valid_count == 0:
                errors.append(_error("no_valid_rows", None, "Batch contains no valid data records."))
            elif policy == "strict" and rejected:
                errors.append(_error("strict_gate", None, "Strict policy withholds all new facts because at least one record is invalid."))
            status = "blocked" if blocked else ("published_with_quarantine" if rejected else "published")
            result = {
                "batch_id": batch_id, "source": source, "policy": policy, "status": status,
                "total_rows": len(rows), "accepted_rows": 0 if blocked else len(new_facts),
                "duplicate_rows": duplicates, "quarantined_rows": len(rejected),
                "withheld_rows": len(new_facts) if blocked else 0,
                "input_sha256": input_sha, "contract_version": CONTRACT_VERSION,
                "created_at": _now(), "errors": errors,
            }
            conn.execute(
                """INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (batch_id, source, policy, status, result["total_rows"], result["accepted_rows"],
                 duplicates, len(rejected), result["withheld_rows"], input_sha, CONTRACT_VERSION,
                 result["created_at"], canonical_json(errors), canonical_json(header)),
            )
            conn.executemany(
                "INSERT INTO quarantined VALUES(?,?,?,?)",
                ((batch_id, r.number, canonical_json(r.raw), canonical_json(r.errors)) for r in rejected),
            )
            if not blocked:
                conn.executemany(
                    """INSERT INTO facts(fact_hash,source,record_id,entity_id,feature,revision,event_at,known_at,value,op,batch_id,row_number)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    ((r.fact_hash, *(r.partial[column] for column in _FACT_COLUMNS), batch_id, r.number)
                     for r in new_facts.values()),
                )
            self._before_commit()
            return result

    def batches(self, limit: int = 50) -> list[dict[str, Any]]:
        limit = _page(limit, "limit", 500)
        with self.connect() as conn:
            return [self._batch(row) for row in conn.execute(
                "SELECT * FROM batches ORDER BY created_at DESC,batch_id LIMIT ?", (limit,)
            )]

    def quarantine(self, batch_id: str, limit: int = 20, offset: int = 0) -> dict[str, Any]:
        batch_id = validate_id(batch_id, "batch_id")
        limit = _page(limit, "limit", 200)
        offset = _page(offset, "offset", minimum=0)
        with self.connect() as conn:
            batch = conn.execute("SELECT quarantined_rows,columns_json FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
            if batch is None:
                raise LedgerError("batch_not_found", "Batch does not exist.", 404)
            items = []
            # Any offset past the end is a valid empty page, including integers
            # too large for SQLite's signed 64-bit parameter representation.
            if offset < batch["quarantined_rows"]:
                items = [
                    {"row_number": row["row_number"], "raw": json.loads(row["raw_json"]), "errors": json.loads(row["errors_json"])}
                    for row in conn.execute(
                        "SELECT * FROM quarantined WHERE batch_id=? ORDER BY row_number LIMIT ? OFFSET ?",
                        (batch_id, limit, offset),
                    )
                ]
            return {"total": batch["quarantined_rows"], "items": items, "columns": json.loads(batch["columns_json"]), "limit": limit, "offset": offset}

    def current_batch_ids(self, conn: sqlite3.Connection | None = None) -> list[str]:
        if conn is None:
            with self.connect() as owned:
                return self.current_batch_ids(owned)
        return [row[0] for row in conn.execute(
            "SELECT batch_id FROM batches WHERE status IN ('published','published_with_quarantine') ORDER BY batch_id"
        )]

    def rows(self, batch_ids: list[str] | None = None) -> list[dict[str, Any]]:
        if batch_ids is not None:
            if not isinstance(batch_ids, (list, tuple)):
                raise LedgerError("invalid_batches", "batch_ids must be a list of batch IDs.")
            batch_ids = sorted({validate_id(value, "batch_id") for value in batch_ids})
            if not batch_ids:
                return []
        with self.connect() as conn:
            conn.execute("BEGIN")
            if batch_ids is None:
                return [dict(row) for row in conn.execute("SELECT * FROM facts ORDER BY source,record_id,revision")]
            result = []
            # Small parameter groups also work with SQLite builds whose variable
            # limit is only 999.  The explicit read transaction freezes all groups.
            for start in range(0, len(batch_ids), 500):
                group = batch_ids[start:start + 500]
                placeholders = ",".join("?" for _ in group)
                result.extend(dict(row) for row in conn.execute(
                    f"SELECT * FROM facts WHERE batch_id IN ({placeholders})", group
                ))
            return sorted(result, key=lambda row: (row["source"], row["record_id"], row["revision"]))

    def metadata(self) -> dict[str, int]:
        with self.connect() as conn:
            row = conn.execute("""SELECT
                (SELECT count(*) FROM batches) AS batches,
                (SELECT count(*) FROM facts) AS facts,
                (SELECT count(*) FROM quarantined) AS quarantined_rows,
                (SELECT count(*) FROM runs) AS runs""").fetchone()
            return dict(row)

    def save_run(self, report: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(report, dict):
            raise LedgerError("invalid_run", "A run report must be a JSON object.")
        run_id = validate_id(report.get("run_id"), "run_id")
        try:
            encoded = canonical_json(report)
            if len(encoded.encode("utf-8")) > MAX_BYTES:
                raise LedgerError("run_too_large", "Run report exceeds 8 MiB.", 413)
            stored = json.loads(encoded)
            if "created_at" not in stored:
                stored["created_at"] = _now()
            parse_time(stored["created_at"])
            semantic_hash = digest({key: value for key, value in stored.items() if key != "created_at"})
        except (TypeError, ValueError, UnicodeEncodeError) as exc:
            raise LedgerError("invalid_run", "Run report must contain finite, serializable JSON values.") from exc
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            previous = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if previous is not None:
                if previous["semantic_sha256"] != semantic_hash:
                    raise LedgerError("run_conflict", "run_id already identifies a different immutable report.", 409)
                return json.loads(previous["report_json"])
            conn.execute("INSERT INTO runs VALUES(?,?,?,?)", (run_id, semantic_hash, stored["created_at"], canonical_json(stored)))
            self._before_commit()
            return stored

    def get_run(self, run_id: str) -> dict[str, Any]:
        run_id = validate_id(run_id, "run_id")
        with self.connect() as conn:
            row = conn.execute("SELECT report_json FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if row is None:
                raise LedgerError("run_not_found", "Run does not exist.", 404)
            return json.loads(row[0])

    def list_runs(self, limit: int = 50) -> list[dict[str, Any]]:
        limit = _page(limit, "limit", 500)
        with self.connect() as conn:
            return [json.loads(row[0]) for row in conn.execute(
                "SELECT report_json FROM runs ORDER BY created_at DESC,run_id LIMIT ?", (limit,)
            )]
