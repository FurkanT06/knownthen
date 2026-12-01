"""Storage contract tests: real files, real transactions, and competing writers."""

import concurrent.futures
import csv
import io
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from knownthen.contracts import (
    CONTRACT_VERSION, MAX_BYTES, MAX_ROWS, LedgerError, canonical_json, digest,
    format_time, parse_time, validate_id,
)
from knownthen.store import Ledger


FIELDS = ["record_id", "entity_id", "feature", "revision", "event_at", "known_at", "value", "op"]
T = "2025-01-01T00:00:00Z"


def record(record_id="r1", **changes):
    row = dict(record_id=record_id, entity_id="e1", feature="spend", revision="1",
               event_at=T, known_at=T, value="10", op="upsert")
    row.update(changes)
    return row


def csv_text(rows, fields=FIELDS):
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(fields)
    for row in rows:
        writer.writerow([row.get(name, "") for name in fields])
    return output.getvalue()


class ContractTests(unittest.TestCase):
    def test_timezone_normalization_and_microseconds_are_exact(self):
        instant = parse_time("2025-01-01T05:30:00.123456+05:30")
        self.assertEqual(format_time(instant), "2025-01-01T00:00:00.123456Z")
        self.assertEqual(parse_time("1969-12-31T23:59:59.999999Z"), -1)
        self.assertEqual(format_time(-1), "1969-12-31T23:59:59.999999Z")
        self.assertEqual(parse_time(format_time(instant)), instant)
        for invalid in [T[:-1], "2025-02-30T00:00:00Z", "2025-01-01T00:00:00+01:60",
                        "2025-01-01T00:00:00.1234567Z", "2025-01-01", None, 0]:
            with self.subTest(invalid=invalid), self.assertRaises(LedgerError):
                parse_time(invalid)
        for invalid in [True, 0.5, "0", 10**30]:
            with self.subTest(invalid=invalid), self.assertRaises(LedgerError):
                format_time(invalid)

    def test_canonical_json_hash_and_identifier_contract(self):
        self.assertEqual(canonical_json({"b": 2, "a": 1}), '{"a":1,"b":2}')
        self.assertEqual(digest({"b": 2, "a": 1}), digest({"a": 1, "b": 2}))
        self.assertNotEqual(digest({"a": 1}), digest({"a": 2}))
        with self.assertRaises(ValueError):
            canonical_json({"value": float("nan")})
        self.assertEqual(validate_id("r:0.a-b_2"), "r:0.a-b_2")
        for invalid in ["", "_first", "has space", "é", "a" * 129, False]:
            with self.subTest(invalid=invalid), self.assertRaises(LedgerError):
                validate_id(invalid)
        error = LedgerError("sample", "message", 409, {"field": "x"})
        self.assertEqual((error.code, error.message, error.status, error.details),
                         ("sample", "message", 409, {"field": "x"}))


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "ledger.sqlite3"
        self.ledger = Ledger(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def test_reordered_headers_typed_values_future_events_and_retraction(self):
        payload = csv_text([
            record(value="-1000000000", event_at="2026-01-01T00:00:00Z"),
            record(revision="2", op="retract", value=""),
        ], list(reversed(FIELDS)))
        batch = self.ledger.ingest_csv("\ufeff" + payload)
        self.assertEqual(batch["status"], "published")
        self.assertEqual(batch["accepted_rows"], 2)
        facts = self.ledger.rows()
        self.assertEqual([fact["revision"] for fact in facts], [1, 2])
        self.assertIsInstance(facts[0]["known_at"], int)
        self.assertEqual(facts[0]["value"], -1_000_000_000)
        self.assertGreater(facts[0]["event_at"], facts[0]["known_at"])
        self.assertIsNone(facts[1]["value"])
        self.assertEqual(facts[0]["row_number"], 2)
        self.assertEqual(batch["contract_version"], CONTRACT_VERSION)
        self.assertGreater(parse_time(batch["created_at"]), facts[0]["known_at"])

    def test_invalid_integer_operation_and_identifier_rows_are_not_silent(self):
        invalid = [
            record("r2", value="1.5"), record("r3", value="NaN"),
            record("r4", value="1e3"), record("r5", value="1000000001"),
            record("r6", revision="0"), record("r7", revision="1000001"),
            record("r8", op="delete"), record("r9", op="retract", value="0"),
            record("has space"), record("r11", feature="1feature"),
            record("r12", known_at="2025-01-01T00:00:00"),
        ]
        batch = self.ledger.ingest_csv(csv_text([record(), *invalid]))
        self.assertEqual(batch["status"], "published_with_quarantine")
        self.assertEqual(batch["total_rows"], 12)
        self.assertEqual(batch["accepted_rows"], 1)
        self.assertEqual(batch["quarantined_rows"], 11)
        evidence = self.ledger.quarantine(batch["batch_id"])
        self.assertEqual(evidence["total"], 11)
        self.assertTrue(all(item["errors"] for item in evidence["items"]))
        self.assertTrue(all(set(error) == {"code", "field", "message"}
                            for item in evidence["items"] for error in item["errors"]))

    def test_exact_replay_is_same_batch_with_original_receipt_and_no_new_facts(self):
        text = csv_text([record()])
        first = self.ledger.ingest_csv(text, source="feed")
        replay = self.ledger.ingest_csv(text, source="feed")
        self.assertTrue(replay.pop("reused"))
        self.assertEqual(first, replay)
        self.assertEqual(self.ledger.metadata(), {"batches": 1, "facts": 1, "quarantined_rows": 0, "runs": 0})

    def test_canonical_duplicates_and_distinct_sources(self):
        first = self.ledger.ingest_csv(csv_text([record()]), source="feed")
        again = self.ledger.ingest_csv(csv_text([
            record(value="+00010", revision="001", event_at="2025-01-01T01:00:00+01:00",
                   known_at="2024-12-31T19:00:00-05:00")
        ]), source="feed")
        self.assertNotEqual(first["batch_id"], again["batch_id"])
        self.assertEqual((again["accepted_rows"], again["duplicate_rows"]), (0, 1))
        self.assertEqual(len(self.ledger.rows()), 1)
        separate = self.ledger.ingest_csv(csv_text([record()]), source="another")
        self.assertEqual(separate["accepted_rows"], 1)
        self.assertEqual({row["source"] for row in self.ledger.rows()}, {"feed", "another"})

    def test_duplicates_inside_one_batch_are_counted_without_extra_facts(self):
        batch = self.ledger.ingest_csv(csv_text([record(), record(), record()]))
        self.assertEqual((batch["accepted_rows"], batch["duplicate_rows"]), (1, 2))
        self.assertEqual(len(self.ledger.rows()), 1)

    def test_existing_version_and_logical_identity_cannot_be_overwritten(self):
        self.ledger.ingest_csv(csv_text([record()]))
        initial = self.ledger.rows()
        conflict = self.ledger.ingest_csv(csv_text([record(value="20")]))
        self.assertEqual(conflict["status"], "blocked")
        self.assertEqual(self.ledger.rows(), initial)
        changed_entity = self.ledger.ingest_csv(csv_text([record(revision="2", entity_id="someone_else")]))
        self.assertEqual(changed_entity["status"], "blocked")
        changed_feature = self.ledger.ingest_csv(csv_text([record(revision="3", feature="other")]))
        self.assertEqual(changed_feature["status"], "blocked")
        self.assertEqual(self.ledger.rows(), initial)

    def test_all_members_of_a_conflicting_version_are_quarantined(self):
        rows = [record(value="10"), record(value="20"), record(value="10"), record("unrelated")]
        first = self.ledger.ingest_csv(csv_text(rows), source="forward")
        second = self.ledger.ingest_csv(csv_text(list(reversed(rows))), source="reverse")
        for batch in (first, second):
            self.assertEqual((batch["accepted_rows"], batch["quarantined_rows"]), (1, 3))
            self.assertEqual(self.ledger.rows([batch["batch_id"]])[0]["record_id"], "unrelated")
            self.assertTrue(all(any(e["code"] == "version_conflict" for e in row["errors"])
                                for row in self.ledger.quarantine(batch["batch_id"])["items"]))

    def test_all_versions_of_a_conflicting_batch_identity_are_quarantined(self):
        rows = [record(revision="1"), record(revision="2", entity_id="e2"),
                record(revision="3", value="invalid"), record("valid")]
        batch = self.ledger.ingest_csv(csv_text(rows))
        self.assertEqual((batch["accepted_rows"], batch["quarantined_rows"]), (1, 3))
        self.assertEqual([r["record_id"] for r in self.ledger.rows()], ["valid"])
        for item in self.ledger.quarantine(batch["batch_id"])["items"]:
            self.assertIn("identity_conflict", [error["code"] for error in item["errors"]])

    def test_strict_policy_withholds_valid_rows_and_preserves_invalid_evidence(self):
        text = csv_text([record(), record("bad", value="no")])
        strict = self.ledger.ingest_csv(text, policy="strict")
        self.assertEqual(strict["status"], "blocked")
        self.assertEqual((strict["accepted_rows"], strict["quarantined_rows"], strict["withheld_rows"]), (0, 1, 1))
        self.assertEqual(self.ledger.rows(), [])
        self.assertEqual(self.ledger.current_batch_ids(), [])
        published = self.ledger.ingest_csv(text, policy="quarantine")
        self.assertNotEqual(strict["batch_id"], published["batch_id"])
        self.assertEqual(published["accepted_rows"], 1)
        self.assertEqual(self.ledger.current_batch_ids(), [published["batch_id"]])

    def test_schema_failures_and_empty_imports_are_blocked(self):
        headers = [FIELDS + ["extra"], FIELDS[:-1], FIELDS[:-1] + ["record_id"]]
        for header in headers:
            with self.subTest(header=header):
                batch = self.ledger.ingest_csv(csv_text([record()], header))
                self.assertEqual(batch["status"], "blocked")
                self.assertEqual(batch["quarantined_rows"], 1)
                self.assertEqual(batch["errors"][0]["code"], "invalid_columns")
        for text in ["", csv_text([])]:
            batch = self.ledger.ingest_csv(text)
            self.assertEqual((batch["status"], batch["accepted_rows"]), ("blocked", 0))
        self.assertEqual(self.ledger.rows(), [])

    def test_blank_records_and_wrong_cell_counts_are_quarantined(self):
        text = csv_text([record()]) + "\nonly,two\n"
        batch = self.ledger.ingest_csv(text)
        self.assertEqual((batch["total_rows"], batch["accepted_rows"], batch["quarantined_rows"]), (3, 1, 2))
        self.assertEqual([item["row_number"] for item in self.ledger.quarantine(batch["batch_id"])["items"]], [3, 4])

    def test_bad_requests_and_parser_limits_do_not_create_batches(self):
        cases = [(None, {}), ("x" * (MAX_BYTES + 1), {}),
                 ('"unterminated', {}), (csv_text([record()]), {"source": "not a source"}),
                 (csv_text([record()]), {"policy": "ignore"}), ("\ud800", {})]
        for text, kwargs in cases:
            with self.subTest(case=kwargs), self.assertRaises(LedgerError):
                self.ledger.ingest_csv(text, **kwargs)
        too_many = csv_text([]) + ("r,e,f,1," + T + "," + T + ",1,upsert\n") * (MAX_ROWS + 1)
        with self.assertRaises(LedgerError) as caught:
            self.ledger.ingest_csv(too_many)
        self.assertEqual(caught.exception.code, "too_many_rows")
        self.assertEqual(self.ledger.metadata()["batches"], 0)

    def test_failure_before_commit_rolls_back_batch_facts_and_quarantine(self):
        text = csv_text([record(), record("bad", value="invalid")])
        with patch.object(self.ledger, "_before_commit", side_effect=RuntimeError("injected failure")):
            with self.assertRaisesRegex(RuntimeError, "injected failure"):
                self.ledger.ingest_csv(text)
        reopened = Ledger(self.path)
        self.assertEqual(reopened.metadata(), {"batches": 0, "facts": 0, "quarantined_rows": 0, "runs": 0})
        success = reopened.ingest_csv(text)
        self.assertEqual(success["status"], "published_with_quarantine")

    def test_quarantine_pagination_never_changes_membership(self):
        batch = self.ledger.ingest_csv(csv_text([record(f"r{i}", value="bad") for i in range(25)]))
        first = self.ledger.quarantine(batch["batch_id"])
        second = self.ledger.quarantine(batch["batch_id"], offset=20)
        self.assertEqual((first["total"], len(first["items"]), len(second["items"])), (25, 20, 5))
        self.assertEqual(len({x["row_number"] for x in first["items"] + second["items"]}), 25)
        self.assertEqual(self.ledger.quarantine(batch["batch_id"], offset=100)["items"], [])
        enormous_offset = self.ledger.quarantine(batch["batch_id"], offset=10**100)
        self.assertEqual((enormous_offset["total"], enormous_offset["items"]), (25, []))
        with self.assertRaises(LedgerError):
            self.ledger.quarantine(batch["batch_id"], limit=201)
        self.assertEqual(self.ledger.metadata()["quarantined_rows"], 25)

    def test_file_reopen_and_connection_contract(self):
        batch = self.ledger.ingest_csv(csv_text([record()]))
        reopened = Ledger(self.path)
        self.assertEqual(reopened.batches()[0]["batch_id"], batch["batch_id"])
        self.assertEqual(reopened.rows(), self.ledger.rows())
        with reopened.connect() as conn:
            self.assertIsInstance(conn.execute("SELECT * FROM facts").fetchone(), sqlite3.Row)
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertEqual(conn.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            self.assertGreater(conn.execute("PRAGMA busy_timeout").fetchone()[0], 0)
            self.assertEqual(reopened.current_batch_ids(conn), [batch["batch_id"]])
        with self.assertRaises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")

    def test_concurrent_identical_deliveries_create_only_one_batch(self):
        barrier = threading.Barrier(4)
        text = csv_text([record()])

        def deliver(_):
            barrier.wait(timeout=5)
            return self.ledger.ingest_csv(text)

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(deliver, range(4)))
        self.assertEqual(len({result["batch_id"] for result in results}), 1)
        self.assertEqual(sum(not result.get("reused", False) for result in results), 1)
        self.assertEqual((self.ledger.metadata()["batches"], self.ledger.metadata()["facts"]), (1, 1))

    def test_runs_are_immutable_and_same_semantics_keep_original_receipt(self):
        report = {"run_id": "run-1", "created_at": T, "rows": [{"value": 10}], "manifest": {"version": 1}}
        saved = self.ledger.save_run(report)
        later = self.ledger.save_run({**report, "created_at": "2025-02-01T00:00:00Z"})
        self.assertEqual(saved, later)
        self.assertEqual(self.ledger.get_run("run-1"), report)
        with self.assertRaises(LedgerError) as caught:
            self.ledger.save_run({**report, "rows": [{"value": 11}]})
        self.assertEqual(caught.exception.status, 409)
        self.assertEqual(self.ledger.list_runs(), [report])
        self.assertEqual(self.ledger.metadata()["runs"], 1)
        with self.assertRaises(LedgerError) as missing:
            self.ledger.get_run("missing")
        self.assertEqual(missing.exception.status, 404)
        with self.assertRaises(LedgerError):
            self.ledger.save_run({"run_id": "bad", "value": float("nan")})

    def test_failed_run_write_rolls_back(self):
        with patch.object(self.ledger, "_before_commit", side_effect=RuntimeError("injected")):
            with self.assertRaises(RuntimeError):
                self.ledger.save_run({"run_id": "attempt", "created_at": T, "rows": []})
        self.assertEqual(Ledger(self.path).metadata()["runs"], 0)


if __name__ == "__main__":
    unittest.main()
