"""Golden semantics, replay boundaries, and evidence contracts for KnownThen."""

import copy
import csv
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from knownthen.contracts import LedgerError
from knownthen.query import build_report, compare_modes, explain_cell, replay_run
from knownthen.store import Ledger


HEADER = ["record_id", "entity_id", "feature", "revision", "event_at", "known_at", "value", "op"]
DECISION = "2026-01-01T12:00:00Z"


def fact(record_id, value, *, revision=1, event="2026-01-01T11:00:00Z", known="2026-01-01T11:00:00Z", entity="e1", feature="risk", op="upsert"):
    return [record_id, entity, feature, revision, event, known, "" if value is None else value, op]


def csv_text(rows):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(HEADER)
    writer.writerows(rows)
    return stream.getvalue()


def request(request_id="q1", entity="e1", decision=DECISION):
    return {"request_id": request_id, "entity_id": entity, "decision_at": decision}


def spec(name="latest", aggregation="latest", lookback=None, feature="risk"):
    return {"name": name, "feature": feature, "aggregation": aggregation, "lookback_seconds": lookback}


class QueryTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.ledger = Ledger(Path(self.directory.name) / "ledger.sqlite")
        self.specs = [spec("total", "sum"), spec("latest"), spec("count", "count")]

    def ingest(self, rows, source="sensor"):
        result = self.ledger.ingest_csv(csv_text(rows), source=source)
        self.assertIn(result["status"], ("published", "published_with_quarantine"))
        return result

    def report(self, mode="as_known", specs=None, **kwargs):
        return build_report(self.ledger, [request()], self.specs if specs is None else specs, mode=mode, **kwargs)

    def test_missing_entities_and_empty_snapshot_preserve_all_cells(self):
        reports = compare_modes(self.ledger, [request("z", "missing"), request("a")], self.specs)
        expected = {"count": 0, "latest": None, "total": 0}
        for mode in ("as_known", "event_time"):
            report = reports[mode]
            self.assertEqual([row["request_id"] for row in report["rows"]], ["a", "z"])
            self.assertEqual([row["values"] for row in report["rows"]], [expected, expected])
            self.assertEqual(report["manifest"]["batch_ids"], [])
        self.assertEqual(reports["changed_cells"], 0)
        self.assertEqual(reports["compared_cells"], 6)
        self.assertNotEqual(reports["as_known"]["run_id"], reports["event_time"]["run_id"])

    def test_late_arrival_changes_only_event_time_reconstruction(self):
        self.ingest([
            fact("early", 10),
            fact("late", 20, event="2026-01-01T11:30:00Z", known="2026-01-01T13:00:00Z"),
        ])
        result = compare_modes(self.ledger, [request()], self.specs)
        self.assertEqual(result["as_known"]["rows"][0]["values"], {"count": 1, "latest": 10, "total": 10})
        self.assertEqual(result["event_time"]["rows"][0]["values"], {"count": 2, "latest": 20, "total": 30})
        self.assertEqual(result["changed_cells"], 3)
        self.assertEqual({change["reason"] for change in result["changes"]}, {"late_arrival"})
        self.assertEqual({change["feature"] for change in result["changes"]}, {"count", "latest", "total"})
        self.assertEqual(result["as_known"]["manifest"]["batch_ids"], result["event_time"]["manifest"]["batch_ids"])

    def test_revision_priority_is_numeric_and_precedes_event_priority(self):
        self.ingest([
            fact("x", 9, revision=9, event="2026-01-01T11:30:00Z"),
            fact("x", 10, revision=10, event="2026-01-01T10:30:00Z", known="2026-01-01T10:00:00Z"),
            fact("x", 11, revision=11, known="2026-01-01T13:00:00Z"),
        ])
        compared = compare_modes(self.ledger, [request()], self.specs)
        known = compared["as_known"]
        self.assertEqual(known["rows"][0]["values"], {"count": 1, "latest": 10, "total": 10})
        self.assertEqual(compared["event_time"]["rows"][0]["values"], {"count": 1, "latest": 11, "total": 11})
        self.assertEqual({c["reason"] for c in compared["changes"]}, {"late_revision"})
        witness = explain_cell(self.ledger, known["run_id"], "q1", "latest")
        self.assertEqual({row["revision"]: row["status"] for row in witness["candidates"]}, {
            9: "superseded_revision", 10: "contributing", 11: "not_known_yet",
        })

    def test_count_reason_ignores_value_correction_when_late_arrival_changes_membership(self):
        self.ingest([
            fact("corrected", 10),
            fact("corrected", 9, revision=2, known="2026-01-01T13:00:00Z"),
            fact("late", 20, event="2026-01-01T10:00:00Z", known="2026-01-01T13:00:00Z"),
        ])
        result = compare_modes(self.ledger, [request()], self.specs)
        self.assertEqual(result["as_known"]["rows"][0]["values"], {"count": 1, "latest": 10, "total": 10})
        self.assertEqual(result["event_time"]["rows"][0]["values"], {"count": 2, "latest": 9, "total": 29})
        self.assertEqual({change["feature"]: change["reason"] for change in result["changes"]}, {
            "count": "late_arrival", "latest": "late_revision", "total": "late_revision",
        })

    def test_sum_reason_ignores_revision_with_unchanged_contribution(self):
        self.ingest([
            fact("corrected", 10),
            fact("corrected", 10, revision=2, known="2026-01-01T13:00:00Z"),
            fact("late", 3, event="2026-01-01T10:00:00Z", known="2026-01-01T13:00:00Z"),
        ])
        result = compare_modes(self.ledger, [request()], [spec("total", "sum")])
        self.assertEqual(result["changes"], [{
            "request_id": "q1", "feature": "total", "as_known": 10,
            "event_time": 13, "reason": "late_arrival",
        }])

    def test_sum_reason_ignores_zero_valued_retraction(self):
        self.ingest([
            fact("zero", 0),
            fact("zero", None, revision=2, known="2026-01-01T13:00:00Z", op="retract"),
            fact("stable", 5),
            fact("late", 4, known="2026-01-01T13:00:00Z"),
        ])
        result = compare_modes(self.ledger, [request()], [spec("total", "sum")])
        self.assertEqual(result["changes"], [{
            "request_id": "q1", "feature": "total", "as_known": 5,
            "event_time": 9, "reason": "late_arrival",
        }])

    def test_latest_reason_ignores_correction_shadowed_by_later_arrival(self):
        self.ingest([
            fact("former_winner", 10),
            fact("former_winner", 9, revision=2, known="2026-01-01T13:00:00Z"),
            fact("late", 20, event="2026-01-01T11:30:00Z", known="2026-01-01T13:00:00Z"),
        ])
        result = compare_modes(self.ledger, [request()], [spec()])
        self.assertEqual(result["changes"], [{
            "request_id": "q1", "feature": "latest", "as_known": 10,
            "event_time": 20, "reason": "late_arrival",
        }])

    def test_latest_reason_uses_fallback_for_redundant_late_changes(self):
        self.ingest([
            fact("former_winner", 10),
            fact("former_winner", 20, revision=2, known="2026-01-01T13:00:00Z"),
            fact("late", 20, event="2026-01-01T11:30:00Z", known="2026-01-01T13:00:00Z"),
        ])
        result = compare_modes(self.ledger, [request()], [spec()])
        self.assertEqual(result["changes"], [{
            "request_id": "q1", "feature": "latest", "as_known": 10,
            "event_time": 20, "reason": "availability_cutoff",
        }])

    def test_future_event_correction_does_not_resurrect_old_revision(self):
        self.ingest([
            fact("x", 4),
            fact("x", 8, revision=2, event="2026-01-01T13:00:00Z"),
        ])
        report = self.report()
        self.assertEqual(report["rows"][0]["values"], {"count": 0, "latest": None, "total": 0})
        witness = explain_cell(self.ledger, report["run_id"], "q1", "latest")
        self.assertEqual({row["revision"]: row["status"] for row in witness["candidates"]}, {1: "superseded_revision", 2: "future_event"})

    def test_expired_correction_does_not_resurrect_recent_revision(self):
        self.ingest([
            fact("x", 4),
            fact("x", 8, revision=2, event="2026-01-01T09:00:00Z"),
        ])
        report = self.report(specs=[spec(lookback=7200)])
        self.assertIsNone(report["rows"][0]["values"]["latest"])
        witness = explain_cell(self.ledger, report["run_id"], "q1", "latest")
        self.assertEqual({row["revision"]: row["status"] for row in witness["candidates"]}, {1: "superseded_revision", 2: "expired"})

    def test_late_retraction_explains_disappearing_values(self):
        self.ingest([
            fact("x", 10),
            fact("x", None, revision=2, known="2026-01-01T13:00:00Z", op="retract"),
        ])
        result = compare_modes(self.ledger, [request()], self.specs)
        self.assertEqual(result["as_known"]["rows"][0]["values"], {"count": 1, "latest": 10, "total": 10})
        self.assertEqual(result["event_time"]["rows"][0]["values"], {"count": 0, "latest": None, "total": 0})
        self.assertEqual({change["reason"] for change in result["changes"]}, {"late_retraction"})
        witness = explain_cell(self.ledger, result["event_time"]["run_id"], "q1", "latest")
        self.assertEqual(witness["contributor_count"], 0)
        self.assertEqual({row["revision"]: row["status"] for row in witness["candidates"]}, {1: "superseded_revision", 2: "retracted"})

    def test_window_lower_bound_is_exclusive_and_upper_bound_inclusive(self):
        self.ingest([
            fact("at_lower", 100, event="2026-01-01T10:00:00Z"),
            fact("after_lower", 2, event="2026-01-01T10:00:00.000001Z"),
            fact("at_upper", 7, event=DECISION, known=DECISION),
            fact("after_upper", 100, event="2026-01-01T12:00:00.000001Z"),
            fact("after_known", 100, event=DECISION, known="2026-01-01T12:00:00.000001Z"),
        ])
        specs = [spec("latest", lookback=7200), spec("sum", "sum", 7200), spec("count", "count", 7200)]
        report = self.report(specs=specs)
        self.assertEqual(report["rows"][0]["values"], {"count": 2, "latest": 7, "sum": 9})
        witness = explain_cell(self.ledger, report["run_id"], "q1", "latest")
        statuses = {row["record_id"]: row["status"] for row in witness["candidates"]}
        self.assertEqual(statuses, {"at_lower": "expired", "after_lower": "older_event", "at_upper": "contributing", "after_upper": "future_event", "after_known": "not_known_yet"})

    def test_distinct_sources_contribute_independently_and_break_latest_ties(self):
        self.ingest([fact("same_id", 40)], source="zeta")
        self.ingest([fact("same_id", 2)], source="alpha")
        report = self.report()
        self.assertEqual(report["rows"][0]["values"], {"count": 2, "latest": 2, "total": 42})
        witness = explain_cell(self.ledger, report["run_id"], "q1", "latest")
        self.assertEqual([row["source"] for row in witness["candidates"] if row["status"] == "contributing"], ["alpha"])

    def test_replay_and_witness_use_frozen_snapshot_after_backfill(self):
        self.ingest([fact("old", 10)])
        original = self.report()
        self.ingest([fact("backfill", 90, event="2026-01-01T11:45:00Z")])
        self.assertEqual(self.report()["rows"][0]["values"]["latest"], 90)
        replay = replay_run(self.ledger, original["run_id"])
        self.assertTrue(replay["matches"])
        self.assertTrue(replay["input_matches"])
        self.assertEqual(replay["original_hash"], replay["replayed_hash"])
        self.assertEqual(self.ledger.get_run(original["run_id"]), original)
        witness = explain_cell(self.ledger, original["run_id"], "q1", "latest")
        self.assertEqual(witness["value"], 10)
        self.assertEqual(witness["candidate_count"], 1)

    def test_evidence_pagination_does_not_limit_aggregate_contributors(self):
        self.ingest([fact(f"r{i:04}", 1) for i in range(301)])
        report = self.report()
        self.assertEqual(report["rows"][0]["values"]["total"], 301)
        first = explain_cell(self.ledger, report["run_id"], "q1", "total", limit=1)
        last = explain_cell(self.ledger, report["run_id"], "q1", "total", offset=200)
        empty = explain_cell(self.ledger, report["run_id"], "q1", "total", limit=0)
        for witness in (first, last, empty):
            self.assertEqual(witness["candidate_count"], 301)
            self.assertEqual(witness["contributor_count"], 301)
            self.assertEqual(len(witness["contributors"]), 301)
            self.assertEqual(witness["value"], 301)
            self.assertTrue(witness["truncated"])
        self.assertEqual(len(first["candidates"]), 1)
        self.assertEqual(len(last["candidates"]), 101)
        self.assertFalse(last["has_more"])
        self.assertEqual(empty["candidates"], [])

    def test_repeated_runs_return_original_receipt_and_canonical_identity(self):
        self.ingest([fact("x", 3)])
        first = self.report()
        second = build_report(self.ledger, [request(decision="2026-01-01T07:00:00-05:00")], list(reversed(self.specs)))
        self.assertEqual(first, second)
        self.assertEqual(first["manifest"]["requests"][0]["decision_at"], second["rows"][0]["decision_at"])

    def test_explicit_empty_and_unknown_snapshots(self):
        batch = self.ingest([fact("x", 2)])
        empty = self.report(batch_ids=[], persist=False)
        self.assertIsNone(empty["rows"][0]["values"]["latest"])
        for ids in (["not_a_batch"], [batch["batch_id"], batch["batch_id"]], "not_a_list"):
            with self.subTest(ids=ids), self.assertRaises(LedgerError):
                self.report(batch_ids=ids, persist=False)

    def test_enormous_positive_lookback_remains_semantically_unbounded(self):
        self.ingest([fact("ancient", 3, event="0001-01-01T00:00:00Z")])
        report = self.report(specs=[spec(lookback=10**30)])
        self.assertEqual(report["rows"][0]["values"]["latest"], 3)
        self.assertEqual(explain_cell(self.ledger, report["run_id"], "q1", "latest")["value"], 3)

    def test_query_contract_rejects_ambiguous_inputs(self):
        bad_requests = [[], [request(), request()], [{**request(), "unknown": 1}], [request(decision="2026-01-01T12:00:00")], [request()] * 501]
        for requests in bad_requests:
            with self.subTest(requests=requests[:2]), self.assertRaises(LedgerError):
                build_report(self.ledger, requests, self.specs)
        bad_specs = [[], [spec(), spec()], [{**spec(), "unknown": True}], [spec(lookback=True)], [spec(lookback=0)], [spec(lookback=0.5)], [spec(aggregation="avg")], [spec(name="x'; DROP TABLE facts;")], [spec()] * 13]
        for specs in bad_specs:
            with self.subTest(specs=specs[:2]), self.assertRaises(LedgerError):
                build_report(self.ledger, [request()], specs)
        with self.assertRaises(LedgerError):
            self.report(mode="latest_known")

    def test_replay_explicitly_rejects_engine_or_sql_version_drift(self):
        self.ingest([fact("x", 2)])
        run = self.report()
        for name, value in (("ENGINE_VERSION", "999.0.0"), ("_SQL_SHA256", "0" * 64)):
            with self.subTest(name=name), patch(f"knownthen.query.{name}", value):
                with self.assertRaises(LedgerError) as raised:
                    replay_run(self.ledger, run["run_id"])
                self.assertEqual(raised.exception.code, "replay_version_mismatch")
                self.assertEqual(raised.exception.status, 409)

    def test_witness_detects_tampered_saved_rows(self):
        self.ingest([fact("x", 2)])
        run = self.report()
        corrupted = copy.deepcopy(run)
        corrupted["rows"][0]["values"]["latest"] = 999
        with patch.object(self.ledger, "get_run", return_value=corrupted):
            with self.assertRaises(LedgerError) as raised:
                explain_cell(self.ledger, run["run_id"], "q1", "latest")
            self.assertEqual(raised.exception.code, "run_integrity_error")

    def test_missing_cell_and_invalid_pagination_are_explicit_errors(self):
        run = self.report()
        with self.assertRaises(LedgerError) as raised:
            explain_cell(self.ledger, run["run_id"], "missing", "latest")
        self.assertEqual(raised.exception.status, 404)
        for kwargs in ({"limit": 201}, {"limit": True}, {"offset": -1}):
            with self.subTest(kwargs=kwargs), self.assertRaises(LedgerError):
                explain_cell(self.ledger, run["run_id"], "q1", "latest", **kwargs)


if __name__ == "__main__":
    unittest.main()
