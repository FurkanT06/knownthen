"""Bounded, deterministic differential and metamorphic tests for KnownThen."""

from __future__ import annotations

import csv
import io
import random
import tempfile
import unittest
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from knownthen.query import build_report, compare_modes, replay_run
from knownthen.store import Ledger
from tests.oracle import evaluate_rows


_FIELDS = [
    "record_id", "entity_id", "feature", "revision", "event_at", "known_at", "value", "op"
]
_BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _at(seconds: int = 0, microseconds: int = 0) -> str:
    return (_BASE + timedelta(seconds=seconds, microseconds=microseconds)).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")


def _fact(
    record_id: str,
    value: int | None,
    *,
    source: str = "alpha",
    entity: str = "e0",
    feature: str = "load",
    revision: int = 1,
    event: int = 0,
    known: int = 0,
    event_microseconds: int = 0,
    known_microseconds: int = 0,
    retract: bool = False,
) -> dict:
    return {
        "source": source,
        "record_id": record_id,
        "entity_id": entity,
        "feature": feature,
        "revision": revision,
        "event_at": _at(event, event_microseconds),
        "known_at": _at(known, known_microseconds),
        "value": None if retract else value,
        "op": "retract" if retract else "upsert",
    }


def _csv(facts: list[dict]) -> str:
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=_FIELDS, lineterminator="\n")
    writer.writeheader()
    for fact in facts:
        writer.writerow({field: fact[field] for field in _FIELDS})
    return stream.getvalue()


def _requests(*entities: str, decision: int = 120) -> list[dict]:
    return [
        {"request_id": f"rq_{entity}", "entity_id": entity, "decision_at": _at(decision)}
        for entity in entities
    ]


def _three_specs(feature: str = "load", lookback: int | None = None) -> list[dict]:
    return [
        {
            "name": aggregation,
            "feature": feature,
            "aggregation": aggregation,
            "lookback_seconds": lookback,
        }
        for aggregation in ("latest", "sum", "count")
    ]


def _generated_case(seed: int) -> tuple[list[dict], list[dict], list[dict]]:
    """Small valid histories; no production parser or query logic is reused."""
    rng = random.Random(seed)
    facts = []
    features = ("load", "latency", "errors")
    for source in ("alpha", "beta"):
        for entity_number in range(4):
            for record_number in range(4):
                # The same record IDs deliberately occur in different sources.
                record_id = f"r_{entity_number}_{record_number}"
                feature = features[record_number % len(features)]
                for revision in range(1, rng.randint(1, 4) + 1):
                    retract = rng.random() < 0.24
                    facts.append(
                        _fact(
                            record_id,
                            None if retract else rng.randint(-25, 50),
                            source=source,
                            entity=f"e{entity_number}",
                            feature=feature,
                            revision=revision,
                            event=rng.randint(-120, 180),
                            known=rng.randint(-90, 210),
                            event_microseconds=rng.choice((0, 1, 999_999)),
                            known_microseconds=rng.choice((0, 1, 999_999)),
                            retract=retract,
                        )
                    )
    rng.shuffle(facts)
    requests = [
        {
            "request_id": f"rq_{entity}_{decision}",
            "entity_id": entity,
            "decision_at": _at(decision),
        }
        for entity in ("e0", "e1", "e3", "never_seen")
        for decision in (0, 30, 90, 150)
    ]
    # The same instant expressed in another timezone must canonicalize exactly.
    requests[0]["decision_at"] = "2026-01-01T05:30:00.000000+05:30"
    specs = [
        {"name": "load_latest", "feature": "load", "aggregation": "latest", "lookback_seconds": None},
        {"name": "load_latest_30s", "feature": "load", "aggregation": "latest", "lookback_seconds": 30},
        {"name": "load_sum_45s", "feature": "load", "aggregation": "sum", "lookback_seconds": 45},
        {"name": "latency_sum", "feature": "latency", "aggregation": "sum", "lookback_seconds": None},
        {"name": "errors_count", "feature": "errors", "aggregation": "count", "lookback_seconds": None},
        {"name": "errors_count_90s", "feature": "errors", "aggregation": "count", "lookback_seconds": 90},
        {"name": "missing_latest", "feature": "never_observed", "aggregation": "latest", "lookback_seconds": None},
        {"name": "missing_sum", "feature": "never_observed", "aggregation": "sum", "lookback_seconds": None},
        {"name": "missing_count", "feature": "never_observed", "aggregation": "count", "lookback_seconds": None},
    ]
    rng.shuffle(requests)
    rng.shuffle(specs)
    return facts, requests, specs


class QueryPropertyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory(prefix="knownthen-properties-")
        self.addCleanup(self.directory.cleanup)
        self.counter = 0

    def new_ledger(self) -> Ledger:
        self.counter += 1
        return Ledger(Path(self.directory.name) / f"ledger-{self.counter}.sqlite3")

    def ingest(self, ledger: Ledger, facts: list[dict], chunk_size: int | None = None) -> list[dict]:
        grouped: dict[str, list[dict]] = defaultdict(list)
        for fact in facts:
            grouped[fact["source"]].append(fact)
        batches = []
        for source, source_facts in sorted(grouped.items()):
            size = chunk_size or len(source_facts)
            for start in range(0, len(source_facts), size):
                result = ledger.ingest_csv(_csv(source_facts[start : start + size]), source=source)
                self.assertEqual(result["status"], "published", result)
                self.assertEqual(result["quarantined_rows"], 0, result)
                batches.append(result)
        return batches

    def assert_matches(self, ledger: Ledger, facts: list[dict], requests: list[dict], specs: list[dict], mode: str) -> dict:
        report = build_report(ledger, requests, specs, mode=mode, persist=False)
        self.assertEqual(report["rows"], evaluate_rows(facts, requests, specs, mode))
        return report

    def test_seeded_histories_match_independent_oracle_in_both_modes(self) -> None:
        for seed in range(16):
            with self.subTest(seed=seed):
                facts, requests, specs = _generated_case(seed)
                ledger = self.new_ledger()
                self.ingest(ledger, facts, chunk_size=13)
                self.assertEqual(len(ledger.rows()), len(facts))
                for mode in ("as_known", "event_time"):
                    with self.subTest(mode=mode):
                        self.assert_matches(ledger, facts, requests, specs, mode)

    def test_reordering_and_partitioning_do_not_change_final_results(self) -> None:
        facts, requests, specs = _generated_case(8103)
        shuffled = list(facts)
        random.Random(451).shuffle(shuffled)
        first, second = self.new_ledger(), self.new_ledger()
        self.ingest(first, facts)
        self.ingest(second, shuffled, chunk_size=7)
        for mode in ("as_known", "event_time"):
            left = self.assert_matches(first, facts, requests, specs, mode)
            right = self.assert_matches(second, facts, requests, specs, mode)
            self.assertEqual(left["rows"], right["rows"])
            self.assertEqual(left["manifest"]["input_sha256"], right["manifest"]["input_sha256"])
            self.assertEqual(left["manifest"]["output_sha256"], right["manifest"]["output_sha256"])
            # Batch IDs and therefore run IDs are allowed to differ.

    def test_reimport_is_idempotent_and_reopen_preserves_results(self) -> None:
        facts, requests, specs = _generated_case(47)
        path = Path(self.directory.name) / "reopened.sqlite3"
        ledger = Ledger(path)
        first_batches = self.ingest(ledger, facts)
        before = self.assert_matches(ledger, facts, requests, specs, "as_known")
        second_batches = self.ingest(ledger, facts)
        self.assertEqual(
            [batch["batch_id"] for batch in first_batches],
            [batch["batch_id"] for batch in second_batches],
        )
        self.assertEqual(len(ledger.rows()), len(facts))
        # Different bytes, but identical canonical versions, are also harmless.
        self.ingest(ledger, list(reversed(facts)))
        reopened = Ledger(path)
        after = self.assert_matches(reopened, facts, requests, specs, "as_known")
        self.assertEqual(len(reopened.rows()), len(facts))
        self.assertEqual(before["rows"], after["rows"])
        self.assertEqual(before["manifest"]["input_sha256"], after["manifest"]["input_sha256"])
        self.assertEqual(before["manifest"]["output_sha256"], after["manifest"]["output_sha256"])

    def test_known_cutoff_is_inclusive_and_ttl_lower_boundary_exclusive(self) -> None:
        facts = [
            _fact("lower_boundary", 2, event=60, known=120),
            _fact("inside_boundary", 3, event=60, event_microseconds=1, known=120),
            _fact("at_decision", 5, event=120, known=120),
            _fact("future_event", 7, event=120, event_microseconds=1, known=120),
            _fact("not_known", 11, event=110, known=120, known_microseconds=1),
        ]
        ledger = self.new_ledger()
        self.ingest(ledger, facts)
        requests, specs = _requests("e0", "unknown"), _three_specs(lookback=60)
        known = self.assert_matches(ledger, facts, requests, specs, "as_known")
        events = self.assert_matches(ledger, facts, requests, specs, "event_time")
        self.assertEqual(known["rows"][0]["values"], {"count": 2, "latest": 5, "sum": 8})
        self.assertEqual(events["rows"][0]["values"], {"count": 3, "latest": 5, "sum": 19})
        self.assertEqual(known["rows"][1]["values"], {"count": 0, "latest": None, "sum": 0})

    def test_revision_resolution_precedes_tombstone_event_and_window_checks(self) -> None:
        facts = [
            _fact("moved_future", 10, event=110, known=20),
            _fact("moved_future", 20, revision=2, event=121, known=119),
            _fact("moved_expired", 30, event=115, known=20),
            _fact("moved_expired", 40, revision=2, event=59, known=119),
            _fact("late_retraction", 50, event=119, known=20),
            _fact("late_retraction", None, revision=2, event=119, known=121, retract=True),
            _fact("revision_beats_known_time", 70, event=118, known=119),
            _fact("revision_beats_known_time", 80, revision=2, event=118, known=110),
        ]
        ledger = self.new_ledger()
        self.ingest(ledger, list(reversed(facts)), chunk_size=3)
        requests, specs = _requests("e0"), _three_specs(lookback=60)
        known = self.assert_matches(ledger, facts, requests, specs, "as_known")
        events = self.assert_matches(ledger, facts, requests, specs, "event_time")
        self.assertEqual(known["rows"][0]["values"], {"count": 2, "latest": 50, "sum": 130})
        self.assertEqual(events["rows"][0]["values"], {"count": 1, "latest": 80, "sum": 80})

    def test_distinct_sources_and_each_reachable_latest_tie_break(self) -> None:
        facts = [
            _fact("shared", 3, feature="source_tie", source="alpha", event=100, known=100),
            _fact("shared", 4, feature="source_tie", source="beta", event=100, known=100),
            _fact("a_record", 5, feature="record_tie", event=100, known=100),
            _fact("z_record", 6, feature="record_tie", event=100, known=100),
            _fact("rev_low", 7, feature="revision_tie", event=100, known=100),
            _fact("rev_high", 8, feature="revision_tie", source="beta", revision=2, event=100, known=100),
            _fact("known_old", 9, feature="known_tie", event=100, known=118),
            _fact("known_new", 10, feature="known_tie", source="beta", event=100, known=119),
            _fact("event_old", 11, feature="event_tie", event=118, known=120),
            _fact("event_new", 12, feature="event_tie", source="beta", event=119, known=117),
        ]
        specs = [
            {"name": feature, "feature": feature, "aggregation": "latest", "lookback_seconds": None}
            for feature in ("source_tie", "record_tie", "revision_tie", "known_tie", "event_tie")
        ] + [
            {"name": "source_sum", "feature": "source_tie", "aggregation": "sum", "lookback_seconds": None},
            {"name": "source_count", "feature": "source_tie", "aggregation": "count", "lookback_seconds": None},
        ]
        ledger = self.new_ledger()
        self.ingest(ledger, list(reversed(facts)))
        expected = {
            "source_tie": 3, "record_tie": 5, "revision_tie": 8,
            "known_tie": 10, "event_tie": 12, "source_sum": 7, "source_count": 2,
        }
        for mode in ("as_known", "event_time"):
            report = self.assert_matches(ledger, facts, _requests("e0"), specs, mode)
            self.assertEqual(report["rows"][0]["values"], expected)

    def test_future_known_arrivals_preserve_historical_values_and_frozen_replay(self) -> None:
        original = [
            _fact("r1", 2, event=110, known=119),
            _fact("r2", 3, event=100, known=120),
        ]
        additions = [
            _fact("r1", 20, revision=2, event=115, known=121),
            _fact("r2", None, revision=2, event=100, known=121, retract=True),
            _fact("r3", 40, event=119, known=122),
        ]
        ledger = self.new_ledger()
        self.ingest(ledger, original)
        requests, specs = _requests("e0", "unknown"), _three_specs()
        saved = build_report(ledger, requests, specs, mode="as_known", persist=True)
        stored_before = ledger.get_run(saved["run_id"])
        self.ingest(ledger, additions)
        current = self.assert_matches(ledger, original + additions, requests, specs, "as_known")
        event_time = self.assert_matches(ledger, original + additions, requests, specs, "event_time")
        self.assertEqual(saved["rows"], current["rows"])
        self.assertEqual(saved["manifest"]["output_sha256"], current["manifest"]["output_sha256"])
        self.assertEqual(event_time["rows"][0]["values"], {"count": 2, "latest": 40, "sum": 60})
        replayed = replay_run(ledger, saved["run_id"])
        self.assertTrue(replayed["matches"], replayed)
        self.assertEqual(replayed["original_hash"], replayed["replayed_hash"])
        self.assertEqual(ledger.get_run(saved["run_id"]), stored_before)

    def test_frozen_snapshot_excludes_later_ingestion_with_backdated_known_time(self) -> None:
        original = [_fact("original", 2, event=110, known=119)]
        additions = [_fact("later_received", 7, event=115, known=119)]
        ledger = self.new_ledger()
        self.ingest(ledger, original)
        requests, specs = _requests("e0"), _three_specs()
        saved = build_report(ledger, requests, specs, persist=True)
        self.ingest(ledger, additions)
        current = self.assert_matches(ledger, original + additions, requests, specs, "as_known")
        self.assertEqual(saved["rows"][0]["values"]["sum"], 2)
        self.assertEqual(current["rows"][0]["values"]["sum"], 9)
        self.assertTrue(replay_run(ledger, saved["run_id"])["matches"])
        frozen = build_report(
            ledger, requests, specs,
            batch_ids=saved["manifest"]["batch_ids"], persist=False,
        )
        self.assertEqual(frozen["rows"], saved["rows"])

    def test_empty_ledger_and_all_missing_entities_preserve_all_requests(self) -> None:
        ledger = self.new_ledger()
        requests, specs = _requests("unknown_a", "unknown_b"), _three_specs()
        for mode in ("as_known", "event_time"):
            report = self.assert_matches(ledger, [], requests, specs, mode)
            self.assertEqual(len(report["rows"]), len(requests))
            self.assertEqual(report["request_count"], len(requests))
            self.assertEqual(report["feature_count"], len(specs))
            for row in report["rows"]:
                self.assertEqual(row["values"], {"count": 0, "latest": None, "sum": 0})

    def test_request_and_spec_permutations_preserve_manifest_and_run_identity(self) -> None:
        facts, requests, specs = _generated_case(93)
        ledger = self.new_ledger()
        self.ingest(ledger, facts)
        for mode in ("as_known", "event_time"):
            first = self.assert_matches(ledger, facts, requests, specs, mode)
            second = build_report(
                ledger, list(reversed(requests)), list(reversed(specs)), mode=mode, persist=False
            )
            self.assertEqual(first["rows"], second["rows"])
            self.assertEqual(first["manifest"], second["manifest"])
            self.assertEqual(first["run_id"], second["run_id"])

    def test_comparison_counts_only_actual_value_changes(self) -> None:
        facts, requests, specs = _generated_case(603)
        ledger = self.new_ledger()
        self.ingest(ledger, facts)
        comparison = compare_modes(ledger, requests, specs)
        known = evaluate_rows(facts, requests, specs, "as_known")
        events = evaluate_rows(facts, requests, specs, "event_time")
        self.assertEqual(comparison["as_known"]["rows"], known)
        self.assertEqual(comparison["event_time"]["rows"], events)
        self.assertEqual(
            comparison["as_known"]["manifest"]["batch_ids"],
            comparison["event_time"]["manifest"]["batch_ids"],
        )
        expected = set()
        for known_row, event_row in zip(known, events):
            self.assertEqual(known_row["request_id"], event_row["request_id"])
            for feature, value in known_row["values"].items():
                other_value = event_row["values"][feature]
                if value != other_value:
                    expected.add((known_row["request_id"], feature, value, other_value))
        actual = {
            (change["request_id"], change["feature"], change["as_known"], change["event_time"])
            for change in comparison["changes"]
        }
        self.assertEqual(actual, expected)
        self.assertEqual(len(comparison["changes"]), len(expected))
        self.assertEqual(comparison["changed_cells"], len(expected))
        self.assertEqual(comparison["compared_cells"], len(requests) * len(specs))
        for change in comparison["changes"]:
            self.assertIn(change["reason"], {"late_arrival", "late_revision", "late_retraction", "availability_cutoff"})


if __name__ == "__main__":
    unittest.main()
