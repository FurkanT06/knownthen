#!/usr/bin/env python3
"""Reproduce a bounded synthetic workload and verify SQL against raw originals.

Run from the repository checkout; the independent reference lives in tests/oracle.py.
The oracle receives generated facts BEFORE ingestion, never facts read back from
the implementation under test. Only the standard library is required.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import random
import sqlite3
import statistics
import sys
import tempfile
import time

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from knownthen.contracts import CONTRACT_VERSION  # noqa: E402
from knownthen.query import ENGINE_VERSION, build_report, compare_modes, replay_run  # noqa: E402
from knownthen.store import Ledger  # noqa: E402
from tests.oracle import evaluate_rows  # noqa: E402


GENERATOR_VERSION = "1.0.0"
BASE = datetime(2026, 11, 23, 12, tzinfo=timezone.utc)
FIELDS = (
    "record_id", "entity_id", "feature", "revision", "event_at", "known_at", "value", "op"
)
MODES = ("as_known", "event_time")
SCENARIOS = (
    "on_time", "late_arrival", "late_correction", "late_retraction",
    "future_event_correction", "expired_event_correction",
    "out_of_order_revision_clocks", "boundary_revisions",
)


def iso(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def fingerprint(value) -> str:
    """Benchmark-side canonical hashing; no production serialization helper."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def generate_workload(records: int, request_count: int, seed: int):
    """Create exactly `records` physical revisions, not that many logical keys.

    Each pair of logical records shares a record_id across independent sources.
    Revisions stay within one entity/feature identity. The final history may be
    shortened to meet the exact requested physical-row count.
    """
    rng = random.Random(seed)
    entity_count = min(200, max(4, request_count // 2))
    facts, scenario_counts = [], Counter()
    logical_number = 0
    while len(facts) < records:
        scenario = logical_number % len(SCENARIOS)
        source = ("synthetic_a", "synthetic_b")[logical_number % 2]
        record_id = f"event-{logical_number // 2:07d}"
        entity_id = f"entity-{(logical_number // 2) % entity_count:04d}"
        event = BASE - timedelta(seconds=rng.randint(3600, 6 * 86400))
        known = event + timedelta(minutes=15)
        value = rng.randint(-1000, 10000)
        late = BASE + timedelta(hours=36, seconds=rng.randint(0, 3600))
        versions = [(event, known, value, "upsert")]
        if scenario == 1:
            versions = [(event, late, value, "upsert")]
        elif scenario == 2:
            versions.append((event, late, value + rng.randint(1, 900), "upsert"))
        elif scenario == 3:
            versions.append((event, late, None, "retract"))
        elif scenario == 4:
            versions.append((BASE + timedelta(days=3), late, value + 1, "upsert"))
        elif scenario == 5:
            versions.append((BASE - timedelta(days=10), late, value + 2, "upsert"))
        elif scenario == 6:
            versions.extend([
                (event - timedelta(hours=2), known - timedelta(minutes=10), value + 7, "upsert"),
                (event - timedelta(hours=1), late, value + 11, "upsert"),
            ])
        elif scenario == 7:
            versions = [
                (BASE - timedelta(days=7), BASE - timedelta(days=7) + timedelta(seconds=1), value, "upsert"),
                (BASE - timedelta(days=7) + timedelta(microseconds=1), BASE - timedelta(hours=1), value + 2, "upsert"),
                (BASE, BASE, value + 4, "upsert"),
            ]
        for revision, (event_at, known_at, amount, op) in enumerate(versions, 1):
            if len(facts) == records:
                break
            facts.append({
                "source": source, "record_id": record_id, "entity_id": entity_id,
                "feature": "signal", "revision": revision,
                "event_at": iso(event_at), "known_at": iso(known_at),
                "value": amount, "op": op,
            })
        scenario_counts[SCENARIOS[scenario]] += 1
        logical_number += 1
    # Deliberately deliver revisions out of order. Seed and Python version are
    # recorded because the artifact promises reproducible inputs, not timings.
    rng.shuffle(facts)
    requests = []
    decision_offsets = (-6, 0, 6, 24)
    for number in range(request_count):
        entity = f"entity-{number % entity_count:04d}"
        if number % 20 == 19:
            entity = f"unseen-{number % 3}"
        requests.append({
            "request_id": f"request-{number:04d}", "entity_id": entity,
            "decision_at": iso(BASE + timedelta(hours=decision_offsets[number % len(decision_offsets)])),
        })
    rng.shuffle(requests)
    specs = [
        {"name": "latest_signal", "feature": "signal", "aggregation": "latest", "lookback_seconds": None},
        {"name": "signal_sum_7d", "feature": "signal", "aggregation": "sum", "lookback_seconds": 604800},
        {"name": "signal_count_7d", "feature": "signal", "aggregation": "count", "lookback_seconds": 604800},
    ]
    return facts, requests, specs, dict(sorted(scenario_counts.items()))


def csv_batches(facts):
    grouped = defaultdict(list)
    for fact in facts:
        grouped[fact["source"]].append(fact)
    batches = []
    for source, source_facts in sorted(grouped.items()):
        stream = io.StringIO(newline="")
        writer = csv.DictWriter(stream, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        for fact in source_facts:
            writer.writerow({field: fact[field] for field in FIELDS})
        batches.append((source, stream.getvalue(), len(source_facts)))
    return batches


def require(condition: bool, message: str) -> None:
    # Keep verification enabled even under python -O.
    if not condition:
        raise RuntimeError(message)


def checked_rows(actual, expected, label: str) -> None:
    if actual == expected:
        return
    if len(actual) != len(expected):
        raise RuntimeError(f"{label}: SQL/oracle row count differs ({len(actual)} != {len(expected)}).")
    for sql_row, oracle_row in zip(actual, expected):
        if sql_row != oracle_row:
            raise RuntimeError(f"{label}: first SQL/oracle difference: {sql_row!r} != {oracle_row!r}")
    raise RuntimeError(f"{label}: SQL/oracle row ordering differs.")


def cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
            key, separator, value = line.partition(":")
            if separator and key.strip() in {"model name", "Hardware"}:
                return value.strip()
    except OSError:
        pass
    return platform.processor() or "unavailable"


def runtime_metadata():
    try:
        affinity_count = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        affinity_count = None
    clock = time.get_clock_info("perf_counter")
    return {
        "python_version": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "sqlite_version": sqlite3.sqlite_version,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_model": cpu_model(),
        "logical_cpu_count_reported": os.cpu_count(),
        "cpu_affinity_count": affinity_count,
        "clock": clock.implementation,
        "clock_resolution_seconds": clock.resolution,
        "single_process": True,
        "storage": "temporary file-backed SQLite database in this execution environment",
    }


def elapsed_summary(values):
    return {
        "trials_seconds": values,
        "median_seconds": statistics.median(values),
        "min_seconds": min(values),
        "max_seconds": max(values),
    }


def run_benchmark(records: int, request_count: int, trials: int, seed: int):
    started_at = iso(datetime.now(timezone.utc))
    started = time.perf_counter()
    facts, requests, specs, scenario_counts = generate_workload(records, request_count, seed)
    batches = csv_batches(facts)
    generation_seconds = time.perf_counter() - started
    require(len(facts) == records, "Generator did not produce the requested physical row count.")
    for source, text, count in batches:
        require(count <= 50000 and len(text.encode("utf-8")) <= 8 * 1024 * 1024, f"{source}: generated CSV exceeds ingestion caps.")

    expected, oracle_seconds = {}, {}
    for mode in MODES:
        started = time.perf_counter()
        expected[mode] = evaluate_rows(facts, requests, specs, mode)
        oracle_seconds[mode] = time.perf_counter() - started

    with tempfile.TemporaryDirectory(prefix="knownthen-benchmark-") as directory:
        started = time.perf_counter()
        ledger = Ledger(Path(directory) / "ledger.sqlite3")
        initialization_seconds = time.perf_counter() - started
        ingest_results = []
        started = time.perf_counter()
        for source, text, _ in batches:
            ingest_results.append(ledger.ingest_csv(text, source=source, policy="strict"))
        ingestion_seconds = time.perf_counter() - started
        require(all(batch["status"] == "published" for batch in ingest_results), "Valid synthetic data was not fully published.")
        require(sum(batch["accepted_rows"] for batch in ingest_results) == records, "Ingestion accepted-row count does not match raw originals.")
        require(all(batch["quarantined_rows"] == batch["duplicate_rows"] == 0 for batch in ingest_results), "Synthetic input unexpectedly produced duplicates or quarantine.")
        require(ledger.metadata()["facts"] == records, "Stored fact count does not match raw original count.")
        batch_ids = sorted(batch["batch_id"] for batch in ingest_results)
        with ledger.connect() as conn:
            sqlite_settings = {
                "journal_mode": conn.execute("PRAGMA journal_mode").fetchone()[0],
                "synchronous": conn.execute("PRAGMA synchronous").fetchone()[0],
            }

        timings = {mode: [] for mode in MODES}
        warmups, last_reports = {}, {}
        for mode in MODES:
            started = time.perf_counter()
            report = build_report(ledger, requests, specs, mode=mode, batch_ids=batch_ids, persist=False)
            warmups[mode] = time.perf_counter() - started
            checked_rows(report["rows"], expected[mode], f"{mode} warmup")
            last_reports[mode] = report
        for trial in range(trials):
            for mode in (MODES if trial % 2 == 0 else tuple(reversed(MODES))):
                started = time.perf_counter()
                report = build_report(ledger, requests, specs, mode=mode, batch_ids=batch_ids, persist=False)
                timings[mode].append(time.perf_counter() - started)
                checked_rows(report["rows"], expected[mode], f"{mode} trial {trial + 1}")
                require(report["run_id"] == last_reports[mode]["run_id"], f"{mode}: repeated computation changed semantic run identity.")
                last_reports[mode] = report

        started = time.perf_counter()
        comparison = compare_modes(ledger, requests, specs, batch_ids=batch_ids)
        comparison_seconds = time.perf_counter() - started
        original_changes = sum(
            known_row["values"][spec["name"]] != event_row["values"][spec["name"]]
            for known_row, event_row in zip(expected["as_known"], expected["event_time"])
            for spec in specs
        )
        require(comparison["changed_cells"] == original_changes, "Comparison changed-cell count differs from the original-input oracle.")
        require(comparison["compared_cells"] == request_count * len(specs), "Comparison did not preserve all request/spec cells.")
        replays, replay_seconds = {}, {}
        for mode in MODES:
            persisted = comparison[mode]
            checked_rows(persisted["rows"], expected[mode], f"{mode} persisted comparison")
            require(persisted["run_id"] == last_reports[mode]["run_id"], f"{mode}: persisted run identity differs from measured report.")
            require(persisted["manifest"]["output_sha256"] == fingerprint(expected[mode]), f"{mode}: output hash differs from the independent oracle rows.")
            started = time.perf_counter()
            replays[mode] = replay_run(ledger, persisted["run_id"])
            replay_seconds[mode] = time.perf_counter() - started
            require(replays[mode]["matches"] and replays[mode]["input_matches"], f"{mode}: frozen snapshot replay failed.")
        metadata = ledger.metadata()

    observed_entities = {fact["entity_id"] for fact in facts}
    changed_by_feature = Counter(change["feature"] for change in comparison["changes"])
    reason_counts = Counter(change["reason"] for change in comparison["changes"])
    return {
        "benchmark_version": "1.0.0",
        "generated_at_utc": started_at,
        "synthetic": True,
        "generator_version": GENERATOR_VERSION,
        "parameters": {"records": records, "requests": request_count, "trials": trials, "seed": seed, "warmups_per_mode": 1},
        "versions": {"engine": ENGINE_VERSION, "contract": CONTRACT_VERSION},
        "runtime": {**runtime_metadata(), "sqlite_settings": sqlite_settings},
        "workload": {
            "physical_revision_rows": len(facts),
            "logical_records": len({(fact["source"], fact["record_id"]) for fact in facts}),
            "entities_with_facts": len(observed_entities),
            "sources": len(batches),
            "revision_rows_above_one": sum(fact["revision"] > 1 for fact in facts),
            "retraction_rows": sum(fact["op"] == "retract" for fact in facts),
            "known_after_base_decision_rows": sum(fact["known_at"] > iso(BASE) for fact in facts),
            "event_after_base_decision_rows": sum(fact["event_at"] > iso(BASE) for fact in facts),
            "base_decision_at": iso(BASE),
            "requests": len(requests),
            "missing_entity_requests": sum(request["entity_id"] not in observed_entities for request in requests),
            "feature_specs": specs,
            "logical_record_scenarios": scenario_counts,
            "input_order": "seeded shuffled revision rows and requests",
            "raw_originals_sha256": fingerprint(facts),
            "raw_requests_sha256": fingerprint(requests),
            "source_csvs": [{
                "source": source, "rows": count, "bytes": len(text.encode("utf-8")),
                "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
            } for source, text, count in batches],
        },
        "timings": {
            "unit": "seconds",
            "generation_and_serialization_seconds": generation_seconds,
            "database_initialization_seconds": initialization_seconds,
            "ingestion_seconds": ingestion_seconds,
            "warmup_seconds": warmups,
            "modes": {mode: elapsed_summary(timings[mode]) for mode in MODES},
            "oracle_evaluation_seconds": oracle_seconds,
            "oracle_evaluation_total_seconds": sum(oracle_seconds.values()),
            "comparison_with_persistence_seconds": comparison_seconds,
            "replay_seconds": replay_seconds,
            "query_scope": "build_report(persist=False): validation, connection, read transaction, snapshot loading and hashing, SQL, output hashing and manifest; excludes ingestion, persistence, oracle and HTTP/UI",
            "trial_order": "as_known then event_time on odd trials; reversed on even trials",
            "cache_conditions": "one warmup per mode; database and operating-system cache not flushed; each report opens a new connection",
        },
        "verification": {
            "oracle": "tests.oracle.evaluate_rows",
            "oracle_input": "original generated fact dictionaries before ingestion; no ledger.rows() data",
            "all_warmup_and_measured_reports_match_oracle": True,
            "warmup_and_measured_reports_checked": 2 * (trials + 1),
            "persisted_comparison_reports_match_oracle": True,
            "row_count_each_mode": len(expected["as_known"]),
            "cell_count_each_mode": request_count * len(specs),
            "cells_checked_per_mode_pair": 2 * request_count * len(specs),
            "compared_cells": comparison["compared_cells"],
            "changed_cells": comparison["changed_cells"],
            "changed_cells_by_feature": dict(sorted(changed_by_feature.items())),
            "change_reason_counts": dict(sorted(reason_counts.items())),
            "ledger_counts_after_persistence": metadata,
            "replay": replays,
        },
        "hashes": {
            "input_sha256": comparison["as_known"]["manifest"]["input_sha256"],
            "sql_sha256": comparison["as_known"]["manifest"]["sql_sha256"],
            "batch_ids": batch_ids,
            "modes": {mode: {
                "run_id": comparison[mode]["run_id"],
                "request_sha256": comparison[mode]["manifest"]["request_sha256"],
                "output_sha256": comparison[mode]["manifest"]["output_sha256"],
                "oracle_output_sha256": fingerprint(expected[mode]),
            } for mode in MODES},
        },
        "caveats": [
            "All histories and requests are synthetic; changed cells measure disagreement between two reconstruction policies, not model accuracy or business impact.",
            "known_at is a trusted source declaration, not certified ingestion time or proof that a real serving system possessed a record.",
            "This is one single-process local SQLite workload with warm caches, not a throughput, concurrency, production-capacity or distributed-system benchmark.",
            "Query timings include full snapshot hashing and manifest creation; they are not SQL-only latency. Oracle timing is reference verification work, not a comparable optimized baseline.",
            "Input hashes, semantic results and run identity are reproducible for the recorded generator/runtime versions; elapsed times depend on environment and load.",
        ],
    }


def markdown_report(result):
    params, workload = result["parameters"], result["workload"]
    timings, checks, runtime = result["timings"], result["verification"], result["runtime"]
    lines = [
        "# KnownThen reproducible synthetic benchmark", "",
        f"Measured on {result['generated_at_utc']}. This file and `benchmark.json` are generated by `scripts/benchmark.py`; the timings below are observed measurements.", "",
        "## Workload and checks", "",
        f"The deterministic workload contains **{workload['physical_revision_rows']:,} physical revision rows**, **{workload['logical_records']:,} logical records**, {workload['entities_with_facts']:,} populated entities and {workload['sources']} independent sources. Its {workload['requests']:,} requests include {workload['missing_entity_requests']} requests for missing entities. Three specs compute latest, seven-day sum and seven-day count.", "",
        f"Histories include {workload['revision_rows_above_one']:,} revision rows above revision 1, {workload['retraction_rows']:,} retractions, late arrivals/corrections, corrections moving events into the future or outside the lookback window, out-of-order revision clocks, and exact-boundary cases. The seed is `{params['seed']}`; `--records` counts physical revision rows.", "",
        f"The independent loop-based `tests.oracle.evaluate_rows` consumes the **original generated dictionaries before ingestion**. It does not read facts back from the ledger. Both modes matched exactly: **{checks['row_count_each_mode']:,} rows and {checks['cell_count_each_mode']:,} cells per mode**. All {checks['warmup_and_measured_reports_checked']} warmup/measured reports and both separately persisted comparison reports matched the oracle. Both persisted snapshots replayed with matching input and output hashes.", "",
        f"The comparison found **{checks['changed_cells']:,} changed cells out of {checks['compared_cells']:,} corresponding request/spec cells**. These are differences between source-knowledge-aware and event-time-only reconstruction; they are not an accuracy or business-impact measurement.", "",
        "| Feature | Changed cells |", "| --- | ---: |",
    ]
    for spec in workload["feature_specs"]:
        lines.append(f"| `{spec['name']}` | {checks['changed_cells_by_feature'].get(spec['name'], 0):,} |")
    lines.extend([
        "", "## Measured timings", "",
        f"One warmup per mode precedes {params['trials']} measured trials. Mode order alternates between trials. The database and operating-system caches are not flushed; each report opens a new SQLite connection.", "",
        "| Measured operation | Median | Minimum | Maximum |",
        "| --- | ---: | ---: | ---: |",
    ])
    for mode in MODES:
        summary = timings["modes"][mode]
        lines.append(f"| `{mode}` report | {summary['median_seconds'] * 1000:.3f} ms | {summary['min_seconds'] * 1000:.3f} ms | {summary['max_seconds'] * 1000:.3f} ms |")
    lines.extend([
        "",
        f"Fresh-database ingestion took **{timings['ingestion_seconds']:.6f} s** across both source batches. Database initialization ({timings['database_initialization_seconds']:.6f} s) and data generation/serialization ({timings['generation_and_serialization_seconds']:.6f} s) are recorded separately. The two independent oracle evaluations took **{timings['oracle_evaluation_total_seconds']:.6f} s** in total.", "",
        "A timed report includes input validation, connection/read transaction, loading and hashing the frozen input snapshot, SQL reconstruction, output hashing and manifest creation. It excludes ingestion, persistence, oracle evaluation and HTTP/UI work. A separate comparison persists both reports and verifies replay; its elapsed time and every individual trial are in `benchmark.json`. No speedup relative to the reference evaluator is claimed.", "",
        "## Environment", "",
        f"- Python: {runtime['python_implementation']} {runtime['python_version']}",
        f"- SQLite: {runtime['sqlite_version']}; journal mode `{runtime['sqlite_settings']['journal_mode']}`, synchronous setting `{runtime['sqlite_settings']['synchronous']}` (FULL)",
        f"- Platform: `{runtime['platform']}`; machine `{runtime['machine']}`",
        f"- CPU: {runtime['cpu_model']}; {runtime['logical_cpu_count_reported']} logical CPUs reported; affinity exposes {runtime['cpu_affinity_count']}",
        "- Execution: one Python process and a temporary file-backed database in this environment", "",
        "## Reproduce", "",
        "From the KnownThen repository directory with Python 3.11 or newer:", "",
        "```bash",
        f"python scripts/benchmark.py --records {params['records']} --requests {params['requests']} --trials {params['trials']} --seed {params['seed']} --output docs/benchmark.json",
        "```", "",
        "The script regenerates the original input, verifies both modes, fails with a nonzero exit on any mismatch, and writes JSON plus a Markdown sibling. A smaller CI smoke run is:", "",
        "```bash",
        "python scripts/benchmark.py --records 256 --requests 16 --trials 1 --seed 7 --output /tmp/knownthen-benchmark.json",
        "```", "",
        "`--records` accepts 40–50,000 physical rows, `--requests` accepts 1–500, and `--trials` accepts 1–9. The two CSV batches remain within the service's per-ingestion row and byte caps. Reference code is included in the checkout's `tests/oracle.py`; the benchmark does not require FastAPI, pandas or a model framework.", "",
        "## Recorded fingerprints", "",
        "| Artifact | SHA-256 |", "| --- | --- |",
        f"| Original generated fact dictionaries | `{workload['raw_originals_sha256']}` |",
        f"| Frozen canonical ledger input | `{result['hashes']['input_sha256']}` |",
        f"| SQL source | `{result['hashes']['sql_sha256']}` |",
    ])
    for mode in MODES:
        lines.append(f"| `{mode}` semantic output; also matched independent oracle | `{result['hashes']['modes'][mode]['output_sha256']}` |")
    lines.extend(["", "## Limits", ""])
    lines.extend(f"- {caveat}" for caveat in result["caveats"])
    return "\n".join(lines) + "\n"


def bounded_int(name: str, minimum: int, maximum: int):
    def convert(value: str):
        try:
            number = int(value)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f"{name} must be an integer.") from exc
        if not minimum <= number <= maximum:
            raise argparse.ArgumentTypeError(f"{name} must be between {minimum} and {maximum}.")
        return number
    return convert


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--records", type=bounded_int("records", 40, 50000), default=12000, help="physical revision rows (default: 12000)")
    parser.add_argument("--requests", type=bounded_int("requests", 1, 500), default=200, help="historical requests (default: 200)")
    parser.add_argument("--trials", type=bounded_int("trials", 1, 9), default=3, help="measured trials per mode after one warmup (default: 3)")
    parser.add_argument("--seed", type=bounded_int("seed", 0, 4294967295), default=20261130, help="deterministic generator seed")
    parser.add_argument("--output", type=Path, default=PROJECT_ROOT / "docs" / "benchmark.json", help="JSON destination; a Markdown sibling is also written")
    args = parser.parse_args(argv)
    if args.output.suffix.lower() != ".json":
        parser.error("--output must end in .json so its Markdown sibling has a separate path.")
    result = run_benchmark(args.records, args.requests, args.trials, args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    args.output.with_suffix(".md").write_text(markdown_report(result), encoding="utf-8")
    summary = {
        "json": str(args.output), "markdown": str(args.output.with_suffix(".md")),
        "records": result["workload"]["physical_revision_rows"],
        "cells_per_mode": result["verification"]["cell_count_each_mode"],
        "changed_cells": result["verification"]["changed_cells"],
        "oracle_matches": True, "both_replays_match": True,
        "median_seconds": {mode: result["timings"]["modes"][mode]["median_seconds"] for mode in MODES},
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
