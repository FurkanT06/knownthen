"""Small, explicitly synthetic history; no company or personal data."""

import csv
import io
from pathlib import Path
from tempfile import TemporaryDirectory

HEADERS = ["record_id", "entity_id", "feature", "revision", "event_at", "known_at", "value", "op"]


def make_demo():
    rows = [
        ["sale-01", "guest-001", "spend_cents", 1, "2026-11-23T09:00:00Z", "2026-11-23T09:05:00Z", 12000, "upsert"],
        ["sale-01", "guest-001", "spend_cents", 2, "2026-11-23T09:00:00Z", "2026-11-24T10:00:00Z", 9500, "upsert"],
        ["sale-02", "guest-001", "spend_cents", 1, "2026-11-22T10:00:00Z", "2026-11-24T11:00:00Z", 6000, "upsert"],
        ["sale-03", "guest-002", "spend_cents", 1, "2026-11-23T08:00:00Z", "2026-11-23T08:10:00Z", 18000, "upsert"],
        ["sale-03", "guest-002", "spend_cents", 2, "2026-11-23T08:00:00Z", "2026-11-24T12:00:00Z", "", "retract"],
        ["score-01", "guest-003", "credit_score", 1, "2026-11-22T09:00:00Z", "2026-11-22T09:05:00Z", 620, "upsert"],
        ["score-01", "guest-003", "credit_score", 2, "2026-11-25T09:00:00Z", "2026-11-25T10:00:00Z", 710, "upsert"],
        ["score-02", "guest-002", "credit_score", 1, "2026-11-23T10:00:00Z", "2026-11-23T10:01:00Z", 680, "upsert"],
        ["score-03", "guest-002", "credit_score", 1, "2026-11-23T10:00:00Z", "2026-11-23T10:02:00Z", 690, "upsert"],
        ["score-04", "guest-001", "credit_score", 1, "2026-11-21T10:00:00Z", "2026-11-21T10:01:00Z", 705, "upsert"],
        ["sale-04", "guest-001", "spend_cents", 1, "2026-11-25T10:00:00Z", "2026-11-22T10:00:00Z", 30000, "upsert"],
        ["sale-05", "guest-001", "spend_cents", 1, "2026-11-01T10:00:00Z", "2026-11-01T10:01:00Z", 80000, "upsert"],
        ["sale-06", "guest-005", "spend_cents", 1, "2026-11-22T14:00:00Z", "2026-11-22T14:01:00Z", 4200, "upsert"],
        ["bad-value", "guest-003", "spend_cents", 1, "2026-11-22T12:00:00Z", "2026-11-22T12:01:00Z", "NaN", "upsert"],
        ["bad-zone", "guest-003", "credit_score", 1, "2026-11-22T12:00:00", "2026-11-22T12:01:00Z", 720, "upsert"],
        ["bad-revision", "guest-003", "credit_score", 0, "2026-11-22T12:00:00Z", "2026-11-22T12:01:00Z", 720, "upsert"],
    ]
    rows.append(rows[0].copy())
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(HEADERS)
    writer.writerows(rows)
    return {
        "source": "synthetic_demo",
        "csv": buffer.getvalue(),
        "requests": [
            {"request_id": f"decision-{i:02d}", "entity_id": f"guest-{i:03d}", "decision_at": "2026-11-23T12:00:00Z"}
            for i in range(1, 6)
        ],
        "specs": [
            {"name": "credit_score", "feature": "credit_score", "aggregation": "latest", "lookback_seconds": None},
            {"name": "spend_7d_cents", "feature": "spend_cents", "aggregation": "sum", "lookback_seconds": 604800},
            {"name": "transactions_7d", "feature": "spend_cents", "aggregation": "count", "lookback_seconds": 604800},
        ],
        "description": "Synthetic histories with a late sale, corrected amount, late retraction, future-dated revision, expired event, missing entity, duplicate delivery, and three invalid rows.",
    }


def run_demo(ledger):
    from .contracts import LedgerError
    from .query import compare_modes
    from .store import Ledger
    demo = make_demo()

    # Reuse the public contract/ingestion implementation to identify accepted
    # fixture facts; do not maintain a second validator just for the demo.
    with TemporaryDirectory(prefix="knownthen-demo-") as directory:
        reference = Ledger(Path(directory) / "reference.sqlite3")
        reference.ingest_csv(demo["csv"], source=demo["source"], policy="quarantine")
        expected = {fact["fact_hash"] for fact in reference.rows()}

    batch = ledger.ingest_csv(demo["csv"], source=demo["source"], policy="quarantine")
    # Canonically identical revisions retain their original owning batch, even
    # when this receipt has different CSV bytes. Resolve those actual owners.
    with ledger.connect() as conn:
        conn.execute("BEGIN")
        placeholders = ",".join("?" for _ in expected)
        owners = conn.execute(
            f"SELECT fact_hash,batch_id FROM facts WHERE fact_hash IN ({placeholders})",
            sorted(expected),
        ).fetchall()
        batch_ids = sorted({row["batch_id"] for row in owners})
        actual = set()
        if batch_ids:
            placeholders = ",".join("?" for _ in batch_ids)
            actual = {row[0] for row in conn.execute(
                f"SELECT fact_hash FROM facts WHERE batch_id IN ({placeholders})", batch_ids
            )}
        # A batch snapshot cannot select only part of a receipt. Including an
        # owner with extra facts would silently contaminate the demonstration.
        if not expected or actual != expected:
            raise LedgerError(
                "demo_snapshot_conflict",
                "An isolated demo snapshot cannot be formed: fixture versions conflict or their owning batches contain extra facts. Use a fresh database for the demonstration.",
                status=409,
                details={"missing_fixture_facts": len(expected - actual),
                         "unexpected_owner_facts": len(actual - expected)},
            )
    # Fact contents and ownership are immutable through Ledger's API, so these
    # verified batch IDs remain a frozen fixture snapshot for both modes.
    comparison = compare_modes(ledger, demo["requests"], demo["specs"], batch_ids=batch_ids)
    return {"synthetic": True, "description": demo["description"], "batch": batch, "comparison": comparison}
