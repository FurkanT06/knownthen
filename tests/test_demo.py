"""The isolated demo must survive different receipts of identical facts."""

import csv
import io
from pathlib import Path
import tempfile
import unittest

from knownthen.contracts import LedgerError
from knownthen.demo import make_demo, run_demo
from knownthen.store import Ledger


def encode_rows(rows):
    stream = io.StringIO(newline="")
    csv.writer(stream, lineterminator="\n").writerows(rows)
    return stream.getvalue()


class DemoTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.directory = Path(self.temp.name)
        self.spec = make_demo()

    def tearDown(self):
        self.temp.cleanup()

    def ledger(self, name="demo"):
        return Ledger(self.directory / (name + ".sqlite3"))

    def assert_fixture_result(self, result):
        comparison = result["comparison"]
        self.assertEqual(comparison["changed_cells"], 5)
        self.assertEqual(comparison["compared_cells"], 15)
        self.assertEqual(comparison["as_known"]["rows"][0]["values"], {
            "credit_score": 705, "spend_7d_cents": 12000, "transactions_7d": 1,
        })

    def test_clean_demo_and_repeat_preserve_saved_runs(self):
        ledger = self.ledger()
        first = run_demo(ledger)
        again = run_demo(ledger)
        self.assert_fixture_result(first)
        self.assertEqual((first["batch"]["accepted_rows"], first["batch"]["duplicate_rows"],
                          first["batch"]["quarantined_rows"]), (13, 1, 3))
        self.assertTrue(again["batch"]["reused"])
        self.assertEqual(first["comparison"], again["comparison"])
        self.assertEqual(ledger.metadata(), {"batches": 1, "facts": 13, "quarantined_rows": 3, "runs": 2})

    def check_prior_receipt(self, text):
        baseline = run_demo(self.ledger("baseline"))
        ledger = self.ledger("prior")
        prior = ledger.ingest_csv(text, source=self.spec["source"])
        result = run_demo(ledger)
        self.assert_fixture_result(result)
        self.assertEqual(result["batch"]["accepted_rows"], 0)
        self.assertEqual(result["batch"]["duplicate_rows"], 14)
        self.assertEqual(ledger.rows([result["batch"]["batch_id"]]), [])
        for mode in ("as_known", "event_time"):
            observed = result["comparison"][mode]
            expected = baseline["comparison"][mode]
            self.assertEqual(observed["rows"], expected["rows"])
            self.assertEqual(observed["manifest"]["input_sha256"], expected["manifest"]["input_sha256"])
            self.assertEqual(observed["manifest"]["output_sha256"], expected["manifest"]["output_sha256"])
            self.assertEqual(observed["manifest"]["batch_ids"], [prior["batch_id"]])
        self.assertEqual(run_demo(ledger)["comparison"], result["comparison"])

    def test_prior_crlf_receipt_uses_original_owning_batch(self):
        self.check_prior_receipt(self.spec["csv"].replace("\n", "\r\n"))

    def test_prior_reordered_receipt_preserves_values_and_fingerprints(self):
        rows = list(csv.reader(io.StringIO(self.spec["csv"], newline="")))
        self.check_prior_receipt(encode_rows([rows[0], *reversed(rows[1:])]))

    def test_extra_fact_in_an_owning_batch_fails_without_deleting_data(self):
        rows = list(csv.reader(io.StringIO(self.spec["csv"], newline="")))
        rows.append(["extra-sale", "guest-001", "spend_cents", "1",
                     "2026-11-23T11:00:00Z", "2026-11-23T11:01:00Z", "999999", "upsert"])
        ledger = self.ledger()
        ledger.ingest_csv(encode_rows(rows), source=self.spec["source"])
        before = ledger.rows()
        with self.assertRaises(LedgerError) as caught:
            run_demo(ledger)
        self.assertEqual((caught.exception.code, caught.exception.status), ("demo_snapshot_conflict", 409))
        self.assertEqual(caught.exception.details["unexpected_owner_facts"], 1)
        self.assertEqual(ledger.rows(), before)
        self.assertEqual(ledger.metadata()["runs"], 0)

    def test_conflicting_fixture_version_fails_without_overwriting_it(self):
        rows = list(csv.reader(io.StringIO(self.spec["csv"], newline="")))
        conflicting = rows[1].copy()
        conflicting[6] = "123456"
        ledger = self.ledger()
        ledger.ingest_csv(encode_rows([rows[0], conflicting]), source=self.spec["source"])
        original = ledger.rows()[0]
        with self.assertRaises(LedgerError) as caught:
            run_demo(ledger)
        self.assertEqual((caught.exception.code, caught.exception.status), ("demo_snapshot_conflict", 409))
        self.assertEqual(caught.exception.details["missing_fixture_facts"], 1)
        preserved = next(row for row in ledger.rows() if row["fact_hash"] == original["fact_hash"])
        self.assertEqual(preserved, original)
        self.assertEqual(preserved["value"], 123456)
        self.assertEqual(ledger.metadata()["runs"], 0)


if __name__ == "__main__":
    unittest.main()
