"""Behavioral HTTP/CLI tests against a persistent disposable ledger.

HTTP tests enter the real application's lifespan. CLI tests launch separate
Python processes. No production query/route function is called to manufacture
an expected response, and no implementation modules are patched.
"""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from fastapi.testclient import TestClient

from knownthen.api import create_app


_PROJECT = Path(__file__).resolve().parents[1]
_HTTP_LIMIT = 8 * 1024 * 1024
_HEADER = "record_id,entity_id,feature,revision,event_at,known_at,value,op\n"
_VALID_ROW = "good,e0,load,1,2026-01-01T00:00:00Z,2026-01-01T00:00:00Z,7,upsert\n"
_INVALID_ROW = "bad,e0,load,1,2026-01-01T00:00:00Z,2026-01-01T00:00:00Z,NaN,upsert\n"
_REQUESTS = [
    {"request_id": "rq0", "entity_id": "e0", "decision_at": "2026-01-02T00:00:00Z"},
    {"request_id": "rq_missing", "entity_id": "missing", "decision_at": "2026-01-02T00:00:00Z"},
]
_SPECS = [
    {"name": "total", "feature": "load", "aggregation": "sum", "lookback_seconds": None},
    {"name": "last", "feature": "load", "aggregation": "latest", "lookback_seconds": None},
]


async def _send_asgi_chunks(app, chunks: list[bytes], extra_headers=()):
    """Drive real ASGI body chunks; TestClient can coalesce iterator bodies."""
    messages = []
    sent_body = asyncio.Event()
    pending = list(chunks)
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/api/runs",
        "raw_path": b"/api/runs",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"testserver"), (b"content-type", b"application/json"), *extra_headers],
        "client": ("127.0.0.1", 42123),
        "server": ("testserver", 80),
    }

    async def receive():
        if pending:
            body = pending.pop(0)
            return {"type": "http.request", "body": body, "more_body": bool(pending)}
        # Do not simulate an early disconnect while the response is streaming.
        await sent_body.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)
        if message["type"] == "http.response.body" and not message.get("more_body", False):
            sent_body.set()

    await asyncio.wait_for(app(scope, receive, send), timeout=10)
    status = next(message["status"] for message in messages if message["type"] == "http.response.start")
    body = b"".join(message.get("body", b"") for message in messages if message["type"] == "http.response.body")
    return status, body


class ApiInterfaceTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="knownthen-api-")
        self.addCleanup(temporary.cleanup)
        self.db_path = Path(temporary.name) / "ledger.sqlite3"
        self.app = create_app(self.db_path)
        self.client = self.enterContext(TestClient(self.app))

    def json_response(self, response, status=200):
        self.assertEqual(response.status_code, status, response.text)
        self.assertIn("application/json", response.headers.get("content-type", ""))
        return response.json()

    def test_demo_compare_explain_export_replay_and_reopen(self) -> None:
        health = self.json_response(self.client.get("/api/health"))
        self.assertTrue(health["local_only"])
        self.assertEqual(health["facts"], 0)
        specification = self.json_response(self.client.get("/api/demo/spec"))
        demo = self.json_response(self.client.post("/api/demo"))
        self.assertTrue(demo["synthetic"])
        self.assertEqual(demo["batch"]["status"], "published_with_quarantine")
        self.assertEqual(demo["batch"]["quarantined_rows"], 3)
        self.assertEqual(demo["batch"]["duplicate_rows"], 1)
        comparison = self.json_response(
            self.client.post("/api/compare", json={"requests": specification["requests"], "specs": specification["specs"]})
        )
        self.assertEqual(comparison["changed_cells"], 5)
        self.assertEqual(comparison["compared_cells"], 15)
        saved = comparison["as_known"]
        run_id = saved["run_id"]
        self.assertEqual(saved["rows"], demo["comparison"]["as_known"]["rows"])
        by_request = {row["request_id"]: row["values"] for row in saved["rows"]}
        # Independently hand-calculated demo outcomes, including missingness.
        self.assertEqual(by_request["decision-01"], {"credit_score": 705, "spend_7d_cents": 12000, "transactions_7d": 1})
        self.assertEqual(by_request["decision-04"], {"credit_score": None, "spend_7d_cents": 0, "transactions_7d": 0})
        evidence = self.json_response(
            self.client.get(f"/api/runs/{run_id}/explain", params={"request_id": "decision-01", "feature": "spend_7d_cents"})
        )
        self.assertEqual(evidence["value"], 12000)
        self.assertEqual(evidence["contributor_count"], 1)
        self.assertEqual(len(evidence["contributors"]), 1)
        self.assertIn("contributing", {row["status"] for row in evidence["candidates"]})
        self.assertIn("expired", {row["status"] for row in evidence["candidates"]})
        self.assertIn("not_known_yet", {row["status"] for row in evidence["candidates"]})

        exported = self.client.get(f"/api/runs/{run_id}/export.json")
        self.assertEqual(self.json_response(exported), saved)
        self.assertIn("attachment", exported.headers["content-disposition"])
        csv_response = self.client.get(f"/api/runs/{run_id}/export.csv")
        self.assertEqual(csv_response.status_code, 200)
        csv_rows = list(csv.DictReader(io.StringIO(csv_response.text)))
        self.assertEqual(len(csv_rows), 5)
        csv_by_request = {row["request_id"]: row for row in csv_rows}
        self.assertEqual(csv_by_request["decision-01"]["spend_7d_cents"], "12000")
        self.assertEqual(csv_by_request["decision-04"]["credit_score"], "")
        self.assertEqual(csv_by_request["decision-04"]["transactions_7d"], "0")

        later_csv = _HEADER + "later,guest-001,spend_cents,1,2026-11-23T11:00:00Z,2026-11-23T11:01:00Z,500,upsert\n"
        self.json_response(self.client.post("/api/ingest", json={"source": "later_batch", "csv": later_csv}))
        replay = self.json_response(self.client.post(f"/api/runs/{run_id}/replay"))
        self.assertTrue(replay["matches"])
        self.assertEqual(replay["original_hash"], replay["replayed_hash"])
        self.assertEqual(self.json_response(self.client.get(f"/api/runs/{run_id}")), saved)
        # A new application lifespan opens the same file, not a shared mock.
        with TestClient(create_app(self.db_path)) as reopened:
            self.assertEqual(self.json_response(reopened.get(f"/api/runs/{run_id}/export.json")), saved)
            self.assertTrue(self.json_response(reopened.post(f"/api/runs/{run_id}/replay"))["matches"])

    def test_explanation_pagination_does_not_change_values_or_contributors(self) -> None:
        run_id = self.json_response(self.client.post("/api/demo"))["comparison"]["as_known"]["run_id"]
        url = f"/api/runs/{run_id}/explain"
        base = {"request_id": "decision-01", "feature": "spend_7d_cents"}
        full = self.json_response(self.client.get(url, params=base))
        pages = [
            self.json_response(self.client.get(url, params={**base, "offset": offset, "limit": 1}))
            for offset in range(full["candidate_count"])
        ]
        self.assertEqual([row for page in pages for row in page["candidates"]], full["candidates"])
        for offset, page in enumerate(pages):
            self.assertEqual(page["offset"], offset)
            self.assertEqual(page["limit"], 1)
            self.assertEqual(page["value"], full["value"])
            self.assertEqual(page["contributor_count"], full["contributor_count"])
            self.assertEqual(page["contributors"], full["contributors"])
        empty = self.json_response(self.client.get(url, params={**base, "limit": 0}))
        self.assertEqual(empty["candidates"], [])
        self.assertEqual(empty["contributors"], full["contributors"])
        for query in ({"offset": -1}, {"limit": 201}, {"limit": "bad"}):
            self.json_response(self.client.get(url, params={**base, **query}), status=422)

    def test_strict_import_blocks_all_facts_and_preserves_quarantine(self) -> None:
        csv_text = _HEADER + _VALID_ROW + _INVALID_ROW
        blocked = self.json_response(self.client.post("/api/ingest", json={"source": "strict_case", "csv": csv_text, "policy": "strict"}))
        self.assertEqual(blocked["status"], "blocked")
        self.assertEqual(blocked["accepted_rows"], 0)
        self.assertEqual(blocked["quarantined_rows"], 1)
        blocked_health = self.json_response(self.client.get("/api/health"))
        self.assertEqual(blocked_health["facts"], 0)
        self.assertEqual(blocked_health["published_batches"], 0)
        quarantine = self.json_response(self.client.get(f"/api/batches/{blocked['batch_id']}/quarantine"))
        self.assertEqual(quarantine["total"], 1)
        self.assertTrue(quarantine["items"][0]["errors"])
        before = self.json_response(self.client.post("/api/runs", json={"requests": _REQUESTS, "specs": _SPECS}))
        self.assertEqual(before["manifest"]["batch_ids"], [])
        self.assertEqual(before["rows"][0]["values"], {"last": None, "total": 0})
        published = self.json_response(self.client.post("/api/ingest", json={"source": "strict_case", "csv": csv_text, "policy": "quarantine"}))
        self.assertEqual(published["status"], "published_with_quarantine")
        self.assertEqual(published["accepted_rows"], 1)
        self.assertEqual(self.json_response(self.client.get("/api/health"))["published_batches"], 1)
        after = self.json_response(self.client.post("/api/runs", json={"requests": _REQUESTS, "specs": _SPECS}))
        self.assertEqual(after["manifest"]["batch_ids"], [published["batch_id"]])
        self.assertEqual(after["rows"][0]["values"], {"last": 7, "total": 7})

    def test_bad_json_unknown_fields_and_invalid_queries_create_no_runs(self) -> None:
        self.json_response(self.client.post("/api/runs", content=b"{", headers={"content-type": "application/json"}), status=422)
        invalid = [
            ({"requests": [], "specs": _SPECS}, 422),
            ({"requests": _REQUESTS, "specs": [], "mode": "as_known"}, 422),
            ({"requests": _REQUESTS, "specs": _SPECS, "mode": "other"}, 422),
            ({"requests": _REQUESTS, "specs": _SPECS, "ignored": True}, 422),
            ({"requests": [{**_REQUESTS[0], "ignored": True}], "specs": _SPECS}, 400),
            ({"requests": [_REQUESTS[0], _REQUESTS[0]], "specs": _SPECS}, 400),
            ({"requests": _REQUESTS, "specs": [{**_SPECS[0], "lookback_seconds": True}]}, 400),
            ({"requests": [{**_REQUESTS[0], "decision_at": "2026-01-01T00:00:00"}], "specs": _SPECS}, 400),
        ]
        for payload, status in invalid:
            with self.subTest(payload=payload):
                self.json_response(self.client.post("/api/runs", json=payload), status=status)
        self.json_response(self.client.post("/api/ingest", json={"csv": _HEADER + _VALID_ROW, "policy": "silently_ignore"}), status=422)
        counts = self.json_response(self.client.get("/api/health"))
        self.assertEqual(counts["runs"], 0)
        self.assertEqual(counts["facts"], 0)
        self.assertEqual(counts["batches"], 0)

    def test_missing_runs_batches_and_cells_return_404(self) -> None:
        absent = "0" * 64
        for suffix in ("", "/export.json", "/export.csv"):
            self.json_response(self.client.get(f"/api/runs/{absent}{suffix}"), status=404)
        self.json_response(self.client.post(f"/api/runs/{absent}/replay"), status=404)
        self.json_response(self.client.get(f"/api/batches/{absent}/quarantine"), status=404)
        run_id = self.json_response(self.client.post("/api/demo"))["comparison"]["as_known"]["run_id"]
        for request_id, feature in (("absent_request", "credit_score"), ("decision-01", "absent_feature")):
            result = self.json_response(self.client.get(f"/api/runs/{run_id}/explain", params={"request_id": request_id, "feature": feature}), status=404)
            self.assertEqual(result["error"]["code"], "cell_not_found")

    def test_list_limits_and_quarantine_pages_preserve_total(self) -> None:
        demo = self.json_response(self.client.post("/api/demo"))
        self.assertEqual(len(self.json_response(self.client.get("/api/runs", params={"limit": 1}))["items"]), 1)
        self.assertEqual(len(self.json_response(self.client.get("/api/batches", params={"limit": 1}))["items"]), 1)
        url = f"/api/batches/{demo['batch']['batch_id']}/quarantine"
        first = self.json_response(self.client.get(url, params={"offset": 0, "limit": 2}))
        second = self.json_response(self.client.get(url, params={"offset": 2, "limit": 2}))
        self.assertEqual(first["total"], 3)
        self.assertEqual(second["total"], 3)
        self.assertEqual(len(first["items"]) + len(second["items"]), 3)
        self.assertEqual(len({row["row_number"] for row in first["items"] + second["items"]}), 3)
        for endpoint in ("/api/runs", "/api/batches"):
            self.json_response(self.client.get(endpoint, params={"limit": 101}), status=422)
        self.json_response(self.client.get(url, params={"offset": -1}), status=422)

    def test_host_allowlist_and_response_headers(self) -> None:
        for host in ("localhost", "localhost:8123", "127.0.0.1:8123", "testserver"):
            with self.subTest(host=host):
                response = self.client.get("/api/health", headers={"host": host})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.headers.get("cache-control"), "no-store")
                self.assertEqual(response.headers.get("x-content-type-options"), "nosniff")
                self.assertEqual(response.headers.get("x-frame-options"), "DENY")
        self.assertEqual(self.client.get("/api/health", headers={"host": "untrusted.example"}).status_code, 400)
        self.assertEqual(self.client.post("/api/demo", headers={"host": "untrusted.example"}).status_code, 400)
        self.assertEqual(self.json_response(self.client.get("/api/health"))["facts"], 0)

    def test_actual_body_byte_boundary_and_false_content_length(self) -> None:
        encoded = json.dumps({"requests": _REQUESTS, "specs": _SPECS}).encode("utf-8")
        at_limit = encoded + b" " * (_HTTP_LIMIT - len(encoded))
        self.json_response(self.client.post("/api/runs", content=at_limit, headers={"content-type": "application/json"}))
        counts_before = self.json_response(self.client.get("/api/health"))
        for headers in ({"content-type": "application/json"}, {"content-type": "application/json", "content-length": "1"}):
            result = self.json_response(self.client.post("/api/runs", content=at_limit + b" ", headers=headers), status=413)
            self.assertEqual(result["error"]["code"], "body_too_large")
        self.assertEqual(self.json_response(self.client.get("/api/health"))["runs"], counts_before["runs"])

    def test_chunked_body_limit_is_cumulative_and_small_chunks_are_accepted(self) -> None:
        encoded = json.dumps({"requests": _REQUESTS, "specs": _SPECS}).encode("utf-8")
        status, raw = asyncio.run(_send_asgi_chunks(self.app, [encoded[:20], encoded[20:]], [(b"transfer-encoding", b"chunked")]))
        self.assertEqual(status, 200, raw.decode())
        self.assertEqual(json.loads(raw)["request_count"], len(_REQUESTS))
        half = _HTTP_LIMIT // 2
        chunks = [b" " * half, b" " * half, b"x"]
        status, raw = asyncio.run(_send_asgi_chunks(self.app, chunks, [(b"transfer-encoding", b"chunked")]))
        self.assertEqual(status, 413, raw.decode())
        self.assertEqual(json.loads(raw)["error"]["code"], "body_too_large")


class CliInterfaceTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="knownthen-cli-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.db_path = self.root / "ledger.sqlite3"

    def cli(self, *arguments: str):
        return subprocess.run(
            [sys.executable, "-m", "knownthen", "--db", str(self.db_path), *map(str, arguments)],
            cwd=_PROJECT, capture_output=True, text=True, timeout=20, check=False,
        )

    def successful_json(self, *arguments: str):
        result = self.cli(*arguments)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        return json.loads(result.stdout)

    def query_files(self, requests=None, specs=None):
        request_path, spec_path = self.root / "requests.json", self.root / "specs.json"
        request_path.write_text(json.dumps(_REQUESTS if requests is None else requests), encoding="utf-8")
        spec_path.write_text(json.dumps(_SPECS if specs is None else specs), encoding="utf-8")
        return request_path, spec_path

    def test_cli_demo_run_compare_explain_replay_and_new_output(self) -> None:
        self.assertEqual(self.successful_json("init")["facts"], 0)
        demo = self.successful_json("demo")
        self.assertTrue(demo["synthetic"])
        saved = demo["comparison"]["as_known"]
        run_id = saved["run_id"]
        self.assertTrue(self.successful_json("replay", run_id)["matches"])
        self.assertEqual(self.successful_json("explain", run_id, "decision-01", "spend_7d_cents")["value"], 12000)
        requests, specs = self.query_files(saved["manifest"]["requests"], saved["manifest"]["feature_specs"])
        self.assertEqual(self.successful_json("compare", requests, specs)["changed_cells"], 5)
        destination = self.root / "new-output" / "run.json"
        output = self.successful_json("run", requests, specs, "--output", destination)
        self.assertEqual(Path(output["saved"]), destination)
        self.assertEqual(output["run_id"], run_id)
        self.assertEqual(json.loads(destination.read_text(encoding="utf-8")), saved)

    def test_cli_existing_output_and_inputs_are_never_overwritten(self) -> None:
        requests, specs = self.query_files()
        existing = self.root / "existing.json"
        existing.write_bytes(b"keep this exact content\n")
        original = {path: path.read_bytes() for path in (existing, requests, specs)}
        for destination in (existing, requests, specs):
            with self.subTest(destination=destination.name):
                result = self.cli("run", requests, specs, "--output", destination)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(json.loads(result.stderr)["error"]["code"], "output_exists")
                self.assertEqual(destination.read_bytes(), original[destination])
        result = self.cli("run", requests, specs, "--output", self.db_path)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stderr)["error"]["code"], "output_exists")
        # The database can acquire a run during the command, but is not replaced
        # with a JSON export or made unreadable.
        with sqlite3.connect(self.db_path) as connection:
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.successful_json("init")

    def test_cli_blocked_ingest_exit_three_and_quarantine_exit_zero(self) -> None:
        source = self.root / "mixed.csv"
        source.write_text(_HEADER + _VALID_ROW + _INVALID_ROW, encoding="utf-8")
        blocked = self.cli("ingest", source, "--source", "cli_input", "--policy", "strict")
        self.assertEqual(blocked.returncode, 3, blocked.stderr)
        self.assertEqual(blocked.stderr, "")
        self.assertEqual(json.loads(blocked.stdout)["status"], "blocked")
        self.assertEqual(self.successful_json("init")["facts"], 0)
        published = self.successful_json("ingest", source, "--source", "cli_input", "--policy", "quarantine")
        self.assertEqual(published["status"], "published_with_quarantine")
        self.assertEqual(published["accepted_rows"], 1)
        self.assertEqual(self.successful_json("init")["facts"], 1)

    def test_cli_invalid_input_missing_run_and_bad_arguments_exit_two(self) -> None:
        requests, specs = self.query_files()
        requests.write_text("{", encoding="utf-8")
        for arguments in (
            ("run", requests, specs),
            ("ingest", self.root / "absent.csv", "--source", "missing"),
            ("replay", "0" * 64),
        ):
            with self.subTest(arguments=arguments):
                result = self.cli(*arguments)
                self.assertEqual(result.returncode, 2)
                self.assertIn("error", json.loads(result.stderr))
                self.assertEqual(result.stdout, "")
        result = self.cli("serve", "--port", "0")
        self.assertEqual(result.returncode, 2)
        self.assertIn("port", result.stderr)

    def test_cli_crlf_import_fingerprint_matches_original_file_bytes(self) -> None:
        source = self.root / "windows-newlines.csv"
        original_bytes = (_HEADER + _VALID_ROW).replace("\n", "\r\n").encode("utf-8")
        source.write_bytes(original_bytes)
        result = self.successful_json("ingest", source, "--source", "crlf_case")
        self.assertEqual(result["status"], "published")
        self.assertEqual(result["input_sha256"], hashlib.sha256(original_bytes).hexdigest())
        self.assertEqual(source.read_bytes(), original_bytes)
        repeated = self.successful_json("ingest", source, "--source", "crlf_case")
        self.assertEqual(repeated["batch_id"], result["batch_id"])
        self.assertEqual(self.successful_json("init")["facts"], 1)

    def test_cli_invalid_existing_database_returns_json_and_preserves_file(self) -> None:
        original_bytes = b"This is not a SQLite database.\n"
        self.db_path.write_bytes(original_bytes)
        result = self.cli("init")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertNotIn("Traceback", result.stderr)
        self.assertEqual(json.loads(result.stderr)["error"]["code"], "database_unavailable")
        self.assertEqual(self.db_path.read_bytes(), original_bytes)

    def test_cli_replay_exit_four_reports_offline_snapshot_corruption(self) -> None:
        saved = self.successful_json("demo")["comparison"]["as_known"]
        # Fault injection is confined to this temporary DB: model a writer
        # outside the API adding a fact to an already recorded input snapshot.
        # Existing rows, reports and immutable-row triggers remain untouched.
        with sqlite3.connect(self.db_path) as connection:
            connection.row_factory = sqlite3.Row
            original = dict(connection.execute("SELECT * FROM facts WHERE op='upsert' ORDER BY source,record_id LIMIT 1").fetchone())
            injected = {
                **original,
                "fact_hash": hashlib.sha256(b"offline test corruption").hexdigest(),
                "source": "offline_fault",
                "record_id": "injected_fact",
                "row_number": 999,
            }
            fields = list(injected)
            connection.execute(
                f"INSERT INTO facts ({','.join(fields)}) VALUES ({','.join('?' for _ in fields)})",
                [injected[field] for field in fields],
            )
        replay = self.cli("replay", saved["run_id"])
        self.assertEqual(replay.returncode, 4, replay.stderr)
        self.assertEqual(replay.stderr, "")
        result = json.loads(replay.stdout)
        self.assertFalse(result["matches"])
        self.assertFalse(result["input_matches"])


if __name__ == "__main__":
    unittest.main()
