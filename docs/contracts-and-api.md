# Contracts, API, and CLI

Contract version: `1.0.0`. Engine version: `1.0.0`.

## CSV input

Headers may appear in any order, but the set must be exactly:

```csv
record_id,entity_id,feature,revision,event_at,known_at,value,op
purchase-1,customer-1,spend_cents,1,2026-11-23T09:00:00Z,2026-11-23T09:05:00Z,12000,upsert
purchase-1,customer-1,spend_cents,2,2026-11-23T09:00:00Z,2026-11-24T10:00:00Z,9500,upsert
purchase-2,customer-1,spend_cents,1,2026-11-22T08:00:00Z,2026-11-22T08:01:00Z,6000,upsert
purchase-2,customer-1,spend_cents,2,2026-11-22T08:00:00Z,2026-11-24T11:00:00Z,,retract
```

| Field | Rule |
| --- | --- |
| `record_id`, `entity_id` | 1–128 ASCII letters, digits, `.`, `_`, `:`, `-`; first character is a letter or digit. |
| `feature` | 1–64 ASCII letters, digits, `.`, `_`, `-`; first character is a letter. |
| `revision` | Integer from 1 through 1,000,000. Highest numeric visible revision wins. |
| `event_at`, `known_at` | `YYYY-MM-DDTHH:MM:SS[.ffffff]` plus `Z` or `±HH:MM`; timezone required; at most six fractional digits. |
| `value` | Upsert: integer from −1,000,000,000 through 1,000,000,000. Retract: blank. |
| `op` | Exactly `upsert` or `retract`. |

The source argument has the same lexical rules as `feature`. It is not a CSV column. Identity is `(source, record_id)` and fixes entity/feature across versions. Separate sources may reuse record IDs. Timestamps normalize to UTC with six fractional digits. Date-only, naive, noncalendar, overprecision, and invalid-offset timestamps are rejected. A future event may legitimately be known before it occurs.

The CLI preserves the UTF-8 file's original line endings when calculating its byte fingerprint. A raw-input hash records the received text's bytes; a canonical fact hash records normalized values. Consequently CRLF/LF or reordered receipts can have different batch IDs while containing the same facts.

### Bounds and publication

- CSV input: at most 8 MiB of UTF-8 and 50,000 data records per ingestion.
- HTTP: at most 8 MiB for the complete request body, including JSON envelope and escaping. A CSV close to the CLI byte limit can exceed the HTTP envelope limit.
- Query: 1–500 requests and 1–12 feature specifications.
- CLI query files: at most 2 MiB each.
- Explanation candidates: default 200, maximum 200 per API page; complete contributor hashes remain available.
- Quarantine pages: API limit 1–100, default 20. Row numbers are CSV record ordinals including the header, not physical text-line numbers.

`quarantine` publishes valid new facts and retains all invalid rows. `strict` blocks publication if any row fails. Schema errors block publication. Invalid parser syntax and input limits reject before mutation. A blocked batch can contain validated rows counted as `withheld_rows`; those rows were not published and are not mislabeled as invalid.

Batch results include `accepted_rows`, `duplicate_rows`, `quarantined_rows`, `withheld_rows`, `total_rows`, `errors`, source, policy, status, receipt time, contract version, and raw-input fingerprint. `accepted_rows` means newly stored facts, not every valid row. An exact replay returns the original counters and `reused: true`.

## Query format

Every request has exactly these fields. Request IDs are unique within the query and use the same rules as entity IDs:

```json
[
  {"request_id":"decision-1","entity_id":"customer-1","decision_at":"2026-11-23T12:00:00Z"}
]
```

Every feature specification has exactly these fields. `lookback_seconds` must be explicitly null or a positive integer; names are unique within the query:

```json
[
  {"name":"spend_7d","feature":"spend_cents","aggregation":"sum","lookback_seconds":604800},
  {"name":"latest_spend","feature":"spend_cents","aggregation":"latest","lookback_seconds":null}
]
```

`aggregation` accepts `latest`, `sum`, or `count`. Feature and specification names follow the feature-name rule. Unknown fields, duplicate IDs/names, unknown modes, and invalid values are rejected explicitly. Output rows sort by request ID; feature specifications sort by name. See [architecture](architecture.md) for revision, window, and tie semantics.

## HTTP endpoints

Start the local server with `python -m knownthen --db data/knownthen.db serve`. The default origin is `http://127.0.0.1:8000`. JSON requests use `Content-Type: application/json`. The machine-readable schema is `/openapi.json`.

| Method and path | Input / behavior |
| --- | --- |
| `GET /` | Local dashboard. |
| `GET /api/health` | Version, local storage status, fact/batch/quarantine/run counts and published-batch count. |
| `GET /api/demo/spec` | Synthetic CSV plus example request/spec arrays. No mutation. |
| `POST /api/demo` | Import and compare the isolated guided example. Repeated input is idempotent. |
| `POST /api/ingest` | `{"source":"name","csv":"...","policy":"quarantine"}`. Strict policy is also supported. |
| `GET /api/batches?limit=50` | Up to 100 recent batch summaries, including blocked batches. |
| `GET /api/batches/{id}/quarantine?limit=20&offset=0` | Complete total plus a bounded page of raw rows and errors. |
| `POST /api/runs` | `{"requests":[...],"specs":[...],"mode":"as_known"}`. Saves the report. |
| `POST /api/compare` | `{"requests":[...],"specs":[...]}`. Saves both modes from the same snapshot. |
| `GET /api/runs?limit=50` | Up to 100 recent saved reports. |
| `GET /api/runs/{id}` | Full report and manifest. |
| `POST /api/runs/{id}/replay` | Checks the original frozen snapshot; returns `matches`, input match, and output hashes. |
| `GET /api/runs/{id}/explain?request_id=...&feature=...&offset=0&limit=200` | Evidence for a specification name in a saved run. |
| `GET /api/runs/{id}/export.json` | Download the full report and manifest. |
| `GET /api/runs/{id}/export.csv` | Download a flat feature table; null latest values become empty CSV fields. |

An ingestion that is valid as an operation but blocked by its quality policy returns HTTP 200 with `status: "blocked"`; clients must inspect status. Invalid request shapes usually return FastAPI's 422 `detail` response. Domain validation returns structured 400 errors, missing resources 404, and replay/demo conflicts 409. Oversized request bodies return 413. A busy/unavailable SQLite operation may return 503. Domain errors have the form:

```json
{"error":{"code":"cell_not_found","message":"The requested cell is not part of this run.","details":null}}
```

The app has a host allowlist, bounded bodies, explicit errors, and response security headers. Those controls do not provide authentication, authorization, or a production security review. Keep the service local.

## Python engine example

```python
from knownthen.store import Ledger
from knownthen.query import build_report, replay_run

ledger = Ledger("data/my-history.db")
with open("fixtures/history.csv", "r", encoding="utf-8", newline="") as stream:
    batch = ledger.ingest_csv(stream.read(), source="synthetic_demo")

requests = [{"request_id": "one", "entity_id": "guest-001",
             "decision_at": "2026-11-23T12:00:00Z"}]
specs = [{"name": "spend", "feature": "spend_cents",
          "aggregation": "sum", "lookback_seconds": 604800}]
report = build_report(ledger, requests, specs, mode="as_known")
assert report["rows"][0]["values"]["spend"] == 12000
assert replay_run(ledger, report["run_id"])["matches"]
```

The exact expected value assumes a fresh database or the unmodified fixture history. Python callers may pass explicit published `batch_ids` and `persist=False` to `build_report`; the HTTP query adapter intentionally uses the current published snapshot.

## CLI behavior

`--db` precedes `init`, `demo`, `ingest`, `run`, `compare`, `explain`, `replay`, or `serve`. `serve --port` accepts 1–65535 and binds loopback. The other commands print JSON; `demo`, `run`, and `compare` accept a new `--output` path. Report IDs appear inside their JSON, and a comparison contains one report for each mode.

| Exit | Meaning |
| --- | --- |
| 0 | Command succeeded; inspect any data-quality fields. |
| 2 | Invalid input, argument, missing resource, version/integrity conflict, database failure, or existing output path. |
| 3 | An ingest operation recorded a blocked batch. |
| 4 | A replay completed but the input/output fingerprints did not match. |

Argparse usage errors may print its standard text to stderr. Domain and file/database errors are machine-readable JSON. No command silently overwrites an existing export destination.
