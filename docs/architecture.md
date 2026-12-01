# Architecture and engineering decisions

KnownThen is one local application with three adapters: CLI, HTTP API, and browser dashboard. The browser calls the real HTTP service. It does not emulate the query engine or manufacture a demonstration result.

```mermaid
flowchart TD
  UI["Browser dashboard"] --> API["FastAPI adapter"]
  CLI["Command line"] --> STORE["Contracts and ingestion"]
  API --> STORE
  API --> QUERY["Temporal SQL and evidence"]
  CLI --> QUERY
  STORE --> DB[("SQLite ledger")]
  QUERY --> DB
  QUERY --> REPORT["Saved manifests and exports"]
```

## Why Python and SQLite

Python makes the same domain code accessible to backend, analytics, and ML workflows. SQLite keeps the demonstration reproducible without cloud credentials or a database server. Window functions express revision selection and deterministic ranking directly. Parameterized JSON inputs feed the query; clients cannot submit SQL.

The tradeoff is explicit: this is not a distributed warehouse or a multi-tenant service. Large histories, concurrent heavy reports, migration between engine versions, and production access controls are outside version 1. Per-request bounds are not a guarantee of bounded latency as the local ledger grows.

The engine, validation, storage, oracle, and benchmark require only the Python standard library. FastAPI and Uvicorn are adapters; they do not determine temporal semantics. `httpx` is a test dependency.

## Ingestion and record identity

The CSV contract requires exactly eight columns. A separate source name creates an independent namespace. `(source, record_id)` identifies a logical record; adding numeric `revision` identifies an immutable version. Entity and feature identity cannot change across versions.

All row validation and within-batch conflict analysis happen before publication. If two members of the same batch disagree about a version or identity, all conflicting members are quarantined. Against an already published version, the ledger retains the existing fact and rejects conflicting incoming rows. Reordering invariance therefore applies to conflict-free input, not conflicting histories delivered in different orders.

One SQLite transaction records batch metadata, all rejected rows, and any newly accepted facts. A failing transaction publishes none of them. The connection enables foreign keys, WAL, a busy timeout, and synchronous FULL. Database triggers prohibit updating/deleting existing facts and enforce logical identity on insertion. The API offers no edit or delete operation.

`quarantine` publishes valid rows and retains rejected rows; `strict` withholds valid new rows when any row is invalid. Schema errors block the batch. Malformed CSV syntax, invalid source/policy arguments, and byte/row-limit violations reject before a batch is created. A byte-for-byte repeat under the same source, policy, and contract version returns the original batch and counters with `reused: true`.

Canonical identical versions in different receipts are counted as duplicates. A fact keeps its original owning batch. A duplicate-only batch is a receipt and may own no new facts; selecting that batch alone is not a request to include the earlier owning batches. Normal queries include all published batches. The guided demo explicitly resolves original owners and checks isolation before constructing its snapshot.

## Two clocks and revision order

`event_at` says when an event applies; `known_at` says when the source declares that version became available. System `created_at` records local batch receipt. These three fields answer different questions.

For each request and feature specification, SQL first filters source-declared knowledge in `as_known` mode, then ranks numeric revisions within each source/record. It then excludes tombstones, future events, and expired events. In retrospective mode the knowledge filter is omitted; all other rules remain identical.

For `latest`, eligible records use this total ordering:

```text
event_at DESC, known_at DESC, revision DESC,
source ASC, record_id ASC, fact_hash ASC
```

`sum` and `count` include every eligible logical record across sources. Values are integers, so the included workload avoids floating-point equality and rounding ambiguity. Monetary examples explicitly use cents. A different numeric contract would need its own version and tests.

SQL constructs the full request/spec grid and left joins eligible results. This preserves unknown entities and all-missing feature cells. A lookback interval excludes its lower bound and includes the decision cutoff. Both clocks retain microsecond precision in the engine; the dashboard's small timeline is illustrative and its text evidence supplies precise timestamps.

## Snapshot and manifest design

Batch selection, fact loading, and SQL execution occur in one read transaction. Both policies in a comparison use that same snapshot. Persisting a report happens after its calculation succeeds.

The manifest records engine and contract versions, the exact SQL SHA-256, selected batch IDs, canonical requests/specs/mode, a canonical fact-input hash, and a semantic output hash. The run ID hashes the manifest. Receipt times and incidental CSV row order are excluded from semantic fact/output hashes. Different batch groupings may produce different run IDs despite identical semantic input/output hashes.

Replay checks saved report integrity and requires matching engine, contract, and SQL versions. It reconstructs the original batches and compares input and output fingerprints without replacing the stored report. A changed engine produces an explicit version mismatch; version 1 does not ship an interpreter for older engine versions.

These hashes support reproducibility and consistency checks. They are not signatures, trusted timestamps, or protection against an administrator rewriting an entire local database and its manifests. The implementation assumes its SQLite file is controlled by the local user.

## Explanations and diagnostics

The evidence path independently walks the saved snapshot and checks that the selected records reproduce the saved value. Each candidate receives a status: contributing, not known yet, superseded revision, retracted, future event, expired, or older event.

All contributing fact hashes and exact counts are returned. Candidate payloads are separately paginated, so a display limit cannot alter a sum, count, or quarantine decision. The dashboard shows 20 candidate records per page and plots at most six from the current page; the underlying report is complete.

The comparison's reason is a primary mechanism among changed record contributions, with retraction/revision/arrival precedence. Multiple mechanisms can affect one cell; the complete source evidence explains that combination. A value-preserving revision is not a cause of a changed count.

## Verification design

The production query is SQL. The test oracle is an independently written Python loop model with its own timestamp handling and no production imports. Generated tests feed it original input dictionaries, so it can detect ingestion loss as well as incorrect SQL selection. Hand-calculated fixtures constrain the temporal interpretation; generated tests explore many finite combinations.

Storage tests inject a failure before commit and issue concurrent duplicate deliveries. Query tests cover correction/retraction traps, exact boundaries, tie ordering, missing rows, immutable reruns, and replay integrity. Interface tests use the real ASGI lifespan and real CLI subprocesses with temporary file-backed databases. Benchmarks check correctness before reporting timing.

## Deliberate scope

Version 1 accepts bounded integer CSV histories and built-in aggregation specifications. It has no arbitrary SQL execution, cloud ingestion connector, scheduler, multi-user authentication, distributed delivery guarantee, model-training pipeline, or production deployment claim. These boundaries keep the implemented guarantees inspectable. See the measured workload before making performance claims.
