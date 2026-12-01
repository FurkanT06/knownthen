# Résumé entry and interview walkthrough

## Position the work accurately

KnownThen is an AI-assisted portfolio project created to make temporal SQL, ingestion reliability, evidence, and reproducibility inspectable. The implementation and initial verification were produced with AI assistance. Describe personal contributions as they actually occur; do not claim independent authorship, customer usage, production deployment, or a measured hiring outcome.

Its strongest fit is backend/data engineering and ML infrastructure. It demonstrates API boundaries, persistence, transactions, idempotency, nontrivial SQL, data validation, evaluation design, and reproducible experiments. A research-oriented ML application can pair it with actual model-training and evaluation experience.

The descriptions below report implemented capabilities and measured evidence. Use them when you can run the demonstration, explain the temporal ordering, and walk through a test or code change. The complete code and walkthrough are already included; that preparation makes the entry defensible in a technical conversation.

## General software/data engineering entry

**KnownThen — Temporal Data Replay & Quality Service**  
Python, SQL, FastAPI, SQLite, JavaScript · AI-assisted project  
[GitHub source](https://github.com/FurkanT06/knownthen)

- Reconstructs historical features with SQL window functions, source-knowledge cutoffs, revision handling, and per-record explanations for late arrivals, corrections, and retractions.
- Provides atomic CSV ingestion, strict/quarantine validation, immutable facts, a persistent REST API, and SHA-256 manifests for replaying frozen input snapshots.
- Verified on 12,000 synthetic revisions and 1,200 output cells across two modes against an independent Python oracle, with 74 automated tests covering storage, SQL, API, and CLI behavior.

These three bullets are approximately 80 words. On a one-page résumé, replace a weaker project entry and keep this to two or three bullets rather than shrinking the document's font.

## Backend emphasis

Use the same heading and technologies, with these bullets when the posting emphasizes services and reliability:

- Python/FastAPI service with transactional SQLite ingestion, immutable revision history, idempotent duplicate handling, structured validation errors, and bounded HTTP requests.
- Implements historical SQL reconstruction, paginated source evidence, JSON/CSV exports, and frozen snapshot replay; verified through real API lifespan tests and CLI subprocesses within a 74-test suite.
- Reproducible benchmark checks 12,000 synthetic revision rows and 600 output cells per mode against an independent reference model.

## Data / ML infrastructure emphasis

- Reconstructs point-in-time features from event and source-declared knowledge timestamps using revision-first SQL, explicit lookback windows, and deterministic aggregation.
- Compares as-known and retrospective feature tables with per-cell evidence for late data, corrections, and retractions; records input/query/output fingerprints for frozen replay.
- Independent Python oracle matches all 1,200 output cells across two modes on a 12,000-revision synthetic workload; 74 tests cover temporal boundaries, quarantine, idempotency, and API/CLI behavior.

Do not turn the benchmark's 482 changed cells into an accuracy improvement, leakage-prevention percentage, production incident count, or business metric. They are deliberately constructed differences between two reconstruction policies.

## A five-minute technical demonstration

1. Start a fresh local database, open the dashboard, and load the guided example. Explain the two clocks and the 17 input records.
2. Inspect Guest 001's spend: 12,000 as known versus 15,500 retrospectively. Identify the original 12,000, the later 9,500 correction, and the late 6,000 event. Explain why the count changes from one to two.
3. Inspect Guest 002's retraction. The later tombstone removes the retrospective contribution. The earlier revision remains visible to the historical knowledge cutoff.
4. Inspect Guest 003's credit score: 620 versus null. The later winning revision moves the event into the future. Explain why filtering event time first would incorrectly resurrect 620.
5. Open the ingestion ledger and inspect all three rejected records. Distinguish invalid rows from valid rows withheld by strict policy.
6. Verify a saved replay and open its JSON manifest. Point out the batch IDs, exact SQL hash, input hash, and output hash. Explain why later imports do not enter that saved run.

The CLI supports the same demonstration if a browser is unavailable. `fixtures/history.csv`, `fixtures/requests.json`, and `fixtures/specs.json` contain the complete reproducible example.

## Questions worth being able to answer

### Why isn't `event_at <= decision_at` sufficient?

An earlier event can arrive after the decision. Including it in a historical feature calculation gives the retrospective calculation information that the declared knowledge history says was not yet available. `as_known` adds the knowledge cutoff; this depends on the source timestamps being meaningful.

### Why resolve revisions before filtering the event window?

A correction can move a logical event outside the window or into the future. Removing that correction first makes the older revision look current. A retraction has the same trap: dropping tombstones before revision selection revives deleted data. Walk through the Guest 003 fixture to show the distinction.

### Why does a later import sometimes change a fresh historical answer?

The system trusts source-declared `known_at`. A newly received row can claim an old knowledge time. The fresh query sees the current ledger and may change; an existing run replays only its original batch snapshot. Real availability certification would require a stronger ingestion-time policy and trustworthy source/receipt guarantees.

### What does idempotency mean here?

The same source, exact input bytes, policy, and contract version identify the same receipt. Repeating it does not insert additional facts. Canonically identical versions in different receipts are duplicates; contradictory versions are rejected. This is a local transactional property, not an end-to-end distributed exactly-once claim.

### How do you know the query is correct?

The SQL is compared with an independent loop evaluator that receives original input dictionaries. Hand-calculated edge cases establish the intended semantics. Generated histories add revisions, retractions, late arrivals, ties, and missing entities. The benchmark repeats that differential check at a larger size. Passing finite tests gives evidence within that scope, not a mathematical proof.

### Why use SQLite rather than a hosted database?

It makes the service runnable with a real persistent database and transactional behavior without an external account. The scope is a local workbench. A multi-user deployment would need explicit decisions about authentication, isolation, migrations, backup, resource limits, and a database appropriate for its load. Those features are not claimed by this release.

### What do the hashes prove?

They identify the recorded computation and help detect mismatches under its manifest scheme. They do not authenticate source timestamps or protect against an administrator rewriting all local data and hashes. Be precise about the difference between reproducibility and external authenticity.

### Why are the timing numbers qualified?

They are measured on synthetic data in one environment with warm caches. A report includes snapshot loading and hashing in addition to SQL. Network, UI, persistence, concurrency, and larger workload shapes are separate questions. The raw measurements and reproduction command are included so another person can evaluate them.

## Small ownership exercises

These are preparation exercises, not unfinished implementation requirements:

1. Write a five-row history by hand. Predict both modes before running it, including a retraction exactly at the knowledge cutoff.
2. Change a lookback from seven days to one day. Explain each changed cell and the exclusive lower boundary.
3. Import the same file twice, then a canonically identical file with reordered rows. Inspect receipt IDs, duplicate counters, fact hashes, and saved report identity.
4. Add one regression for a scenario you can explain, then make a focused change such as a new explicitly specified aggregation. Define semantics before implementation and rerun the independent comparison.

## Before sharing the link

Use the standalone source link above. The project runs locally; no live hosted backend is included. Historical verification links may point to the private upstream repository; the source, tests, fixtures, and standalone workflow are included here for direct inspection.

The repository documents AI assistance, upstream source references, synthetic inputs, measured results, and limitations. Keep those descriptions consistent in the résumé and interview.
