# KnownThen

**Reconstruct a past decision. Explain the data that changed it.**

[Source](https://github.com/FurkanT06/knownthen) · [Continuous integration](https://github.com/FurkanT06/knownthen/actions/workflows/knownthen.yml) · [Verification record](docs/verification.md)

KnownThen is an original Python, SQLite, and FastAPI engineering project for inspecting late data, corrections, and retractions. It reconstructs features under two policies: what the source says was known at a decision, and what a retrospective event-time query would return. Every changed cell has source evidence; every saved run has a frozen input snapshot and replayable fingerprints.

The implementation was created with AI assistance. All included examples and benchmarks are synthetic. This is a bounded local service and an inspectable portfolio project; it does not claim production adoption, certified historical availability, or improved model accuracy.

## The problem, in one example

A transaction happened on Monday, but the source did not make it available until Wednesday. A Tuesday prediction should not receive Wednesday's knowledge. A later correction can change the amount; a retraction can remove the transaction entirely. Filtering only `event_at <= decision_at` misses that distinction.

KnownThen preserves both clocks, resolves revisions in a defined order, and shows the exact records behind the answer. In the bundled example, **5 of 15 feature cells differ** between the policies. The service stores **13 accepted revisions**, counts **1 duplicate delivery**, and retains **3 quarantined rows** from 17 input records.

| Capability | Implementation to inspect |
| --- | --- |
| Atomic CSV publication, strict or quarantine policy, immutable revisions | [store.py](knownthen/store.py) |
| UTC microsecond timestamps, bounded integers, stable validation errors | [contracts.py](knownthen/contracts.py) |
| Revision-first SQL with `latest`, `sum`, and `count` | [queries.sql](knownthen/queries.sql) |
| Consistent snapshots, per-cell evidence, canonical manifests, frozen replay | [query.py](knownthen/query.py) |
| Persistent HTTP API and browser dashboard | [api.py](knownthen/api.py), [static/](knownthen/static/) |
| Usable CLI with machine-readable output and exit codes | [cli.py](knownthen/cli.py) |
| Independent Python reference and adversarial regression tests | [tests/](tests/) |

## Run in five minutes

Use Python 3.11 or 3.12. Clone this standalone repository and enter its root:

```sh
git clone https://github.com/FurkanT06/knownthen.git
cd knownthen
python -m venv .venv
```

Activate the environment on macOS/Linux with `source .venv/bin/activate`, or in Windows PowerShell with `.venv\Scripts\Activate.ps1`. Then:

```sh
python -m pip install -c constraints.txt -e ".[test]"
python -m unittest discover -s tests -v
python -m knownthen --db data/knownthen.db serve
```

Open [http://127.0.0.1:8000](http://127.0.0.1:8000) and choose **Load guided example**. Select a changed cell, switch between **As known** and **Retrospective**, then choose **Verify frozen replay**. The ingestion ledger exposes rejected records; run history provides JSON and CSV exports.

No API key, account, external dataset, GPU, or paid service is required. The CLI and domain engine use the Python standard library; the web adapter requires the dependencies above. The browser assets are served locally with no CDN fonts or scripts. The server binds to `127.0.0.1`; this version has no user authentication and is intended for a local workspace.

### Run without a web server

From the repository root, these engine commands work without installing the web dependencies:

```sh
python -m knownthen --db data/example.db demo --output demo-report.json
python -m knownthen --db data/custom.db ingest fixtures/history.csv --source synthetic_demo
python -m knownthen --db data/custom.db compare fixtures/requests.json fixtures/specs.json --output comparison.json
python -m knownthen --db data/custom.db run fixtures/requests.json fixtures/specs.json --mode as_known --output as-known.json
```

Take a `run_id` from a saved report and use it in:

```sh
python -m knownthen --db data/custom.db replay RUN_ID
python -m knownthen --db data/custom.db explain RUN_ID decision-01 spend_7d_cents
```

Replace `RUN_ID` with the actual identifier. The global `--db` option comes before the subcommand. Export commands require a new destination and never overwrite an existing file. Repeated equivalent queries reuse the saved report and its original receipt time.

## What the demo demonstrates

All decisions occur at `2026-11-23T12:00:00Z`.

| Cell | As known | Retrospective | Explanation |
| --- | ---: | ---: | --- |
| Guest 001, seven-day spend in cents | 12,000 | 15,500 | A later correction changes 12,000 to 9,500; a late transaction adds 6,000. |
| Guest 001, seven-day transaction count | 1 | 2 | The late transaction becomes eligible in the retrospective view. |
| Guest 002, seven-day spend in cents | 18,000 | 0 | A later retraction removes the transaction. |
| Guest 002, seven-day transaction count | 1 | 0 | The retracted transaction no longer contributes. |
| Guest 003, credit score | 620 | null | A later winning revision moves the event beyond the decision; the older value is not resurrected. |

The fixture also contains an expired event, a future event known early, deterministic latest-value ties, and an entirely missing entity. The three quarantined records contain a noninteger value, a timestamp without a timezone, and an invalid revision.

The guided example uses an isolated snapshot of its accepted fixture facts. Earlier equivalent imports can supply those facts. If their owning batch also contains unrelated facts, or an existing version conflicts, the guided endpoint reports a conflict rather than silently mixing data. Use a fresh database for a clean demonstration. The query editor deliberately uses all published batches in the current ledger.

## The ordering that matters

1. Match the request's entity and feature.
2. In `as_known`, exclude revisions whose declared `known_at` is after the decision.
3. Choose the highest numeric revision for each `(source, record_id)`.
4. Exclude a winning retraction, a future event, or an event outside the lookback window.
5. Aggregate eligible records; preserve requests even when no record qualifies.

Resolving revisions after the event/window filters can bring a superseded value back to life. That failure has explicit regression tests. Lookback windows are `(decision - lookback, decision]`; timestamps are normalized to UTC integer microseconds. `latest` returns null for missing history; `sum` and `count` return zero.

**Availability is source-declared.** `known_at` is not the local receipt time and is not independently authenticated. A new import with a backdated `known_at` can change a fresh historical query. A saved run remains frozen to the batches in its manifest. This distinction is both documented and tested.

## Measured evidence

The suite contains **74 automated tests** covering storage, temporal SQL, independent-reference comparisons, API behavior, and CLI subprocesses. [Verification records](docs/verification.md) distinguish the standalone checks from historical upstream results. The standalone [GitHub Actions workflow](https://github.com/FurkanT06/knownthen/actions/workflows/knownthen.yml) runs on Python 3.11 and 3.12.

The default benchmark uses **12,000 revision rows, 6,000 logical records, two sources, 200 decision requests, and three feature specifications**. It verifies the original generated inputs against a separate Python reference in both modes, including all warmup and measured reports, then verifies both frozen replays.

| Measurement | Recorded local result |
| --- | ---: |
| Output cells checked per mode | 600 |
| Corresponding cells that differ between modes | 482 / 600 |
| Median `as_known` report | 485.260 ms |
| Median retrospective report | 519.847 ms |
| Fresh-database ingestion | 309.175 ms |

These are synthetic workload measurements on CPython 3.12.14 / SQLite 3.53.1 / Linux x86_64, AMD EPYC 9V74. Each query timing includes validation, connection and snapshot work, hashing, SQL execution, and manifest construction; it excludes persistence, HTTP, and rendering. Three measured trials follow one warmup per mode. The results are not an SLA or a comparison against another product.

Reproduce from this directory:

```sh
python scripts/benchmark.py --records 12000 --requests 200 --trials 3 --seed 20261130 --output benchmark-local.json
```

See [raw observations and hashes](docs/benchmark.json), [benchmark methodology](docs/benchmark.md), and [verification scope](docs/verification.md). The GitHub workflow checks Python 3.11 and 3.12 and runs a small independent-oracle benchmark on each.

## Design, source research, and résumé use

- [Architecture and engineering decisions](docs/architecture.md)
- [CSV, query, API, and CLI contracts](docs/contracts-and-api.md)
- [What was reverse engineered from GitHub](docs/reverse-engineering.md)
- [Independent correctness review](docs/design-review.md)
- [Résumé entries and interview walkthrough](docs/resume-and-interviews.md)

The research examined specific implementation and test files in Feast, Pandera, SQLMesh, and dlt. KnownThen is an original small implementation informed by those engineering patterns. It does not embed those projects or claim to replace them. Pinned source links, lessons, and upstream licenses are recorded in the research document.

## Provenance and reuse

This is the standalone source snapshot of KnownThen from `FurkanT06/engineering-lab`. Its original verification records are retained with their scope and provenance; links to the private upstream repository may require access. The code, tests, fixtures, and local instructions in this repository are self-contained.

The implementation was created with AI assistance. No open-source license grant has been added by this extraction. Public source visibility does not itself grant permission to redistribute or relicense the implementation. Upstream research references and their licenses are documented in [source research](docs/reverse-engineering.md).
