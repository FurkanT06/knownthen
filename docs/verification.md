# Verification record

This record preserves historical observations from the original `engineering-lab` project. Historical upstream links can require access to that private repository. The standalone repository includes the same implementation and a separately adapted workflow; upstream results are not presented as runs of this new repository.

## Standalone extraction checks — December 1, 2026

Executed from the new repository root on the local CPython 3.12 runtime:

- `python -m unittest discover -s tests -v`: **all 74 tests passed in 2.380 seconds**.
- `node --check knownthen/static/app.js`: passed.
- The CI-sized benchmark (`--records 256 --requests 16 --trials 1 --seed 7`) matched the independent reference for all **48 output cells per mode**, and both frozen replays matched. All inputs were synthetic.
- `python -m pip wheel --no-deps --no-build-isolation .`: built `knownthen-1.0.0-py3-none-any.whl`; packaged SQL and browser assets were checked.

The extraction leaves the Python, SQL, JavaScript, test, fixture, and dependency files unchanged. Only repository presentation, local ignore rules, documentation links, and workflow paths were adapted. These local observations do not claim that a new GitHub Actions run has completed; consult the standalone workflow's run history below for its current status.

## Historical local verification — November 30, 2026

### Automated tests

Executed from the project root (the `knownthen/` subdirectory in the original monorepo):

```sh
python -m unittest discover -s tests -v
```

Observed result: **74 tests passed in 2.040 seconds** on the local CPython 3.12.14 runtime. Elapsed time is an observation, not a stable assertion.

| Suite | Tests | Evidence |
| --- | ---: | --- |
| `test_store.py` | 20 | Typed contracts, UTC precision, schema/row errors, conflict completeness, duplicates, strict withholding, real transaction rollback, concurrent delivery, reopen, immutable runs, pagination. |
| `test_query.py` | 22 | Numeric revision order, late arrivals/retractions, future/expired correction traps, lookback boundaries, ties, missing rows, replay/version integrity, complete contributors, aggregation-aware explanations. |
| `test_properties.py` | 11 | Sixteen seeded histories in both modes against the independent oracle, permutations/partitioning, both clocks, source identities, missing entities, frozen snapshots, backdated knowledge. |
| `test_interfaces.py` | 16 | Real ASGI lifespan and CLI subprocesses, ingest/query/explain/export/replay, reopen, strict gates, error responses, request byte limits including chunks, host checks, output protection, CRLF and invalid-database regressions. |
| `test_demo.py` | 5 | Clean/repeated demo, prior CRLF/reordered receipt, actual batch ownership, explicit isolation conflicts without overwriting facts. |

The reference model imports no production helpers and executes no SQL. The generated differential tests and benchmark supply original dictionaries before ingestion. Hand-calculated fixtures cover semantic boundary cases independently of the generator.

The local Starlette version emits a deprecation notice about its `httpx` TestClient compatibility path. The pinned test dependency works and the tests pass; no warning is suppressed. Dependency versions used for this release are listed in `constraints.txt`.

## Reproducible benchmark

The default benchmark completed with 12,000 accepted revision rows, 200 requests and three specifications. Both modes matched the independent oracle across 1,200 output cells in total, and both frozen replays matched. Every warmup and measured report is checked. After the explanation refinement, the default workload was reconstructed again: input/output/SQL hashes, run IDs, and changed-cell counts still matched the recorded artifact.

See [benchmark.md](benchmark.md) for methodology and [benchmark.json](benchmark.json) for every observation, workload count, runtime detail, and fingerprint. The small CI workload also passed locally.

## Packaging and interface checks

A wheel was built successfully with `python -m pip wheel --no-deps --no-build-isolation .`, and its SQL, HTML, CSS, JavaScript, and favicon assets were inspected. JavaScript syntax was checked with `node --check knownthen/static/app.js`. The API tests exercise the actual persistent service; separate HTTP smoke checks verified the dashboard, referenced asset routes, and OpenAPI schema. A static check found no duplicate HTML IDs or missing JavaScript-to-ID bindings.

Browser visual and click-through verification could not be completed in this workspace: the local browser executable was unavailable and the cloud preview could not access the loopback service. No browser screenshot or completed visual QA is claimed. The responsive dashboard implementation is included; the verified service/CLI can be demonstrated independently.

## Standalone CI configuration

The repository includes [KnownThen checks](../.github/workflows/knownthen.yml): Python 3.11 and 3.12, dependency constraints, the full suite, JavaScript syntax, and a small independently checked benchmark. Each matrix job preserves its benchmark JSON as a workflow artifact. The workflow runs from this standalone repository's root. Current runs are listed on [this repository's Actions page](https://github.com/FurkanT06/knownthen/actions/workflows/knownthen.yml).

## Historical upstream CI

Verified source commit: [`71defc99c7a8bd8c555b3e488201301f96e9d175`](https://github.com/FurkanT06/engineering-lab/commit/71defc99c7a8bd8c555b3e488201301f96e9d175). All 38 uploaded file blob hashes were checked against the staged local files with zero mismatches.

| Workflow / job | Observed result |
| --- | --- |
| [KnownThen checks — Python 3.11](https://github.com/FurkanT06/engineering-lab/actions/runs/46505548349/job/142154699207) | 74 tests passed in 4.068 s; constrained installation, JavaScript syntax, independent-oracle benchmark, and artifact upload passed. |
| [KnownThen checks — Python 3.12](https://github.com/FurkanT06/engineering-lab/actions/runs/46505548349/job/142154698548) | 74 tests passed in 4.230 s; constrained installation, JavaScript syntax, independent-oracle benchmark, and artifact upload passed. |
| [Existing Engineering checks](https://github.com/FurkanT06/engineering-lab/actions/runs/46505548377) | Existing JavaScript tests, build, artifact validation, and benchmark all passed. |

Both benchmark artifacts were confirmed present, with 14-day retention. The source and versioned local benchmark remain in the repository after those transient workflow artifacts expire. The follow-up documentation commit records these results without changing the tested Python/SQL implementation.

## Review fixes included

- Preserve raw CSV line endings so CLI byte fingerprints match the file received through other adapters.
- Return a structured CLI error for an existing non-SQLite database file without changing that file.
- Treat very large quarantine offsets as empty pages rather than overflowing a SQLite integer bind.
- Resolve the actual owners of fixture facts before freezing the guided-demo snapshot; fail explicitly if isolation is impossible.
- Infer comparison reasons from changed aggregation contributions, so an irrelevant value correction cannot explain a changed record count.
- Keep explanation/quarantine pagination separate from complete contributor and failure sets; discard stale interface evidence responses after a newer selection.

These checks establish the documented local behavior. They do not establish production security, distributed consistency, model accuracy, external adoption, or universal performance.
