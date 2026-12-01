# Independent correctness review

KnownThen reconstructs features from declared event and knowledge timestamps.
It is a local SQLite service with bounded inputs. Its claims concern the stated
model and tested behavior; they do not establish production deployment,
distributed consistency, model accuracy, or business impact.

## The ordering that determines correctness

For each request, `as_known` first considers revisions whose declared `known_at`
is at or before the decision. `event_time` ignores that visibility restriction.
Both modes then select the highest numeric revision per `(source, record_id)`.
Only after selecting that revision may the query discard a retraction, a future
event, or an expired event. Filtering event time before resolving revisions can
resurrect a superseded value. A tombstone is a winning revision, not merely a row
to ignore while looking for an older upsert.

The lookback interval is `(decision - lookback, decision]`; its lower endpoint
is exclusive. Timestamp calculations use integer microseconds, including the
one-microsecond boundary cases. Sources are independent namespaces. Two sources
using the same record ID are two logical records and can both contribute.

For `latest`, eligible records are ordered by event time, knowledge time and
revision descending, then source, record ID and fact hash ascending. The final
hash fallback cannot distinguish two valid rows with an otherwise identical
unique version key; tests exercise each earlier tie component that can affect a
valid result. `latest` is null when there is no contributor; `sum` and `count`
are zero. Missing entities must remain in the result.

## Independent reference model

`tests/oracle.py` provides `evaluate_rows(facts, requests, specs, mode)`. It uses
Python loops, dictionaries and standard-library datetime arithmetic. It imports
no production modules, does not execute SQL, and does not call query or hashing
helpers. It accepts integer timestamp facts returned by `Ledger.rows()` or the
equivalent ISO input records. It deliberately returns semantic rows only.

The differential tests normally supply the original generated input records,
not a query-derived intermediate table. This also catches an accepted fact
silently disappearing before querying. The model is a reference implementation,
not a proof: hand-calculated boundary and revision examples constrain shared
misinterpretations, and the generated tests cover only finite seeded histories.

## Verification responsibilities

The independent property suite checks:

- Sixteen fixed, bounded histories against the reference in both modes, with
  revisions, retractions, negative integer values, out-of-order receipt, both
  time axes, timezone normalization, multiple sources and missing entities.
- For conflict-free valid histories, input reordering and batch partitioning
  preserve semantic results and the canonical fact-input/output hashes.
  Different batch manifests may legitimately produce different run IDs.
- Identical delivery and reordered duplicate delivery add no facts; reopening a
  file-backed ledger preserves results.
- Inclusive knowledge cutoffs and exclusive TTL lower bounds at microsecond
  resolution, and resolution of revisions before any event/window exclusions.
- Future-known revisions, retractions and new records cannot change an existing
  historical `as_known` value when the same decision time is requested.
- A persisted run replays its frozen batch snapshot after later ingestion.
- Request/spec permutations preserve canonical manifests and run identity.
- Mode comparison uses the same batch snapshot and reports exactly those cells
  whose values differ, with no comparison count inflated by missing entities.

The storage and focused query suites separately own contract failures,
quarantine membership, transaction rollback, concurrent duplicate imports,
explanation details and API limits. No benchmark result or passing-test count is
asserted in this document; use the actual command output and benchmark artifact
for those measurements.

Run the independent suite from the project directory with:

```sh
python -m unittest tests.test_properties -v
```

## What historical availability means here

`known_at` is a source declaration, not independent proof that a production
system possessed a fact at that time. The service records receipt time
separately. A newly received row may claim an earlier `known_at`; querying the
current ledger can then change a historical `as_known` answer. This is expected
under the declared model and has an explicit test. The original persisted run
does not change: replay selects its immutable batch snapshot.

Consequently, describe a result as reproducible **under declared knowledge
timestamps and the saved snapshot**. Do not claim the service retrospectively
certifies real-world feature availability. Hashes detect content changes under
the manifest scheme; they are not signatures or evidence of an external trusted
timestamp.

## Evaluation and maintenance cautions

Benchmark data must remain labeled synthetic. Record the generator seed,
workload shape, hardware/runtime and raw timing observations. Verify benchmark
rows with the independent reference before reporting a performance measurement.
Keep correctness failures visible even if a query is fast. Do not tune the
reference model to agree with SQL without first resolving the intended behavior
in a hand-calculated fixture and the interface contract.

Changing revision, window, tie or timestamp semantics requires an explicit
engine/query version change and a replay mismatch, rather than silently
reinterpreting an old run. Keep receipt metadata out of semantic output hashes,
and retain all quarantine decisions even when the interface displays a sample.
