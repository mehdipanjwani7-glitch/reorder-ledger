# Reorder Ledger

**Keep a completed position-addressed update usable after its Iceberg table is sorted into new files.**

Reorder Ledger captures the movement of actual rows during an Arrow or spilling DuckDB rewrite, then transports an already-prepared mutation onto the new layout. User data needs no permanent row-ID column or unique primary key. Duplicate values and nulls retain their distinct physical identities.

This is an experimental **local, unpartitioned Iceberg v2 adapter**. It writes ordinary Iceberg manifests and Parquet position deletes, checked with PyIceberg and an independent DuckDB reader. It is not a Spark/Glue/Databricks plugin, a production release, or a demonstrated enterprise deployment.

## Why this problem matters

When maintenance reorganizes files, a long-running update can finish computing but fail to commit because its original file positions no longer exist. The application may need to repeat its scan and computation. [AWS documents these maintenance/write conflicts and application-level retries](https://aws.amazon.com/blogs/big-data/manage-concurrent-write-conflicts-in-apache-iceberg-on-the-aws-glue-data-catalog/).

General compaction reconciliation already exists in research and other systems. The narrower target here is **arbitrary sorted relocation**, a case explicitly excluded from the evaluated [Compaction Maps prototype](https://cdouglas.github.io/posts/2026/08/compaction-maps). [PROBLEM.md](research/PROBLEM.md) records the closest work, overlapping capabilities, and limits on any novelty claim. This repository does not establish that nobody has implemented the idea elsewhere.

```mermaid
flowchart LR
    Q[Query computes update] --> P[Immutable prepared output]
    S[Sort rewrites table files] --> M[Captured relocation index]
    P --> R[Rebase original row references]
    M --> R
    R --> V[Validate history and read set]
    V --> C[Catalog compare-and-swap]
```

## Run a real two-sort example

Python 3.11+. Clone this repository; the package is not on PyPI.

```sh
git clone https://github.com/mehdipanjwani7-glitch/reorder-ledger.git
cd reorder-ledger
python -m pip install '.[external,verify]'
python -m reorder_ledger demo --dir /tmp/reorder-ledger-demo
```

The command creates a **new** synthetic table, prepares three replacement rows, sorts the table twice, reopens the catalog and saved batch, commits the original output, and compares the complete resulting row multiset with an independent oracle. It refuses an existing demo directory.

Use the external-sort capture path:

```sh
python -m reorder_ledger demo --dir /tmp/reorder-ledger-external --external
```

The reported `replacement_recomputed_after_sort: false` describes this actual program path. It does not simulate or call an AI model.

## Integrating the transport boundary

```python
from reorder_ledger.iceberg import prepare, compact_sorted, commit

# Your query engine has already computed these from the captured table snapshot.
# selected_positions: [(immutable_source_file_path, physical_row_number), ...]
# replacement_rows: a PyArrow table containing the completed update output.
batch = prepare(table, selected_positions, replacement=replacement_rows)

compact_sorted(table, ["customer_group", "event_time"])

# The original computation is retained. Current metadata and map ranges are read.
result = commit(table, batch)
```

`prepare()` uses the table object's captured metadata; refreshing it after the query but before preparing the batch would misidentify the query's base. The caller must keep selection, input snapshot, and output together. `commit()` refreshes and validates on every attempt.

Three explicit contracts prevent broad claims about SQL concurrency:

- **`layout-only` (default):** intervening transitions must be retained, captured layout rewrites. Any logical mutation or unknown operation requires query-level revalidation/retry. This supports retaining a completed deterministic query across pure reorganizations, including computations with global dependencies.
- **`position-readset`:** the caller supplies the complete explicit physical row read set. Captured position mutations on disjoint rows may interleave, but any changed/deleted read row blocks the batch. This is not a predicate/range/phantom validator. A query engine must keep responsibility for those semantics.
- **`projection`:** the query engine declares its complete logical input columns. Other updates may interleave only if actual source/replacement cell comparisons establish that those columns and row multiplicity stayed unchanged. This permits result-column workers to retain global feature computations over unchanged input columns. Changed inputs, membership changes, unknown writers, and overlapping writes still block it. Physical-order-dependent or nondeterministic queries are outside this contract.

For a feature worker that reads `text`/`language` and writes an embedding/result column:

```python
batch = prepare(
    table, selected_positions, replacement=replacement_rows,
    scope="projection",
    read_columns=["text", "language"],
    preserve_columns=["text", "language"],
)
```

`preserve_columns` is verified from actual selected source cells and replacement data at preparation and again from immutable files at commit. A false declaration in serialized JSON cannot create a valid receipt. These checks can read full source row groups; their I/O belongs in the cost comparison. This preserves completed computation; it does not implement Iceberg column files or eliminate full-row write amplification.

Schema/table changes, missing history/maps, corrupt blocks, genuine read/write conflicts, unsupported delete formats, incompatible physical field IDs, and exhausted catalog retries produce errors. There is no guessed-position or unconditional-commit fallback.

## Index and capture design

- A captured bijection maps every base live physical row to exactly one output position. Base-deleted rows remain absent. Origins travel with rows through the actual sort and are omitted from the user schema.
- Fixed-size source-position blocks choose missing, contiguous affine, run, or frame-of-reference bit-packed encoding. Random permutations stay near packed-array size rather than requiring a rich interval record per row.
- A trusted catalog summary binds the metadata/index SHA-256 root. That authenticated index contains each block's hash. Rebase reads and verifies only requested payload blocks; it need not read every mapping value.
- Capture records bind table UUID, parent snapshot, schema digest, and exact input/output file identities. The rebaser also compares them with the actual snapshot manifests.
- Catalog publication uses real table-UUID and branch-head assertions. A competing commit causes the original batch to be rebased again. Repeating an operation whose identity/digest is already in retained ancestor history does not append its output twice.

These apply established encoding, hashing, and concurrency techniques. [SPEC.md](research/SPEC.md) gives the invariants and trust boundary.

## Measure the full cost

The [v0.1.0 experimental release](https://github.com/mehdipanjwani7-glitch/reorder-ledger/releases/tag/v0.1.0) contains raw measurements, a report with adverse cases and provenance, installable archives, and SHA-256 checksums.

```sh
python -c "import duckdb; duckdb.connect().execute('INSTALL iceberg')"
REORDER_VERIFY_DUCKDB=1 REORDER_LARGE_TESTS=1 \
  python -m unittest discover -s tests -v
python benchmarks/impact.py --rows 1000000 --rounds 5 \
  --workload hash-prefix --out /tmp/reorder-hash.json
python benchmarks/impact.py --rows 1000000 --rounds 5 \
  --workload analytics-features --out /tmp/reorder-features.json
python benchmarks/projection.py --rows 1000000 --rounds 3 \
  --workers 3 --out /tmp/reorder-projection.json
python benchmarks/index_baselines.py --rows 200000 \
  --out /tmp/reorder-index-baselines.json
```

The impact harness creates two actual Iceberg tables from identical data. One retains its pre-sort output through a map; the other rejects its obsolete batch and repeats the same original query against the new layout. It verifies equal selected outputs and equal final table fingerprints. Small-case tests compare exact row multisets.

The separate index experiment writes actual dense uint64 and 16-byte interval representations, verifies every baseline address, and reports their payload sizes alongside the complete authenticated index. It includes contiguous relocation, base deletions, and random permutation. An interval record wins on contiguous inputs. Baseline payloads omit provenance/integrity metadata and their lookups use loaded arrays; these are representation comparisons, not speed comparisons against another project's implementation.

**Map construction is additional work.** The harness includes capture cost, complete sort timings, rebase/commit time, repeat query/output-writing time, and the break-even point. Cheap queries can be faster to repeat. The retained exploratory cheap-hash result demonstrates that tradeoff; it must not be marketed using only the fast rebase phase. Measurements are synthetic local runs, not cloud costs, customer savings, or adoption.

The Arrow compactor materializes row bodies. `compact_external()` uses DuckDB's disk-spilling sort and bounded Arrow output batches, with explicit memory/spill settings. Its disk-backed relocation array and final integer verification still have costs proportional to row count. Neither path is a demonstrated terabyte-scale distributed compactor. Current capture budget: 10 million source rows.

## Operational scope

Local files and an actual SQLite-backed PyIceberg catalog are the tested deployment. PyIceberg's lower-level writer helpers are pinned to version 0.12.0. Iceberg v3/v4 lineage/DVs, partition evolution, schema projection, Spark/Flink query-plan hooks, object-store immutable-version checks, distributed catalogs, and production recovery/GC are not implemented here.

Source/output objects must be immutable, and the writer/catalog must be trusted. A hash does not prove a malicious writer preserved row values. Failed/unknown commits may leave unreferenced artifacts; this prototype does not delete files that might belong to a retained or uncertain commit. See [SECURITY.md](SECURITY.md).

[Commercial hypothesis and pilot gates](research/COMMERCIAL.md) describe a possible integration business. No customer, revenue, willingness to pay, or universal superiority has been demonstrated.

## Development

```sh
python -m unittest discover -s tests -v
uvx ruff@0.17.6 check reorder_ledger tests benchmarks
uvx ruff@0.17.6 format --check reorder_ledger tests benchmarks
uv build
```

MIT © Muhammad Mehdi. See [CONTRIBUTING.md](CONTRIBUTING.md).
