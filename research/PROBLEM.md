# Problem and research gate — 1 December 2026

## The costly failure

Large analytical tables need physical reorganization to keep queries efficient. An already-computed position-addressed mutation can become uncommittable when its input files are rewritten, even though the maintenance job changed no logical row. Repeating the query wastes work. The challenge is especially sharp when a sort arbitrarily scatters rows: a file offset is no longer a simple relocated interval.

The [open Iceberg proposal #18020](https://github.com/apache/iceberg/issues/18020) discusses row-granular concurrency and explicitly leaves arbitrary reordering outside its offset-remap approach. It is a proposal by another contributor, not an endorsement or customer requirement for this project.

## Strong prior art, not a claimed first invention

- [Chris Douglas, Compaction Maps](https://cdouglas.github.io/posts/2026/08/compaction-maps), FORMATS 2026: records layout mappings to reconcile transactions rather than recompute them. Its published evaluation/prototype excludes re-sorting and Z-order, noting that an interval map can need one entry per row. The general reconciliation idea is theirs, not ours. Their [implementation](https://github.com/cdouglas/iceberg/tree/7596066e59d695b97fdab37363ddbf822f4aaec2) must be distinguished from our narrower codec baselines.
- [Delta #7407](https://github.com/delta-io/delta/issues/7407) includes an existing fork/prototype for order-preserving compactions, with explicit rejection of reclustering. This is overlapping work, not a missing solution to ordinary compaction.
- [Lance row ID lineage](https://github.com/lance-format/lance/blob/main/docs/src/format/table/row_id_lineage.md) already maintains stable IDs and maps them to current physical rows. A stable-ID system can address related problems and may be preferable. The target here is a captured rewrite of position-addressed Parquet data without requiring permanent row IDs or primary keys in user schemas.
- [Lance encoded row ID arrays](https://github.com/lance-format/lance/blob/main/rust/lance-table/src/rowids/encoded_array.rs) already encode integer offsets from a base. Frame-of-reference encoding, bit packing, run encoding, block hashes, and sparse reads are established techniques. None is presented as a new mathematical invention.
- [Iceberg's efficient column update proposal #15146](https://github.com/apache/iceberg/issues/15146) addresses wide-table feature/embedding write amplification through a new representation. Column-granular work and concurrency are not new concepts. This prototype still writes full v2 replacement rows; its projection receipts target avoiding repeated computation when logical input columns stayed unchanged. They do not implement that proposal or establish a first-ever semantic concurrency algorithm.
- [Amazon Redshift's October 2026 conflict-resolution report](https://aws.amazon.com/blogs/big-data/resolving-concurrent-write-conflicts-for-apache-iceberg-tables-in-amazon-redshift/) describes automatic operation/partition/file reconciliation and substantially reduced fleet conflict errors. Same-file changes still rerun under its documented boundary. This repository does not replace those existing mechanisms, demonstrate a Redshift integration, or infer demand from already-resolved fleet failures.

## Specific target to falsify

Capture arbitrary sorted rewrites over actual Parquet rows, emit an integrity-bound block-addressable relocation index, and transport prepared position mutations through multiple rewrites without rerunning their selection/computation. Preserve duplicate/null values and base deletions. Reject real read/write overlap, unknown logical history, malformed maps, schema changes, and concurrent stale catalog heads.

The map should remain near packed-array size for random permutations, collapse for contiguous relocation, and permit sparse rebase without loading the whole map. Map construction is additional work: its time and bytes must be included in the break-even calculation. A fast rebase that costs more overall than a retry is not a useful result for that workload.

The first integration is deliberately version-bounded and local. A successful prototype is evidence for this contract, not proof that nobody has ever built it, production readiness, or revenue. No customer validation has been obtained.

The additional projection contract is checked against actual selected old/new cells and equal row multiplicity. It allows interleaved output-column jobs only when their complete declared input view stays unchanged. This follows a standard equivalence argument; no claim to invent projection semantics, optimistic validation, or column-level concurrency is made.
