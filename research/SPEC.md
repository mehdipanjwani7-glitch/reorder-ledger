# Capture and rebase contract

## Logical equivalence under a captured layout

Let L be the set of live source physical positions at a retained snapshot. A captured layout rewrite constructs a bijection π from L to all destination positions. Its writer transports each row value with its origin, preserving duplicates as separate positions, and discards only base-deleted positions.

For a position-addressed mutation deleting D ⊆ L and appending already-computed immutable rows A, applying π(D) to the rewritten layout and appending A produces the same logical row multiset as applying D and A to the original layout. Composing retained bijections gives the same result across multiple rewrites. This argument assumes the capture writer actually preserves the row values; a hash cannot prove that against a malicious writer.

This contract is narrower than arbitrary SQL serializability. Default `layout-only` batches refuse all intervening logical changes. An explicit `position-readset` batch can cross this adapter's position mutations only when every declared read row remains live after remapping. The caller must declare a complete read set and retain any predicate, range, phantom, external-input, or business-action validation performed by its query engine.

`projection` scope declares a complete logical column projection P used by a deterministic, physical-order-independent query. An intervening one-for-one replacement that leaves every P cell unchanged preserves the entire projected table multiset, so it preserves that query's input. The adapter compares actual selected source and replacement cells, both during preparation and from immutable files at commit, before publishing field-ID preservation receipts. All pending write positions must still be live. Membership changes, changes to any input field, unknown writers, or an overlapping write require revalidation. This is a conditional equivalence argument, not automatic inference of a SQL query's dependencies.

Every receipt also binds its exact child/parent snapshot IDs, table UUID, and schema digest. Copying an old receipt into an ordinary append cannot disguise a logical change. Preservation checks may read complete source row groups, which can be a substantial cost. Row values are still written using standard full-row v2 replacements; no efficient-column-update format is implemented.

## Capture

Both compactors read complete live data-file sets. Physical Arrow schemas must map to the current Iceberg schema by field ID and type. A drop/re-add under the same name therefore cannot copy the old field's values into a newly identified field. Partitioned or incompatible schema projections are refused.

The Arrow path filters existing position deletes, carries temporary global source positions through `sort_indices`/`take`, and writes the selected rows through the pinned PyIceberg writer. The external path uses a DuckDB sort with complete file/row provenance, anti-joins base deletes, streams Arrow batches, rejects repeated/out-of-range origins, and fills a disk-backed inverse array. A sealed index must cover exactly the base live positions and bijectively cover every output row.

User columns contain no added origin IDs. The map includes table UUID, parent snapshot, schema digest, immutable source/output paths, row counts, sizes, and capture-time content hashes. At replay, these file boundaries are checked against the actual parent/child snapshot manifests. Mutable or hostile file storage is outside this contract; all data bytes are not rehashed at replay.

## Binary index v1

The prefix is little-endian `<8sII`: magic `RLDMAP01`, JSON metadata length, index byte length. Metadata is canonical JSON. Every block descriptor is `<QIHBBQ32s`: payload-relative offset, length, source count, codec, bit width, base, and SHA-256 payload hash.

Source blocks cover 1024 consecutive global source positions, except the last. The index must have exactly the expected block count, canonical contiguous payload offsets, legal codec lengths, and no trailing/truncated file bytes. The expected root, stored in trusted catalog commit metadata, is SHA-256(prefix || metadata || descriptors). It authenticates the per-block hashes, permitting payload-range verification without reading all mapping values.

- Codec 0: every source position in the block is already absent.
- Codec 1: destination `base + inner_position`, requiring no payload.
- Codec 2: nonoverlapping `(source_start:uint16, count:uint16, destination_start:uint64)` contiguous runs; absent intervals remain missing.
- Codec 3: missing is encoded as zero and destination d as d+1; subtract a block base and pack the nonnegative values at the exact required bit width. Lookup reads the corresponding bits and restores the value.

Selected positions are grouped by block so each touched payload is read once per resolution call. Returned positions preserve request order, including duplicates. Bounds and payload hashes are checked before returning the resolved batch. Corruption in an untouched block need not be read or detected by a sparse query.

Current budgets include 100 million rows per index, 10 million source rows per capture adapter, 100,000 explicit read/write positions per mutation, bounded metadata/index sizes, and 128 retained history hops. These are implementation budgets, not demonstrated production scale. The codecs, frame-of-reference packing, integrity trees, and permutation representation techniques are established prior art.

## Publication and replay

The adapter writes standard v2 data/delete manifests and a manifest list. Existing/deleted entries retain sequence identities; new entries inherit the new snapshot sequence. A position mutation replaces the current position-delete file set with an explicit union and adds its immutable prepared output files. A rewrite consumes the base delete set and replaces all old data files with captured outputs.

`catalog.commit_table` receives both the table UUID assertion and the exact `main` branch snapshot assertion. A conflicting head never permits an unconditional write. The retry path refreshes and replays the ORIGINAL batch through the new retained history. Query computation is not rerun inside commit. Unknown commit-state exceptions propagate rather than triggering an unsafe blind retry.

Mutation identity plus a digest binds its base, source positions, prepared-file hashes, and validation scope. If that exact identity/digest already occurs in retained ancestor history, replay reports the prior commit. Expired history, rollback off ancestry, unsupported operations, corrupt/missing maps, and changed read rows require revalidation or fail.

## Memory, I/O, and exclusions

The Arrow capture holds row bodies in memory. The external capture's DuckDB sort spills within configured limits and returns bounded Arrow batches. Its inverse array is disk backed; map sealing still allocates O(N) integer validation arrays, and delete metadata can also grow with the table. A sort memory limit is not a bound on total Python RSS or all output storage. Scratch pressure/partial failures publish no successful snapshot from that path but may leave unreferenced files.

The prototype supports local immutable files and an unpartitioned v2 table using PyIceberg 0.12.0. It does not implement distributed Spark/Flink capture, object-store version semantics, v3/v4 row lineage/deletion vectors, general schema evolution, multi-table transactions, predicate extraction, forward compaction rebasing, automatic garbage collection, or production availability guarantees.

See [PROBLEM.md](PROBLEM.md) for direct prior art and [SECURITY.md](../SECURITY.md) for the trusted-operator boundary.
