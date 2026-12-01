# Reorder Ledger

The contribution must address a measured missing capability: position-addressed mutations surviving sorted/reclustered layout rewrites without repeating the original query. Existing compaction maps, stable row IDs, compressed permutations, and random-access indexes are prior art. Attribute them. Never claim historical novelty or commercial adoption without evidence.

Correctness comes before retry avoidance. Capture provenance while moving actual rows; require a bijection over exactly the base live rows. Reconcile only captured layout changes and declared read/write sets. Refuse unknown logical changes, incompatible schemas, missing history/maps, stale heads, and corrupt blocks. Never bypass the catalog compare-and-swap. Do not claim arbitrary SQL serializability, malicious-writer resistance, or support for untested table versions.

Measure map construction, storage, random reads, rebase latency, full retry latency, and break-even concurrency. Include random reorderings, order-preserving inputs, duplicates, nulls, base deletes, multi-hop rewrites, actual conflicting writes, restart, and concurrent catalog commits. Compare a plain fixed-width map and a run map, not merely a strawman.
