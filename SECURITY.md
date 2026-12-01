# Trust and correctness boundary

Reorder Ledger is a local research prototype that writes new Iceberg snapshots. The tested catalog is SQLite/PyIceberg; source tables are unpartitioned format v2. It has no network service, credential handling, production authentication, cloud authorization, or external security audit.

The capture writer, query engine, catalog, and local filesystem operator are trusted. File paths identify immutable objects under Iceberg's normal contract. Full source/output hashes are recorded at capture, but rebase does not reread all source data to defeat an operator who mutates immutable files. The expected index root must come from trusted commit metadata, not from the same untrusted map being checked. A block hash detects corruption relative to that root; it does not prove semantic row preservation against a malicious writer/catalog.

Capture accepts only a bijection over the explicit base live rows. Physical field IDs/types must match the current schema; names alone do not establish identity. Default mutations cross only captured layout transitions. Explicit position-readset mode relies on a complete caller-supplied read set. The library does not infer SQL predicate dependencies, protect against phantoms, validate external data/model changes, or claim arbitrary SQL serializability.

Every publication retains the actual catalog compare-and-swap. A failed/unknown commit must never be treated as permission to force a write. Mutation IDs provide retained-history idempotency, not an external durable transaction coordinator. Missing/expired ancestry requires revalidation. Branch rollback, hostile metadata edits, snapshot expiration, and inaccessible maps can prevent replay.

The adapter writes immutable prepared outputs, map files, manifests, and delete files before publishing. A failed attempt can leave orphan files. They are deliberately retained because an unknown commit outcome may still reference them. The prototype does not implement production reconciliation or garbage collection. Use the engine/catalog's authoritative recovery and retention rules before deleting objects.

The external sort has configurable memory and spill budgets plus a filesystem reserve. Those bound the DuckDB sort and scratch usage, not total Python RSS, all output data, or future retained snapshots. Map sealing still needs integer arrays proportional to the configured row budget. Resource exhaustion raises an error and publishes no new snapshot from that failed path.

No hidden raw-context, approximate-position, or unchecked commit fallback exists. Do not present this prototype as an enterprise security certificate or deploy it as a replacement for an engine's validation without independent review.
