# Contributing

Start with [research/PROBLEM.md](research/PROBLEM.md) and [research/SPEC.md](research/SPEC.md). This project targets loss of prepared work across captured sorted rewrites, not arbitrary transaction conflict resolution.

High-value work includes engine-native provenance capture, version-bounded Spark/Iceberg integration, object-store range-read instrumentation, external-memory map verification, and independent adversarial history tests. A connector must preserve the query engine's own predicate/phantom checks and catalog atomicity.

For changes, provide a failing case, an independent oracle, and measured costs. Include adverse outcomes: cheap retries, fragmented maps, missing history, spill exhaustion, and genuine concurrent writes. Never delete uncertain commit artifacts to make a test pass. Never relax a validation just to avoid a retry.

Run the unit/integration tests and Ruff commands in the README. Enable `REORDER_VERIFY_DUCKDB=1` for the independent reader and `REORDER_LARGE_TESTS=1` for the actual spill test after installing the official DuckDB Iceberg extension. Use a dedicated scratch filesystem for larger experiments. Do not add customer data, credentials, generated tables, or private prepared batches to the repository.
