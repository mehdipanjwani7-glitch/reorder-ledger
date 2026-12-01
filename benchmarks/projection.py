"""Retain completed global feature jobs while other jobs write result columns.

The declared logical input projection is id/cohort/payload; digest is output.
Every preservation receipt is checked against actual source/replacement cells.
"""

import argparse
import importlib.metadata
import json
import platform
import shutil
import statistics
import sys
import tempfile
from pathlib import Path

import duckdb
from impact import engine_hash, fingerprint, fixture, query, timed
from pyiceberg.catalog.sql import SqlCatalog

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from reorder_ledger.iceberg import commit, compact_sorted, prepare


def run(rows, rounds, workers):
    if (
        rows >= 500_000
        and shutil.disk_usage(tempfile.gettempdir()).free < 3_000_000_000
    ):
        raise RuntimeError(
            "Large benchmark needs at least 3 GB free scratch space; use a dedicated runner."
        )
    connection = duckdb.connect(
        config={
            "memory_limit": "256MiB",
            "threads": "2",
            "max_temp_directory_size": "2GiB",
        }
    )
    connection.execute("LOAD iceberg")
    data = fixture(connection, rows)
    records = []
    for trial in range(rounds):
        with tempfile.TemporaryDirectory(prefix="reorder-projection-") as directory:
            root = Path(directory)
            catalog = SqlCatalog(
                "projection",
                uri=f"sqlite:///{root}/catalog.db",
                warehouse=str(root / "warehouse"),
            )
            catalog.create_namespace("projection")
            tables, batches, outputs = {}, {}, {}
            for arm in ("capture", "retry"):
                table = catalog.create_table(
                    f"projection.{arm}", data.schema, properties={"format-version": "2"}
                )
                table.append(data)
                tables[arm] = table
                batches[arm], outputs[arm] = [], []
                for worker in range(workers):
                    prefix = f"{worker:03x}"
                    positions, replacement = query(
                        connection, table, "analytics-features", prefix
                    )
                    if not positions:
                        raise ValueError(
                            "This fixture size did not select a nonempty shard."
                        )
                    batch = prepare(
                        table,
                        positions,
                        replacement=replacement,
                        scope="projection",
                        read_columns=["id", "cohort", "payload"],
                        preserve_columns=["id", "cohort", "payload"],
                    )
                    batches[arm].append(batch)
                    outputs[arm].append(replacement)
            sort_ms, sort_info = {}, {}
            for arm in ("capture", "retry") if trial % 2 == 0 else ("retry", "capture"):
                sort_info[arm], sort_ms[arm] = timed(
                    compact_sorted,
                    tables[arm],
                    ["cohort", "payload"],
                    rows_per_file=100_000,
                    capture_map=arm == "capture",
                )
            captured_ms, repeated_ms, commits = [], [], []
            # Each successful job changes digest on its own disjoint shard.
            # Its verified input projection stays the same, so later completed
            # global queries remain applicable without recalculation.
            for worker in range(workers):
                result, elapsed = timed(
                    commit, tables["capture"], batches["capture"][worker]
                )
                captured_ms.append(elapsed)
                commits.append(result)
            for worker in range(workers):
                selected, query_ms = timed(
                    query,
                    connection,
                    tables["retry"],
                    "analytics-features",
                    f"{worker:03x}",
                )
                assert sorted(selected[1].to_pylist(), key=lambda r: r["id"]) == sorted(
                    outputs["retry"][worker].to_pylist(), key=lambda r: r["id"]
                )
                fresh, prepare_ms = timed(
                    prepare,
                    tables["retry"],
                    selected[0],
                    replacement=selected[1],
                    scope="projection",
                    read_columns=["id", "cohort", "payload"],
                    preserve_columns=["id", "cohort", "payload"],
                )
                _, commit_ms = timed(commit, tables["retry"], fresh)
                repeated_ms.append(query_ms + prepare_ms + commit_ms)
            assert fingerprint(connection, tables["capture"]) == fingerprint(
                connection, tables["retry"]
            )
            captured_total = sort_ms["capture"] + sum(captured_ms)
            retry_total = sort_ms["retry"] + sum(repeated_ms)
            record = {
                "round": trial,
                "rows": rows,
                "workers": workers,
                "rows_per_shard": [len(b.deletes) for b in batches["capture"]],
                "capture_sort_ms": sort_ms["capture"],
                "ordinary_sort_ms": sort_ms["retry"],
                "instrumented_capture_ms": sort_info["capture"]["capture_ms"],
                "map_bytes": sort_info["capture"]["bytes"],
                "retained_commit_ms_per_worker": captured_ms,
                "retry_query_prepare_commit_ms_per_worker": repeated_ms,
                "retained_recovery_ms": sum(captured_ms),
                "repeated_recovery_ms": sum(repeated_ms),
                "retained_sort_and_recovery_ms": captured_total,
                "repeat_sort_and_recovery_ms": retry_total,
                "total_net_saved_ms": retry_total - captured_total,
                "map_bytes_read_per_commit": [c["map_bytes_read"] for c in commits],
                "matching_final_fingerprints": True,
                "source_cell_preservation_verified_on_prepare_and_commit": True,
                "feature_queries_repeated_during_retained_recovery": 0,
                "feature_queries_repeated_during_baseline_recovery": workers,
            }
            records.append(record)
            print(
                json.dumps(
                    {
                        "completed_round": trial + 1,
                        "retained_recovery_ms": sum(captured_ms),
                        "repeat_recovery_ms": sum(repeated_ms),
                        "net_saved_ms": record["total_net_saved_ms"],
                    }
                ),
                flush=True,
            )
    keys = [
        k
        for k, v in records[0].items()
        if isinstance(v, (int, float)) and k.endswith(("_ms", "_bytes"))
    ]
    return {
        "engine_sha256": engine_hash(),
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            **{
                p: importlib.metadata.version(p)
                for p in ("numpy", "pyarrow", "pyiceberg", "duckdb")
            },
        },
        "workload": {
            "rows": rows,
            "workers": workers,
            "rounds": rounds,
            "query": "Three exact integer rank features over all rows; disjoint hash-prefix output shards",
            "read_projection": ["id", "cohort", "payload"],
            "output_column": "digest",
            "mode": "Arrow capture; actual standard Iceberg v2 snapshots",
        },
        "median": {k: statistics.median(r[k] for r in records) for k in keys},
        "rounds": records,
        "limits": [
            "Synthetic local workload, not customer production or dollar savings",
            "Same query is repeated for independent output shards; an engine that shares computation may have a cheaper baseline",
            "A complete logical input projection must be supplied by the query engine; it is not inferred from SQL",
            "Preservation checks can read whole source row groups and are included in commit times",
            "Any input-column/membership change, overlapping write or unknown writer requires revalidation",
            "Warm filesystem; timings depend on hardware, caching, shard count and maintenance frequency",
            "Initial completed queries/preparation are common sunk work, excluded from both recovery totals",
            "The total comparison includes the physical sort and capture overhead; final wide-table fingerprints are probabilistic",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--out", default="benchmarks/projection-results.json")
    args = parser.parse_args()
    if (
        not 50_000 <= args.rows <= 2_000_000
        or not 1 <= args.rounds <= 7
        or not 2 <= args.workers <= 8
    ):
        parser.error("rows 50000..2000000, rounds 1..7, workers 2..8")
    result = run(args.rows, args.rounds, args.workers)
    Path(args.out).write_text(json.dumps(result, indent=2) + "\n")
