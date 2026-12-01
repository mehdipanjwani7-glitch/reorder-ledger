"""Paired local Iceberg experiment. Synthetic workload, no cloud-cost claims."""

import argparse
import hashlib
import importlib.metadata
import json
import math
import platform
import shutil
import statistics
import sys
import tempfile
import time
from pathlib import Path

import duckdb
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.manifest import ManifestContent

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from reorder_ledger.errors import Conflict
from reorder_ledger.iceberg import (
    commit,
    compact_sorted,
    delete_positions,
    entries,
    prepare,
    rebase,
)


def timed(function, *args, **kwargs):
    start = time.perf_counter()
    value = function(*args, **kwargs)
    return value, (time.perf_counter() - start) * 1000


def engine_hash():
    return hashlib.sha256(
        b"".join(
            p.name.encode() + b"\0" + p.read_bytes()
            for p in sorted((ROOT / "reorder_ledger").glob("*.py"))
        )
    ).hexdigest()


def fixture(connection, rows):
    return connection.sql(
        """
        SELECT i::BIGINT AS id, ((i*7919)%4096)::BIGINT AS cohort,
               md5(i::VARCHAR) || md5((i+1)::VARCHAR) || md5((i+2)::VARCHAR) || md5((i+3)::VARCHAR) AS payload,
               ''::VARCHAR AS digest
        FROM range(?) t(i)
    """,
        params=[rows],
    ).to_arrow_table()


def query(connection, table, workload="hash-prefix", prefix="000"):
    """A deterministic logical-column query with physical output addresses.

    This is not a claim to infer a complete SQL read set. The default layout-only
    mutation refuses any logical commit between its base and the current head.
    """
    paths = [e.data_file.file_path for e in entries(table)[ManifestContent.DATA]]
    masks = delete_positions(table)
    pairs = [(p, pos) for p, positions in masks.items() for pos in positions]
    connection.register(
        "__benchmark_deleted",
        pa.table(
            {
                "file": pa.array([p for p, _ in pairs], type=pa.string()),
                "pos": pa.array([pos for _, pos in pairs], type=pa.int64()),
            }
        ),
    )
    # Keep physical addresses, but apply the actual Iceberg position deletes
    # BEFORE windowing/predicates. Raw Parquet includes retired row versions.
    connection.sql(
        """
        SELECT s.* FROM read_parquet(?,filename=true,file_row_number=true) s
        ANTI JOIN __benchmark_deleted d ON s.filename=d.file AND s.file_row_number=d.pos
    """,
        params=[paths],
    ).create_view("__benchmark_rows", replace=True)
    sql = (
        """
        SELECT filename, file_row_number, id, cohort, payload, sha256(payload) AS digest
        FROM __benchmark_rows
        WHERE starts_with(sha256(payload), '000')
    """
        if workload == "hash-prefix"
        else """
        WITH ranked AS (
            SELECT *, row_number() OVER (ORDER BY payload,id) AS global_rank
            FROM __benchmark_rows
        )
        SELECT filename,file_row_number,id,cohort,payload,'rank:'||global_rank::VARCHAR AS digest
        FROM ranked WHERE id%4096=0
    """
    )
    if workload == "analytics-features":
        sql = """
            WITH ranked AS (
                SELECT *,
                    row_number() OVER (ORDER BY (id*104729)%1000003,payload) AS amount_rank,
                    row_number() OVER (ORDER BY payload,id) AS payload_rank,
                    row_number() OVER (PARTITION BY cohort ORDER BY (id*104729)%1000003,payload) AS cohort_rank
                FROM __benchmark_rows
            )
            SELECT filename,file_row_number,id,cohort,payload,
                'amount:'||amount_rank::VARCHAR||',payload:'||payload_rank::VARCHAR||',cohort:'||cohort_rank::VARCHAR AS digest
            FROM ranked WHERE starts_with(sha256(payload),'000')
        """
    if workload in ("hash-prefix", "analytics-features"):
        sql = sql.replace("'000'", "?")
        parameters = [prefix]
    else:
        parameters = []
    rows = connection.execute(sql, parameters).fetchall()
    positions = [(path, pos) for path, pos, *_ in rows]
    replacement = pa.Table.from_pylist(
        [dict(zip(["id", "cohort", "payload", "digest"], r[2:])) for r in rows]
    )
    return positions, replacement


def fingerprint(connection, table):
    return connection.execute(
        """
        SELECT count(*), sum(id)::VARCHAR, bit_xor(hash(id,cohort,payload,digest))::VARCHAR
        FROM iceberg_scan(?)
    """,
        [table.metadata_location],
    ).fetchall()[0]


def run(rows, rounds, workload="hash-prefix", external=False):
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
    data, generate_ms = timed(fixture, connection, rows)
    records = []
    for trial in range(rounds):
        with tempfile.TemporaryDirectory(prefix="reorder-impact-") as directory:
            root = Path(directory)
            catalog = SqlCatalog(
                "impact",
                uri=f"sqlite:///{root}/catalog.db",
                warehouse=str(root / "warehouse"),
            )
            catalog.create_namespace("impact")
            tables = {}
            for arm in ("capture", "retry"):
                t = catalog.create_table(
                    f"impact.{arm}", data.schema, properties={"format-version": "2"}
                )
                # The same actual input rows and schema go into each arm.
                t.append(data)
                tables[arm] = t
            initial_results, initial_ms = timed(
                query, connection, tables["capture"], workload
            )
            positions, replacement = initial_results
            if not positions:
                raise ValueError(
                    "Use at least 10000 rows so the fixed predicate selects rows."
                )
            batch, prepare_ms = timed(
                prepare, tables["capture"], positions, replacement=replacement
            )
            # Also capture an actual pre-rewrite retry-arm batch; the missing-map
            # boundary below must reject it rather than merely assuming a retry.
            old_positions, old_replacement = query(
                connection, tables["retry"], workload
            )
            old_batch = prepare(
                tables["retry"], old_positions, replacement=old_replacement
            )
            before = fingerprint(connection, tables["capture"])
            source_bytes = sum(
                e.data_file.file_size_in_bytes
                for e in entries(tables["capture"])[ManifestContent.DATA]
            )
            timings, infos = {}, {}
            compactor = compact_sorted
            extra = {}
            if external:
                from reorder_ledger.external import compact_external

                compactor = compact_external
                extra = {"memory_limit_mb": 64, "spill_limit_mb": 2048}
            for arm in ("capture", "retry") if trial % 2 == 0 else ("retry", "capture"):
                infos[arm], timings[arm] = timed(
                    compactor,
                    tables[arm],
                    ["cohort", "payload"],
                    rows_per_file=min(100_000, max(1, rows // 4)),
                    capture_map=arm == "capture",
                    **extra,
                )
            assert fingerprint(connection, tables["capture"]) == before
            assert fingerprint(connection, tables["retry"]) == before
            try:
                rebase(tables["retry"], old_batch)
            except Conflict:
                rejected = True
            else:
                raise AssertionError(
                    "Uncaptured layout unexpectedly accepted an obsolete batch"
                )
            _, captured_validation_ms = timed(rebase, tables["capture"], batch)
            accepted, captured_commit_ms = timed(commit, tables["capture"], batch)
            retry_query, retry_query_ms = timed(
                query, connection, tables["retry"], workload
            )
            assert sorted(retry_query[1].to_pylist(), key=lambda r: r["id"]) == sorted(
                replacement.to_pylist(), key=lambda r: r["id"]
            )
            retry_batch, retry_prepare_ms = timed(
                prepare, tables["retry"], retry_query[0], replacement=retry_query[1]
            )
            _, retry_commit_ms = timed(commit, tables["retry"], retry_batch)
            after = fingerprint(connection, tables["capture"])
            assert after == fingerprint(connection, tables["retry"])
            record = {
                "round": trial,
                "rows": rows,
                "mutated_rows": len(positions),
                "source_parquet_bytes": source_bytes,
                "initial_query_ms": initial_ms,
                "initial_prepare_ms": prepare_ms,
                "captured_sort_total_ms": timings["capture"],
                "ordinary_sort_total_ms": timings["retry"],
                "instrumented_capture_work_ms": infos["capture"]["capture_ms"],
                "paired_sort_difference_ms": timings["capture"] - timings["retry"],
                "map_bytes": infos["capture"]["bytes"],
                "map_codecs": infos["capture"]["codecs"],
                "rebase_only_ms": captured_validation_ms,
                "rebase_and_commit_ms": captured_commit_ms,
                "repeat_query_ms": retry_query_ms,
                "repeat_prepare_ms": retry_prepare_ms,
                "fresh_commit_ms": retry_commit_ms,
                "retry_pipeline_ms": retry_query_ms
                + retry_prepare_ms
                + retry_commit_ms,
                "map_bytes_read_by_commit": accepted["map_bytes_read"],
                "map_blocks_read": accepted["blocks_read"],
                "ordinary_obsolete_batch_rejected": rejected,
                "two_reader_table_fingerprint_equal": True,
                "external_sort": external,
                "observed_capture_sort_spill_bytes": infos["capture"].get(
                    "observed_peak_spill_file_bytes", 0
                ),
            }
            records.append(record)
            print(
                json.dumps(
                    {
                        "completed_round": trial + 1,
                        "rows": rows,
                        "mutated_rows": len(positions),
                        "capture_work_ms": record["instrumented_capture_work_ms"],
                        "rebase_commit_ms": captured_commit_ms,
                        "retry_pipeline_ms": record["retry_pipeline_ms"],
                    }
                ),
                flush=True,
            )
    median = lambda key: statistics.median(r[key] for r in records)
    saved = median("retry_pipeline_ms") - median("rebase_and_commit_ms")
    extra = median("instrumented_capture_work_ms")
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
            "rounds": rounds,
            "payload_ascii_bytes_per_row": 128,
            "query": workload,
            "external_sort": external,
            "sort": ["cohort", "payload"],
            "mutation_scope": "layout-only",
            "generation_ms": generate_ms,
        },
        "median": {
            key: median(key) for key in records[0] if key.endswith(("_ms", "_bytes"))
        },
        "break_even": {
            "per_obsolete_batch_saved_ms": saved,
            "instrumented_extra_capture_ms": extra,
            "obsolete_batches_to_amortize_capture": math.ceil(extra / saved)
            if saved > 0
            else None,
            "one_batch_net_saved_using_instrumented_capture_ms": saved - extra,
            "one_batch_net_saved_using_paired_sort_difference_ms": saved
            - median("paired_sort_difference_ms"),
        },
        "rounds": records,
        "limits": [
            "Synthetic data and a local filesystem/SQLite catalog, not customer or distributed production traffic",
            "OS cache is not flushed; these are paired warm-filesystem measurements, not cloud object-store latency",
            "Only a pure captured layout intervenes; arbitrary SQL logical concurrency is not validated",
            "Arrow mode materializes rows; external mode spills the sort and batches row bodies, but index verification still uses O(N) integer memory; both enforce a 10M-row budget",
            "Instrumented capture time includes origin bookkeeping, full source/output hashes and index construction, not all cache/memory interference",
            "Paired total sort differences include scheduling/IO noise and are reported alongside instrumented work",
            "Fingerprint equality is a probabilistic wide-table check; small-case tests compare exact row multisets",
            "Map bytes read excludes catalog/manifests and delete-file reads; end-to-end commit time includes them",
            "No dollar, energy, adoption or revenue savings are inferred",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--out", default="benchmarks/impact-results.json")
    parser.add_argument(
        "--workload",
        choices=["hash-prefix", "global-rank", "analytics-features"],
        default="hash-prefix",
    )
    parser.add_argument("--external", action="store_true")
    args = parser.parse_args()
    if not 10_000 <= args.rows <= 2_000_000 or not 1 <= args.rounds <= 7:
        parser.error("rows must be 10000..2000000 and rounds 1..7")
    result = run(args.rows, args.rounds, args.workload, args.external)
    Path(args.out).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result["break_even"], indent=2))
