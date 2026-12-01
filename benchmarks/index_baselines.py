"""Compare actual map bytes with simple dense and interval representations.

These are representation baselines, NOT a run of the Compaction Maps prototype.
Baseline timings include encoding/file writing, not equivalent validation or
authentication. Lookups use fully loaded NumPy baselines versus a sparse Index.
"""

import argparse
import hashlib
import json
import sys
import tempfile
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from reorder_ledger.index import MISSING, Index, build


def elapsed(function, *args, **kwargs):
    start = time.perf_counter()
    value = function(*args, **kwargs)
    return value, (time.perf_counter() - start) * 1000


def intervals(values):
    live = values != MISSING
    starts = np.flatnonzero(
        live & np.r_[True, (~live[:-1]) | (values[1:] != values[:-1] + np.uint64(1))]
    )
    ends = np.flatnonzero(
        live & np.r_[(~live[1:]) | (values[1:] != values[:-1] + np.uint64(1)), True]
    )
    runs = np.empty(
        len(starts), dtype=[("start", "<u4"), ("count", "<u4"), ("dest", "<u8")]
    )
    runs["start"], runs["count"], runs["dest"] = (
        starts,
        ends - starts + 1,
        values[starts],
    )
    return runs


def lookup_runs(runs, positions):
    slots = np.searchsorted(runs["start"], positions, side="right") - 1
    selected = runs[np.maximum(slots, 0)]
    valid = (slots >= 0) & (positions < selected["start"] + selected["count"])
    return np.where(valid, selected["dest"] + positions - selected["start"], MISSING)


def run(rows):
    rng = np.random.default_rng(48159)
    order = np.arange(rows, dtype=np.uint64)
    deleted = order % 7 == 0
    gaps = np.full(rows, MISSING, dtype=np.uint64)
    gaps[~deleted] = np.arange(np.count_nonzero(~deleted), dtype=np.uint64)
    cases = {
        "contiguous": order,
        "ordered-with-base-deletes": gaps,
        "random-permutation": rng.permutation(order),
    }
    records = []
    with tempfile.TemporaryDirectory(prefix="reorder-codecs-") as directory:
        root = Path(directory)
        for name, values in cases.items():
            live = values != MISSING
            count = int(np.count_nonzero(live))
            identity = lambda path, n: [
                {
                    "path": path,
                    "rows": n,
                    "size": n * 8,
                    "sha256": hashlib.sha256(path.encode()).hexdigest(),
                }
            ]
            info, seal_ms = elapsed(
                build,
                root / f"{name}.rlm",
                table_uuid="codec-experiment",
                parent_snapshot=1,
                schema_sha256="0" * 64,
                sources=identity("source", rows),
                targets=identity("target", count),
                mapping=values,
                live=live,
            )
            _, dense_ms = elapsed(values.tofile, root / f"{name}.u64")
            runs, runs_ms = elapsed(intervals, values)
            _, write_ms = elapsed(runs.tofile, root / f"{name}.runs")
            # Verify every baseline address, including missing rows, not just sizes.
            np.testing.assert_array_equal(lookup_runs(runs, order), values)
            dense, dense_load_ms = elapsed(
                np.fromfile, root / f"{name}.u64", dtype="<u8"
            )
            np.testing.assert_array_equal(dense, values)
            positions = rng.choice(np.flatnonzero(live), size=64, replace=False)
            expected = values[positions].tolist()
            actual_dense, dense_lookup_ms = elapsed(np.take, dense, positions)
            assert actual_dense.tolist() == expected
            actual_runs, run_lookup_ms = elapsed(lookup_runs, runs, positions)
            assert actual_runs.tolist() == expected
            started = time.perf_counter()
            with Index(info["path"], info["root"]) as index:
                resolved = index.resolve([("source", int(p)) for p in positions])
                sparse_ms = (time.perf_counter() - started) * 1000
                assert [p for _, p in resolved] == expected
                records.append(
                    {
                        "case": name,
                        "rows": rows,
                        "live_rows": count,
                        "authenticated_container_bytes": info["bytes"],
                        "codecs": info["codecs"],
                        "dense_payload_bytes": (root / f"{name}.u64").stat().st_size,
                        "interval_payload_bytes": (root / f"{name}.runs")
                        .stat()
                        .st_size,
                        "interval_records": len(runs),
                        "validated_index_seal_ms": seal_ms,
                        "dense_write_ms": dense_ms,
                        "interval_encode_write_ms": runs_ms + write_ms,
                        "dense_load_ms": dense_load_ms,
                        "dense_loaded_lookup_ms": dense_lookup_ms,
                        "interval_loaded_lookup_ms": run_lookup_ms,
                        "index_open_sparse_lookup_ms": sparse_ms,
                        "sparse_positions": len(positions),
                        "index_bytes_read": index.bytes_read,
                        "index_blocks_read": index.blocks_read,
                        "all_baseline_addresses_verified": True,
                    }
                )
    return {
        "seed": 48159,
        "rounds": records,
        "limits": [
            "Synthetic relocation arrays, not Parquet rewrite or transaction timings",
            "Dense baseline: raw little-endian uint64 per source row; missing is uint64 max",
            "Interval baseline: uint32 start/count and uint64 destination, 16 bytes per run; missing ranges omitted",
            "Baseline payloads omit shared provenance metadata, authentication, validation, and a sparse disk index",
            "Baseline lookups use already-loaded NumPy arrays; Index timing includes open, trusted-root verification and block reads",
            "Warm local filesystem, one trial per shape; timing differences are not a comparative speed claim",
            "These are simple representation baselines, not a benchmark of the published Compaction Maps implementation",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    if not 1024 <= args.rows <= 1_000_000:
        parser.error("rows must be 1024..1000000")
    Path(args.out).write_text(json.dumps(run(args.rows), indent=2) + "\n")
