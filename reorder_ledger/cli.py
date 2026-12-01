"""Reproducible local demonstration and read-only relocation inspection."""

import argparse
import json
from collections import Counter
from pathlib import Path

import numpy as np
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.manifest import ManifestContent

from . import __version__
from .errors import LedgerError
from .iceberg import Mutation, commit, compact_sorted, entries, prepare
from .index import Index


def demo(directory, rows=10_000, external=False):
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    catalog = SqlCatalog(
        "demo",
        uri=f"sqlite:///{directory}/catalog.db",
        warehouse=str(directory / "warehouse"),
    )
    catalog.create_namespace("demo")
    rng = np.random.default_rng(714)
    # Repeated account IDs and nulls are intentional: no unique user key is needed.
    records = [
        {
            "account": int(a),
            "segment": int(s),
            "payload": None if i % 97 == 0 else f"event-{i % 313}",
        }
        for i, (a, s) in enumerate(
            zip(rng.integers(0, 100, rows), rng.integers(0, 7, rows))
        )
    ]
    data = pa.Table.from_pylist(records)
    table = catalog.create_table(
        "demo.events", data.schema, properties={"format-version": "2"}
    )
    table.append(data)
    file = entries(table)[ManifestContent.DATA][0].data_file.file_path
    selected = [0, rows // 2, rows - 1]
    replacement_rows = [
        {**records[i], "payload": "prepared-before-reorganization"} for i in selected
    ]
    mutation = prepare(
        table,
        [(file, p) for p in selected],
        replacement=pa.Table.from_pylist(replacement_rows, schema=data.schema),
    )
    packet = directory / "prepared-mutation.json"
    mutation.save(packet)
    compactor = compact_sorted
    options = {}
    if external:
        from .external import compact_external

        compactor = compact_external
        options = {"memory_limit_mb": 32, "spill_limit_mb": 64}
    maps = []
    for columns in (["account", "segment"], ["payload", "account"]):
        maps.append(
            compactor(table, columns, rows_per_file=max(1, rows // 4), **options)
        )
    # New catalog object plus serialized batch, not an in-memory remapping trick.
    reopened = SqlCatalog(
        "demo",
        uri=f"sqlite:///{directory}/catalog.db",
        warehouse=str(directory / "warehouse"),
    ).load_table("demo.events")
    result = commit(reopened, Mutation.load(packet))
    actual = Counter(tuple(r.values()) for r in reopened.scan().to_arrow().to_pylist())
    expected = Counter(tuple(r.values()) for r in records)
    for i, replacement in zip(selected, replacement_rows):
        expected[tuple(records[i].values())] -= 1
        expected[tuple(replacement.values())] += 1
    if actual != +expected:
        raise AssertionError(
            "Committed rows differ from the independent multiset oracle"
        )
    return {
        "rows": rows,
        "prepared_rows": len(selected),
        "captured_layouts": len(maps),
        "replacement_recomputed_after_sort": False,
        "exact_row_multiset_verified": True,
        "rebase": result,
        "maps": maps,
        "metadata_location": reopened.metadata_location,
        "table_format": 2,
        "adapter": "local prototype",
        "directory": str(directory),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Rebase captured position mutations across sorted Iceberg layout rewrites."
    )
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser(
        "demo", help="Create a NEW synthetic local table and verify a two-sort update."
    )
    p.add_argument("--dir", required=True)
    p.add_argument("--rows", type=int, default=10_000)
    p.add_argument(
        "--external",
        action="store_true",
        help="Use the optional DuckDB external-sort adapter.",
    )
    p = commands.add_parser(
        "inspect",
        help="Read a map's metadata against an independently supplied trusted root.",
    )
    p.add_argument("path")
    p.add_argument("--root", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "demo":
            if not 4 <= args.rows <= 200_000:
                parser.error("demo rows must be 4..200000")
            value = demo(args.dir, args.rows, args.external)
        else:
            with Index(args.path, args.root) as index:
                value = {
                    "metadata": index.metadata,
                    "index_bytes_read": index.bytes_read,
                }
        print(json.dumps(value, indent=2))
        return 0
    except (LedgerError, OSError, ValueError) as error:
        parser.exit(2, f"reorder-ledger: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
