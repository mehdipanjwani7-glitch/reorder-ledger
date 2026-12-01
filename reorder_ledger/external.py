"""Spilling sort capture: row bodies stream in bounded Arrow batches.

DuckDB owns external sorting. The relocation array is a temporary disk-backed
uint64 array. Index sealing still has O(N) integer validation memory; that cost
is explicit and substantially smaller than materializing all wide row bodies.
"""

import shutil
import tempfile
import time
import uuid
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.manifest import ManifestContent

from .errors import Conflict, Unsupported
from .iceberg import (
    MAX_ROWS,
    PREFIX,
    _check,
    _commit,
    _identity,
    check_physical_schema,
    delete_positions,
    entries,
    local,
    schema_hash,
)
from .index import MISSING, build


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


def compact_external(
    table,
    sort_keys,
    *,
    rows_per_file=100_000,
    memory_limit_mb=64,
    spill_limit_mb=512,
    capture_map=True,
):
    """Capture a real external sort without collecting wide table rows in Python."""
    _check(table)
    if type(memory_limit_mb) is not int or not 16 <= memory_limit_mb <= 4096:
        raise Unsupported("DuckDB sort budget must be 16..4096 MiB.")
    if type(spill_limit_mb) is not int or not 16 <= spill_limit_mb <= 16384:
        raise Unsupported("Spill budget must be 16..16384 MiB.")
    if (
        shutil.disk_usage(local(table.location())).free
        < (spill_limit_mb + 128) * 1024**2
    ):
        raise Unsupported(
            "Insufficient free scratch space for the requested spill budget and reserve."
        )
    if (
        type(rows_per_file) is not int
        or not 1 <= rows_per_file <= 1_000_000
        or type(capture_map) is not bool
    ):
        raise Unsupported("Invalid capture mode or output row budget.")
    table.refresh()
    original = entries(table)
    files = sorted(
        (e.data_file for e in original[ManifestContent.DATA]), key=lambda f: f.file_path
    )
    total = sum(f.record_count for f in files)
    if not 0 < total <= MAX_ROWS:
        raise Unsupported("Compaction exceeds the configured source-row budget.")
    names = table.schema().column_names
    reserved = {"file_row_number", "__rld_file", "__rld_origin"}
    if reserved & set(names) or not sort_keys or any(n not in names for n in sort_keys):
        raise Unsupported("Invalid sort columns or reserved capture field names.")
    masks = delete_positions(table, original)
    capture_seconds = 0.0
    source_records, sources = [], []
    expected_schema = None
    offset = 0
    live = np.ones(total, dtype=bool)
    for file in files:
        physical = pq.read_schema(local(file.file_path))
        check_physical_schema(table, physical)
        if physical.names != names or (
            expected_schema is not None and not physical.equals(expected_schema)
        ):
            raise Unsupported(
                "External capture requires a uniform current physical schema."
            )
        expected_schema = physical
        source_records.append({"file": file.file_path, "offset": offset})
        deleted = sorted(masks.get(file.file_path, set()))
        if any(type(p) is not int or not 0 <= p < file.record_count for p in deleted):
            raise Conflict("A base delete lies outside its physical file.")
        live[np.array(deleted, dtype=np.int64) + offset] = False
        if capture_map:
            start = time.perf_counter()
            sources.append(_identity(file))
            capture_seconds += time.perf_counter() - start
        offset += file.record_count
    delete_records = [
        (path, pos) for path, positions in masks.items() for pos in positions
    ]
    delete_schema = pa.schema([("file", pa.string()), ("pos", pa.int64())])
    deletes = pa.Table.from_arrays(
        [
            pa.array([p for p, _ in delete_records], type=pa.string()),
            pa.array([p for _, p in delete_records], type=pa.int64()),
        ],
        schema=delete_schema,
    )
    columns = ",".join("s." + quoted(n) for n in names)
    order = ",".join("s." + quoted(n) + " ASC NULLS LAST" for n in sort_keys)
    origin_column = ",o.offset+s.file_row_number AS __rld_origin" if capture_map else ""
    query = f"""SELECT {columns}{origin_column}
        FROM read_parquet(?,filename='__rld_file',file_row_number=true) s
        JOIN __rld_sources o ON s.__rld_file=o.file
        ANTI JOIN __rld_deletes d ON s.__rld_file=d.file AND s.file_row_number=d.pos
        ORDER BY {order}"""
    added, targets = [], []
    output_rows = 0
    spill_bytes = 0
    with tempfile.TemporaryDirectory(
        prefix="reorder-sort-", dir=local(table.location())
    ) as scratch:
        scratch = Path(scratch)
        inverse = (
            np.memmap(
                scratch / "inverse.u64", mode="w+", dtype=np.uint64, shape=(total,)
            )
            if capture_map
            else None
        )
        if capture_map:
            inverse[:] = MISSING
        connection = duckdb.connect()
        try:
            connection.execute(f"SET memory_limit='{memory_limit_mb}MiB'")
            connection.execute(f"SET max_temp_directory_size='{spill_limit_mb}MiB'")
            connection.execute("SET threads=1")
            connection.execute("SET preserve_insertion_order=false")
            connection.execute("SET temp_directory=?", [str(scratch / "spill")])
            connection.register("__rld_sources", pa.Table.from_pylist(source_records))
            connection.register("__rld_deletes", deletes)
            relation = connection.sql(query, params=[[f.file_path for f in files]])
            # The reader does not collect the full row result. Writing each batch
            # separately also keeps the PyIceberg writer's resident rows bounded.
            reader = relation.to_arrow_reader(batch_size=rows_per_file)
            for batch in reader:
                if output_rows + len(batch) > total:
                    raise Conflict("Sort output exceeds captured physical input rows.")
                spill_bytes = max(
                    spill_bytes,
                    sum(
                        f.stat().st_size
                        for f in (scratch / "spill").glob("*")
                        if f.is_file()
                    ),
                )
                if shutil.disk_usage(scratch).free < 64 * 1024**2:
                    raise Unsupported(
                        "Stopped before exhausting the filesystem reserve; no snapshot was published."
                    )
                if capture_map:
                    start = time.perf_counter()
                    origins = batch.column(
                        batch.schema.get_field_index("__rld_origin")
                    ).to_numpy()
                    if (
                        len(np.unique(origins)) != len(origins)
                        or np.any(origins < 0)
                        or np.any(origins >= total)
                        or np.any(inverse[origins] != MISSING)
                    ):
                        raise Conflict(
                            "The sort did not preserve unique captured origins."
                        )
                    inverse[origins] = np.arange(
                        output_rows, output_rows + len(batch), dtype=np.uint64
                    )
                    capture_seconds += time.perf_counter() - start
                data = pa.Table.from_batches([batch]).select(names)
                for file in _dataframe_to_data_files(table.metadata, data, table.io):
                    added.append(file)
                    if capture_map:
                        start = time.perf_counter()
                        targets.append(_identity(file))
                        capture_seconds += time.perf_counter() - start
                output_rows += len(batch)
        finally:
            connection.close()
        if not output_rows or output_rows != int(np.count_nonzero(live)):
            raise Conflict("External sort omitted or resurrected base rows.")
        info = {}
        if capture_map:
            inverse.flush()
            path = local(table.location()) / "metadata" / f"reorder-{uuid.uuid4()}.rlm"
            start = time.perf_counter()
            info = build(
                path,
                table_uuid=table.metadata.table_uuid,
                parent_snapshot=table.current_snapshot().snapshot_id,
                schema_sha256=schema_hash(table),
                sources=sources,
                targets=targets,
                mapping=inverse,
                live=live,
            )
            capture_seconds += time.perf_counter() - start
            del inverse
        snapshot = _commit(
            table,
            remove_data=[f.file_path for f in files],
            add_data=added,
            remove_deletes=[
                e.data_file.file_path for e in original[ManifestContent.DELETES]
            ],
            kind="layout" if capture_map else "unmapped-layout",
            properties={PREFIX + "map": info["path"], PREFIX + "root": info["root"]}
            if capture_map
            else {},
            operation_id=str(uuid.uuid4()),
        )
    return {
        **info,
        "snapshot": snapshot,
        "source_rows": total,
        "live_rows": output_rows,
        "capture_ms": capture_seconds * 1000,
        "sort_memory_limit_mb": memory_limit_mb,
        "sort_spill_limit_mb": spill_limit_mb,
        "observed_peak_spill_file_bytes": spill_bytes,
        "output_row_batch_limit": rows_per_file,
    }
