"""Version-pinned local Iceberg v2 integration for captured position mutations.

The query engine owns selection semantics and must supply its complete read set.
This adapter does not infer arbitrary SQL serializability. Unknown logical commits
are rejected. Catalog compare-and-swap remains authoritative on every attempt.
"""

from __future__ import annotations

import bisect
import hashlib
import json
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlparse

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.io.pyarrow import (
    _dataframe_to_data_files,
    parquet_file_to_data_file,
    pyarrow_to_schema,
)
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestWriterV2,
    write_manifest_list,
)
from pyiceberg.table.snapshots import Operation, Snapshot, Summary
from pyiceberg.table.update import (
    AddSnapshotUpdate,
    AssertRefSnapshotId,
    AssertTableUUID,
    SetSnapshotRefUpdate,
)
from pyiceberg.typedef import Record

from .errors import Conflict, Unsupported
from .index import MISSING, Index, build, canonical

PREFIX = "reorder-ledger."
MAX_ROWS = 10_000_000


def local(path):
    parsed = urlparse(str(path))
    if parsed.scheme not in ("", "file") or parsed.netloc not in ("", "localhost"):
        raise Unsupported("The tested adapter accepts local immutable files only.")
    return Path(unquote(parsed.path))


def sha(path):
    with local(path).open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def schema_hash(table):
    return hashlib.sha256(canonical(table.schema().model_dump(mode="json"))).hexdigest()


def check_physical_schema(table, physical):
    # Names alone are unsafe: drop+re-add can reuse a name with another field ID.
    # A projected/evolved-schema rewrite belongs to the engine, not this raw path.
    try:
        actual = pyarrow_to_schema(physical).as_struct()
    except (ValueError, TypeError) as error:
        raise Unsupported("Physical field IDs cannot be resolved safely.") from error
    if actual != table.schema().as_struct():
        raise Unsupported(
            "Capture requires matching physical/current field IDs and types."
        )


def _check(table):
    if table.metadata.format_version != 2 or table.spec().fields:
        raise Unsupported(
            "This adapter is tested only for unpartitioned Iceberg v2 tables."
        )
    local(table.location())


def entries(table, snapshot=None):
    current = snapshot or table.current_snapshot()
    result = {ManifestContent.DATA: [], ManifestContent.DELETES: []}
    if current:
        for manifest in current.manifests(table.io):
            result[manifest.content].extend(
                manifest.fetch_manifest_entry(table.io, discard_deleted=True)
            )
    return result


def delete_positions(table, live_entries=None):
    result = {}
    current = live_entries or entries(table)
    for entry in current[ManifestContent.DELETES]:
        f = entry.data_file
        if (
            f.content != DataFileContent.POSITION_DELETES
            or f.file_format != FileFormat.PARQUET
        ):
            raise Unsupported(
                "Equality deletes and non-Parquet position deletes require the engine's own validation."
            )
        data = pq.read_table(local(f.file_path))
        expected = {"file_path": "2147483546", "pos": "2147483545"}
        for name, field_id in expected.items():
            field = data.schema.field(name)
            if (field.metadata or {}).get(b"PARQUET:field_id") != field_id.encode():
                raise Unsupported("Position delete field IDs do not match Iceberg.")
        for path, pos in zip(data["file_path"].to_pylist(), data["pos"].to_pylist()):
            result.setdefault(path, set()).add(pos)
    return result


def _identity(file):
    return {
        "path": file.file_path,
        "rows": file.record_count,
        "size": file.file_size_in_bytes,
        "sha256": sha(file.file_path),
    }


class _DeleteWriter(ManifestWriterV2):
    def content(self):
        return ManifestContent.DELETES

    @property
    def _meta(self):
        return {**super()._meta, "content": "deletes"}


def _commit(
    table,
    *,
    remove_data=(),
    add_data=(),
    remove_deletes=(),
    add_deletes=(),
    kind,
    properties,
    operation_id,
):
    """Create standard manifests, then use the real catalog's guarded commit."""
    _check(table)
    current = entries(table)
    parent = table.current_snapshot().snapshot_id if table.current_snapshot() else None
    snapshot_id = table.metadata.new_snapshot_id()
    sequence = table.metadata.last_sequence_number + 1
    metadata_dir = local(table.location()) / "metadata"
    metadata_dir.mkdir(exist_ok=True)
    token = str(uuid.uuid4())
    remove_data, remove_deletes = set(remove_data), set(remove_deletes)
    changes = {
        ManifestContent.DATA: (remove_data, list(add_data)),
        ManifestContent.DELETES: (remove_deletes, list(add_deletes)),
    }
    manifests = []
    survivors = {}
    for content, (removed, added) in changes.items():
        seen = {e.data_file.file_path for e in current[content]}
        if (
            not removed <= seen
            or len({f.file_path for f in added}) != len(added)
            or seen & {f.file_path for f in added}
        ):
            raise Conflict("File changes are not applicable to the current snapshot.")
        survivors[content] = [
            e.data_file
            for e in current[content]
            if e.data_file.file_path not in removed
        ] + added
        if not current[content] and not added:
            continue
        writer_type = (
            ManifestWriterV2 if content == ManifestContent.DATA else _DeleteWriter
        )
        path = str(metadata_dir / f"{token}-{int(content)}.avro")
        with writer_type(
            table.spec(), table.schema(), table.io.new_output(path), snapshot_id, "null"
        ) as writer:
            for old in current[content]:
                deleted = old.data_file.file_path in removed
                writer.add_entry(
                    ManifestEntry.from_args(
                        status=ManifestEntryStatus.DELETED
                        if deleted
                        else ManifestEntryStatus.EXISTING,
                        snapshot_id=snapshot_id if deleted else old.snapshot_id,
                        sequence_number=old.sequence_number,
                        file_sequence_number=old.file_sequence_number,
                        data_file=old.data_file,
                    )
                )
            for file in added:
                writer.add(
                    ManifestEntry.from_args(
                        status=ManifestEntryStatus.ADDED,
                        snapshot_id=snapshot_id,
                        sequence_number=None,
                        file_sequence_number=None,
                        data_file=file,
                    )
                )
        manifests.append(writer.to_manifest_file())
    manifest_list = str(metadata_dir / f"snap-{snapshot_id}-{token}.avro")
    with write_manifest_list(
        2, table.io.new_output(manifest_list), snapshot_id, parent, sequence, "null"
    ) as writer:
        writer.add_manifests(manifests)
    summary = Summary(
        operation=Operation.REPLACE
        if kind in ("layout", "unmapped-layout")
        else Operation.OVERWRITE,
        **{
            PREFIX + "kind": kind,
            PREFIX + "operation": operation_id,
            "total-data-files": str(len(survivors[ManifestContent.DATA])),
            "total-delete-files": str(len(survivors[ManifestContent.DELETES])),
            "total-records": str(
                sum(f.record_count for f in survivors[ManifestContent.DATA])
            ),
            "total-position-deletes": str(
                sum(f.record_count for f in survivors[ManifestContent.DELETES])
            ),
            **properties,
            PREFIX + "snapshot": str(snapshot_id),
            PREFIX + "parent": str(parent),
            PREFIX + "table": str(table.metadata.table_uuid),
            PREFIX + "schema": schema_hash(table),
        },
    )
    snapshot = Snapshot(
        snapshot_id=snapshot_id,
        parent_snapshot_id=parent,
        sequence_number=sequence,
        manifest_list=manifest_list,
        schema_id=table.schema().schema_id,
        summary=summary,
    )
    # Do not silently reinterpret a failed/unknown commit as permission to force it.
    table.catalog.commit_table(
        table,
        requirements=(
            AssertTableUUID(uuid=table.metadata.table_uuid),
            AssertRefSnapshotId(ref="main", snapshot_id=parent),
        ),
        updates=(
            AddSnapshotUpdate(snapshot=snapshot),
            SetSnapshotRefUpdate(
                ref_name="main", type="branch", snapshot_id=snapshot_id
            ),
        ),
    )
    table.refresh()
    return snapshot_id


def compact_sorted(table, sort_keys, *, rows_per_file=250_000, capture_map=True):
    """Capture origins through a real Arrow sort and immutable Parquet rewrite.

    No primary key or user-schema row ID is added. Origin IDs exist only in the
    capture path and relocation sidecar. Memory is explicitly bounded by rows.
    """
    _check(table)
    if type(capture_map) is not bool:
        raise Unsupported("capture_map must be a boolean.")
    capture_seconds = 0.0
    table.refresh()
    original = entries(table)
    datafiles = sorted(
        (e.data_file for e in original[ManifestContent.DATA]), key=lambda f: f.file_path
    )
    total = sum(f.record_count for f in datafiles)
    if (
        not 0 < total <= MAX_ROWS
        or type(rows_per_file) is not int
        or not 1 <= rows_per_file <= MAX_ROWS
    ):
        raise Unsupported("Compaction row budget exceeded or invalid output size.")
    if not sort_keys or any(
        name not in table.schema().column_names for name in sort_keys
    ):
        raise Unsupported("Sort keys must be existing top-level columns.")
    masks = delete_positions(table, original)
    chunks, origins = [], []
    live = np.ones(total, dtype=bool)
    offset = 0
    sources = []
    for f in datafiles:
        data = pq.read_table(local(f.file_path))
        check_physical_schema(table, data.schema)
        if (
            data.column_names != table.schema().column_names
            or len(data) != f.record_count
        ):
            raise Unsupported("Capture requires a uniform current physical schema.")
        deleted = sorted(masks.get(f.file_path, set()))
        if any(type(p) is not int or not 0 <= p < len(data) for p in deleted):
            raise Conflict("Delete position is outside its data file.")
        keep = np.ones(len(data), dtype=bool)
        keep[deleted] = False
        live[offset : offset + len(data)] = keep
        chunks.append(data.filter(pa.array(keep)))
        if capture_map:
            capture_start = time.perf_counter()
            origins.append(np.arange(offset, offset + len(data), dtype=np.uint64)[keep])
            sources.append(_identity(f))
            capture_seconds += time.perf_counter() - capture_start
        offset += len(data)
    combined = pa.concat_tables(chunks)
    if not len(combined):
        raise Unsupported("Empty rewrites use the engine's ordinary file-removal path.")
    order = pc.sort_indices(
        combined, sort_keys=[(name, "ascending", "at_end") for name in sort_keys]
    )
    reordered = combined.take(order)
    if capture_map:
        capture_start = time.perf_counter()
        origin_order = np.concatenate(origins)[order.to_numpy()]
        inverse = np.full(total, MISSING, dtype=np.uint64)
        inverse[origin_order] = np.arange(len(reordered), dtype=np.uint64)
        capture_seconds += time.perf_counter() - capture_start
    targets, added = [], []
    for start in range(0, len(reordered), rows_per_file):
        for file in _dataframe_to_data_files(
            table.metadata, reordered.slice(start, rows_per_file), table.io
        ):
            added.append(file)
            if capture_map:
                capture_start = time.perf_counter()
                targets.append(_identity(file))
                capture_seconds += time.perf_counter() - capture_start
    parent = table.current_snapshot().snapshot_id
    path = local(table.location()) / "metadata" / f"reorder-{uuid.uuid4()}.rlm"
    info = {}
    if capture_map:
        capture_start = time.perf_counter()
        info = build(
            path,
            table_uuid=table.metadata.table_uuid,
            parent_snapshot=parent,
            schema_sha256=schema_hash(table),
            sources=sources,
            targets=targets,
            mapping=inverse,
            live=live,
        )
        capture_seconds += time.perf_counter() - capture_start
    snapshot = _commit(
        table,
        remove_data=[f.file_path for f in datafiles],
        add_data=added,
        remove_deletes=[
            e.data_file.file_path for e in original[ManifestContent.DELETES]
        ],
        kind="layout" if capture_map else "unmapped-layout",
        properties={PREFIX + "map": str(path), PREFIX + "root": info["root"]}
        if capture_map
        else {},
        operation_id=str(uuid.uuid4()),
    )
    return {
        **info,
        "snapshot": snapshot,
        "source_rows": total,
        "live_rows": len(reordered),
        "capture_ms": capture_seconds * 1000,
    }


@dataclass(frozen=True)
class Mutation:
    table_uuid: str
    base_snapshot: int
    schema_sha256: str
    reads: tuple[tuple[str, int], ...]
    deletes: tuple[tuple[str, int], ...]
    additions: tuple[tuple[str, str], ...] = ()
    operation_id: str = ""
    scope: str = "layout-only"
    read_columns: tuple[int, ...] = ()
    preserved_columns: tuple[int, ...] = ()

    def __post_init__(self):
        try:
            uuid.UUID(self.table_uuid)
            uuid.UUID(self.operation_id)
            if len(self.schema_sha256) != 64:
                raise ValueError("Invalid schema digest")
            bytes.fromhex(self.schema_sha256)
            if type(self.base_snapshot) is not int or self.base_snapshot <= 0:
                raise ValueError("Invalid base snapshot")
            if self.scope not in ("layout-only", "position-readset", "projection"):
                raise ValueError("Unknown validation scope")
            for columns in (self.read_columns, self.preserved_columns):
                if (
                    not isinstance(columns, tuple)
                    or len(columns) != len(set(columns))
                    or len(columns) > 1024
                    or any(type(c) is not int or not 0 < c < 2**31 for c in columns)
                ):
                    raise ValueError("Invalid column projection")
            if self.scope == "projection" and (
                not self.read_columns or self.reads != self.deletes
            ):
                raise ValueError(
                    "Projection scope needs logical input columns and only the selected write positions"
                )
            if self.scope != "projection" and self.read_columns:
                raise ValueError("Logical column contracts require projection scope")
            if self.preserved_columns and not self.additions:
                raise ValueError("A delete-only batch cannot preserve membership")
            for positions in (self.reads, self.deletes):
                if (
                    not isinstance(positions, tuple)
                    or not 1 <= len(positions) <= 100_000
                ):
                    raise ValueError("Row-set budget exceeded")
                for path, pos in positions:
                    if (
                        not isinstance(path, str)
                        or not 1 <= len(path) <= 4096
                        or type(pos) is not int
                        or pos < 0
                    ):
                        raise ValueError("Invalid position")
            if (
                len(set(self.reads)) != len(self.reads)
                or len(set(self.deletes)) != len(self.deletes)
                or not set(self.deletes) <= set(self.reads)
            ):
                raise ValueError(
                    "Write set must be unique and contained in the read set"
                )
            if not isinstance(self.additions, tuple) or len(self.additions) > 10_000:
                raise ValueError("Addition budget exceeded")
            for path, digest in self.additions:
                if (
                    not isinstance(path, str)
                    or len(path) > 4096
                    or not isinstance(digest, str)
                    or len(digest) != 64
                ):
                    raise ValueError("Invalid prepared output")
                bytes.fromhex(digest)
            if len({p for p, _ in self.additions}) != len(self.additions):
                raise ValueError("Duplicate prepared output")
        except (ValueError, TypeError, AttributeError) as error:
            raise Conflict("Malformed captured mutation.") from error

    def data(self):
        return {
            "table_uuid": self.table_uuid,
            "base_snapshot": self.base_snapshot,
            "schema_sha256": self.schema_sha256,
            "reads": self.reads,
            "deletes": self.deletes,
            "additions": self.additions,
            "operation_id": self.operation_id,
            "scope": self.scope,
            "read_columns": self.read_columns,
            "preserved_columns": self.preserved_columns,
        }

    @property
    def digest(self):
        return hashlib.sha256(canonical(self.data())).hexdigest()

    def save(self, path):
        with Path(path).open("x") as file:
            json.dump(self.data(), file)

    @classmethod
    def load(cls, path):
        if Path(path).stat().st_size > 16_000_000:
            raise Conflict("Captured mutation exceeds its serialization budget.")
        data = json.loads(Path(path).read_text())
        for name in ("reads", "deletes", "additions"):
            data[name] = tuple(tuple(p) for p in data[name])
        for name in ("read_columns", "preserved_columns"):
            data[name] = tuple(data.get(name, ()))
        return cls(**data)


def _column_ids(table, names):
    if (
        not isinstance(names, (list, tuple))
        or len(names) != len(set(names))
        or len(names) > 1024
    ):
        raise Conflict("Column contracts require a unique explicit list.")
    try:
        return tuple(table.schema().find_field(name).field_id for name in names)
    except ValueError as error:
        raise Conflict("Column contract refers to an unknown field.") from error


def _read_cells(table, positions, names):
    """Read required source row groups/columns, then restore request order."""
    groups = {}
    for slot, (path, pos) in enumerate(positions):
        groups.setdefault(path, []).append((slot, pos))
    pieces, slots = [], []
    for path, wanted in groups.items():
        parquet = pq.ParquetFile(local(path))
        check_physical_schema(table, parquet.schema_arrow)
        starts = [0]
        for group in range(parquet.metadata.num_row_groups):
            starts.append(starts[-1] + parquet.metadata.row_group(group).num_rows)
        row_groups = {}
        for slot, pos in wanted:
            if type(pos) is not int or not 0 <= pos < starts[-1]:
                raise Conflict("Projection proof references an invalid source cell.")
            group = bisect.bisect_right(starts, pos) - 1
            row_groups.setdefault(group, []).append((slot, pos - starts[group]))
        for group, points in row_groups.items():
            block = parquet.read_row_group(group, columns=names)
            selected = block.take(pa.array([p for _, p in points], type=pa.int64()))
            pieces.append(selected)
            slots.extend(s for s, _ in points)
    combined = pa.concat_tables(pieces)
    return combined.take(pa.array(np.argsort(slots), type=pa.int64()))


def _verify_preservation(table, positions, replacement, columns):
    if len(replacement) != len(positions):
        raise Conflict(
            "Projection preservation requires one replacement per removed row."
        )
    names = [table.schema().find_field(c).name for c in columns]
    before = _read_cells(table, positions, names)
    try:
        after = replacement.select(names).cast(before.schema)
    except (KeyError, pa.ArrowException) as error:
        raise Conflict(
            "Replacement cannot establish its preserved projection."
        ) from error
    if not before.equals(after):
        raise Conflict("A declared preserved input column actually changed.")


def prepare(
    table,
    deletes,
    *,
    reads=None,
    replacement=None,
    scope="layout-only",
    read_columns=(),
    preserve_columns=(),
):
    """Freeze a POSITION-ADDRESSED batch after its query already ran.

    All predicate/range/phantom checks belong to the supplying query engine. The
    supported contract is a complete explicit row read set, not arbitrary SQL.
    """
    _check(table)
    read_ids = _column_ids(table, read_columns)
    preserve_ids = _column_ids(table, preserve_columns)
    deletes = tuple((str(p), pos) for p, pos in deletes)
    reads = tuple((str(p), pos) for p, pos in (reads if reads is not None else deletes))
    if (
        not deletes
        or len(set(deletes)) != len(deletes)
        or not set(deletes) <= set(reads)
    ):
        raise Conflict(
            "A nonempty unique write set must be included in the declared read set."
        )
    current = entries(table)
    sizes = {
        e.data_file.file_path: e.data_file.record_count
        for e in current[ManifestContent.DATA]
    }
    masks = delete_positions(table, current)
    for path, pos in reads:
        if (
            path not in sizes
            or type(pos) is not int
            or not 0 <= pos < sizes[path]
            or pos in masks.get(path, set())
        ):
            raise Conflict("Read set does not refer to live source rows.")
    additions = []
    if preserve_ids:
        if replacement is None:
            raise Conflict("Deleting rows does not preserve a table projection.")
        _verify_preservation(table, deletes, replacement, preserve_ids)
    if replacement is not None:
        for file in _dataframe_to_data_files(table.metadata, replacement, table.io):
            additions.append((file.file_path, sha(file.file_path)))
    return Mutation(
        str(table.metadata.table_uuid),
        table.current_snapshot().snapshot_id,
        schema_hash(table),
        reads,
        deletes,
        tuple(additions),
        str(uuid.uuid4()),
        scope,
        read_ids,
        preserve_ids,
    )


def _history(table, base):
    history = []
    head = table.current_snapshot()
    seen = set()
    while head and head.snapshot_id != base:
        if head.snapshot_id in seen or len(history) >= 128:
            raise Conflict("History is cyclic or exceeds the replay budget.")
        seen.add(head.snapshot_id)
        history.append(head)
        head = (
            table.metadata.snapshot_by_id(head.parent_snapshot_id)
            if head.parent_snapshot_id
            else None
        )
    if head is None:
        raise Conflict("The captured base is no longer a retained ancestor.")
    return list(reversed(history))


def rebase(table, mutation):
    _check(table)
    if (
        str(table.metadata.table_uuid) != mutation.table_uuid
        or schema_hash(table) != mutation.schema_sha256
    ):
        raise Conflict("Mutation table or schema changed.")
    reads, deletes = list(mutation.reads), list(mutation.deletes)
    stats = {"maps": 0, "map_bytes_read": 0, "blocks_read": 0}
    for snapshot in _history(table, mutation.base_snapshot):
        props = snapshot.summary.additional_properties if snapshot.summary else {}
        kind = props.get(PREFIX + "kind")
        if kind in ("layout", "mutation") and (
            props.get(PREFIX + "snapshot") != str(snapshot.snapshot_id)
            or props.get(PREFIX + "parent") != str(snapshot.parent_snapshot_id)
            or props.get(PREFIX + "table") != mutation.table_uuid
            or props.get(PREFIX + "schema") != mutation.schema_sha256
        ):
            raise Conflict(
                "Transition receipt does not bind this exact snapshot; copied metadata is not a proof."
            )
        if props.get(PREFIX + "operation") == mutation.operation_id:
            if props.get(PREFIX + "mutation") != mutation.digest:
                raise Conflict("Operation identity was reused for another batch.")
            return None, None, {**stats, "already_committed": snapshot.snapshot_id}
        if kind == "mutation":
            if mutation.scope == "layout-only":
                raise Conflict(
                    "A logical change requires query-level revalidation for a layout-only batch."
                )
            if mutation.scope == "projection":
                try:
                    preserved = json.loads(
                        props.get(PREFIX + "preserved-columns", "[]")
                    )
                    if not isinstance(preserved, list) or any(
                        type(c) is not int for c in preserved
                    ):
                        raise ValueError("Malformed preservation receipt")
                except (TypeError, ValueError) as error:
                    raise Conflict(
                        "Malformed intervening projection receipt."
                    ) from error
                if props.get(PREFIX + "membership-preserved") != "true" or not set(
                    mutation.read_columns
                ) <= set(preserved):
                    raise Conflict(
                        "An intervening logical change can affect the query's input projection."
                    )
            # Our position mutations do not relocate existing rows. Live read-set
            # overlap is checked against current delete files after all remaps.
            continue
        if kind != "layout" or snapshot.summary.operation != Operation.REPLACE:
            raise Conflict(
                "Unknown logical changes require the query engine to revalidate or retry."
            )
        try:
            with Index(local(props[PREFIX + "map"]), props[PREFIX + "root"]) as index:
                m = index.metadata
                if (
                    m["table_uuid"] != mutation.table_uuid
                    or m["parent_snapshot"] != snapshot.parent_snapshot_id
                    or m["schema_sha256"] != mutation.schema_sha256
                ):
                    raise Conflict(
                        "Relocation certificate does not bind this transition."
                    )
                parent = table.metadata.snapshot_by_id(snapshot.parent_snapshot_id)
                if parent is None:
                    raise Conflict("The certified transition's parent has expired.")

                def signature(files):
                    return sorted((f["path"], f["rows"], f["size"]) for f in files)

                def actual(state):
                    return sorted(
                        (
                            e.data_file.file_path,
                            e.data_file.record_count,
                            e.data_file.file_size_in_bytes,
                        )
                        for e in state[ManifestContent.DATA]
                    )

                if signature(m["sources"]) != actual(
                    entries(table, parent)
                ) or signature(m["targets"]) != actual(entries(table, snapshot)):
                    raise Conflict(
                        "Certified input/output files do not match the actual snapshot transition."
                    )
                both = index.resolve(reads + deletes)
                reads, deletes = both[: len(reads)], both[len(reads) :]
                stats["maps"] += 1
                stats["map_bytes_read"] += index.bytes_read
                stats["blocks_read"] += index.blocks_read
        except (KeyError, FileNotFoundError) as error:
            raise Conflict(
                "Required captured layout metadata is unavailable."
            ) from error
    current = entries(table)
    sizes = {
        e.data_file.file_path: e.data_file.record_count
        for e in current[ManifestContent.DATA]
    }
    masks = delete_positions(table, current)
    for path, pos in reads:
        if (
            path not in sizes
            or not 0 <= pos < sizes[path]
            or pos in masks.get(path, set())
        ):
            raise Conflict(
                "A row in the declared read set was concurrently changed or deleted."
            )
    return reads, deletes, stats


def _write_deletes(table, masks):
    pairs = sorted(
        (path, pos) for path, positions in masks.items() for pos in positions
    )
    schema = pa.schema(
        [
            pa.field(
                "file_path",
                pa.string(),
                nullable=False,
                metadata={b"PARQUET:field_id": b"2147483546"},
            ),
            pa.field(
                "pos",
                pa.int64(),
                nullable=False,
                metadata={b"PARQUET:field_id": b"2147483545"},
            ),
        ]
    )
    data = pa.Table.from_arrays(
        [
            pa.array([p for p, _ in pairs]),
            pa.array([n for _, n in pairs], type=pa.int64()),
        ],
        schema=schema,
    )
    path = local(table.location()) / "data" / f"positions-{uuid.uuid4()}.parquet"
    path.parent.mkdir(exist_ok=True)
    pq.write_table(data, path, compression="zstd")
    return DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=str(path),
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=len(pairs),
        file_size_in_bytes=path.stat().st_size,
        spec_id=table.spec().spec_id,
    )


def commit(table, mutation, *, attempts=3, before_cas=None):
    """Rebase the original batch on every guarded retry; never recompute the query."""
    for attempt in range(attempts):
        table.refresh()
        _, deletes, stats = rebase(table, mutation)
        if "already_committed" in stats:
            return stats
        current = entries(table)
        masks = delete_positions(table, current)
        for path, pos in deletes:
            masks.setdefault(path, set()).add(pos)
        file = _write_deletes(table, masks)
        added = []
        for path, expected in mutation.additions:
            if sha(path) != expected:
                raise Conflict("Prepared replacement bytes changed.")
            added.append(parquet_file_to_data_file(table.io, table.metadata, path))
        if mutation.preserved_columns:
            replacement = pa.concat_tables(
                [pq.read_table(local(path)) for path, _ in mutation.additions]
            )
            # Actual immutable bytes are checked again; JSON declarations alone
            # are not accepted as evidence that a column stayed unchanged.
            _verify_preservation(
                table, mutation.deletes, replacement, mutation.preserved_columns
            )
        if before_cas:
            before_cas(attempt)
        try:
            snapshot = _commit(
                table,
                add_data=added,
                remove_deletes=[
                    e.data_file.file_path for e in current[ManifestContent.DELETES]
                ],
                add_deletes=[file],
                kind="mutation",
                properties={
                    PREFIX + "mutation": mutation.digest,
                    PREFIX + "preserved-columns": json.dumps(
                        mutation.preserved_columns
                    ),
                    PREFIX + "membership-preserved": "true"
                    if mutation.preserved_columns
                    else "false",
                },
                operation_id=mutation.operation_id,
            )
            return {**stats, "snapshot": snapshot, "attempts": attempt + 1}
        except CommitFailedException:
            if attempt + 1 == attempts:
                raise Conflict(
                    "Catalog head kept changing; the prepared batch remains available for a later retry."
                ) from None
    raise Conflict("No commit attempt was permitted.")
