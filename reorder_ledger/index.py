"""Integrity-bound, block-addressable old-position -> new-position transport.

This is an application of established FOR/bit-packing/run encodings, not a new
compression primitive. An expected root MUST come from trusted commit metadata.
"""

from __future__ import annotations

import bisect
import hashlib
import json
import math
import os
import struct
from pathlib import Path

import numpy as np

from .errors import Conflict, InvalidMap

MAGIC = b"RLDMAP01"
PREFIX = struct.Struct("<8sII")
ENTRY = struct.Struct("<QIHBBQ32s")
RUN = struct.Struct("<HHQ")
MISSING = np.uint64(2**64 - 1)
BLOCK = 1024
MAX_ROWS = 100_000_000
MAX_META = 4_000_000
MAX_INDEX = 8_000_000


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _files(files):
    if not isinstance(files, list) or not 1 <= len(files) <= 10_000:
        raise InvalidMap("A layout needs 1..10000 immutable files.")
    paths = set()
    total = 0
    for f in files:
        if not isinstance(f, dict) or set(f) != {"path", "rows", "size", "sha256"}:
            raise InvalidMap("Malformed file identity.")
        if (
            not isinstance(f["path"], str)
            or not 1 <= len(f["path"]) <= 4096
            or f["path"] in paths
        ):
            raise InvalidMap("Invalid or duplicate immutable file path.")
        paths.add(f["path"])
        for key in ("rows", "size"):
            if type(f[key]) is not int or f[key] < 0:
                raise InvalidMap("Invalid file size or row count.")
        if not isinstance(f["sha256"], str) or len(f["sha256"]) != 64:
            raise InvalidMap("Missing content identity.")
        try:
            bytes.fromhex(f["sha256"])
        except ValueError as error:
            raise InvalidMap("Invalid content identity.") from error
        total += f["rows"]
    if not 0 < total <= MAX_ROWS:
        raise InvalidMap("Layout row budget exceeded or empty.")
    return total


def _encode(values):
    n = len(values)
    valid = values != MISSING
    if not valid.any():
        return 0, 0, 0, b""
    if valid.all() and np.array_equal(
        values, values[0] + np.arange(n, dtype=np.uint64)
    ):
        return 1, 0, int(values[0]), b""
    encoded = np.where(valid, values + np.uint64(1), np.uint64(0))
    base = int(encoded.min())
    width = (int(encoded.max()) - base).bit_length()
    packed_size = (n * width + 7) // 8
    starts = np.flatnonzero(
        valid & np.r_[True, (~valid[:-1]) | (values[1:] != values[:-1] + np.uint64(1))]
    )
    if len(starts) * RUN.size < packed_size:
        ends = (
            np.flatnonzero(
                valid
                & np.r_[(~valid[1:]) | (values[1:] != values[:-1] + np.uint64(1)), True]
            )
            + 1
        )
        payload = b"".join(
            RUN.pack(int(a), int(b - a), int(values[a])) for a, b in zip(starts, ends)
        )
        return 2, 0, 0, payload
    shifted = (encoded - np.uint64(base)).astype("<u8", copy=False)
    bits = np.unpackbits(
        shifted.view(np.uint8).reshape(n, 8), axis=1, bitorder="little"
    )[:, :width]
    return 3, width, base, np.packbits(bits.reshape(-1), bitorder="little").tobytes()


def build(
    path, *, table_uuid, parent_snapshot, schema_sha256, sources, targets, mapping, live
):
    """Seal a captured bijection over EXACTLY the base live rows.

    mapping[i] is the global destination of physical source row i; MISSING means
    deleted at the captured base. Source/target file order defines global offsets.
    """
    count = _files(sources)
    target_count = _files(targets)
    values = np.asarray(mapping)
    live = np.asarray(live)
    if values.dtype != np.dtype("uint64") or values.shape != (count,):
        raise InvalidMap("Mapping must be an exact uint64 source-position array.")
    if live.dtype != np.dtype("bool") or live.shape != (count,):
        raise InvalidMap("Base liveness must be explicit.")
    if not np.array_equal(values != MISSING, live):
        raise InvalidMap("A rewrite omitted or resurrected a base row.")
    actual = np.sort(values[live])
    if len(actual) != target_count or not np.array_equal(
        actual, np.arange(target_count, dtype=np.uint64)
    ):
        raise InvalidMap("Relocation is not a bijection onto the captured outputs.")
    metadata = {
        "version": 1,
        "block": BLOCK,
        "table_uuid": str(table_uuid),
        "parent_snapshot": parent_snapshot,
        "schema_sha256": schema_sha256,
        "sources": sources,
        "targets": targets,
    }
    meta = canonical(metadata)
    if len(meta) > MAX_META:
        raise InvalidMap("Layout metadata budget exceeded.")
    entries = bytearray()
    payloads = []
    offset = 0
    modes = [0, 0, 0, 0]
    for start in range(0, count, BLOCK):
        block = values[start : start + BLOCK]
        mode, width, base, payload = _encode(block)
        entries.extend(
            ENTRY.pack(
                offset,
                len(payload),
                len(block),
                mode,
                width,
                base,
                hashlib.sha256(payload).digest(),
            )
        )
        payloads.append(payload)
        offset += len(payload)
        modes[mode] += 1
    prefix = PREFIX.pack(MAGIC, len(meta), len(entries))
    root = hashlib.sha256(prefix + meta + entries).hexdigest()
    with Path(path).open("xb") as output:
        output.write(prefix)
        output.write(meta)
        output.write(entries)
        for payload in payloads:
            output.write(payload)
        output.flush()
        os.fsync(output.fileno())
    return {
        "path": str(path),
        "root": root,
        "bytes": len(prefix) + len(meta) + len(entries) + offset,
        "codecs": modes,
    }


class Index:
    def __init__(self, path, expected_root):
        self.file = Path(path).open("rb")  # noqa: SIM115 -- the Index context manager owns this handle
        self.bytes_read = 0
        self.blocks_read = 0
        try:
            prefix = self._read(0, PREFIX.size)
            magic, meta_len, index_len = PREFIX.unpack(prefix)
            if (
                magic != MAGIC
                or not 1 <= meta_len <= MAX_META
                or not 0 < index_len <= MAX_INDEX
                or index_len % ENTRY.size
            ):
                raise InvalidMap("Invalid map header or budget.")
            raw = self._read(PREFIX.size, meta_len + index_len)
            if (
                not isinstance(expected_root, str)
                or hashlib.sha256(prefix + raw).hexdigest() != expected_root
            ):
                raise InvalidMap("Map index does not match trusted commit metadata.")
            self.metadata = json.loads(raw[:meta_len])
            m = self.metadata
            if m["version"] != 1 or m["block"] != BLOCK:
                raise InvalidMap("Unsupported map version.")
            self.source_count = _files(m["sources"])
            self.target_count = _files(m["targets"])
            self.entries = list(ENTRY.iter_unpack(raw[meta_len:]))
            if len(self.entries) != math.ceil(self.source_count / BLOCK):
                raise InvalidMap("Incorrect block count.")
            self.payload_start = PREFIX.size + meta_len + index_len
            offset = 0
            for i, (off, length, n, mode, width, base, _) in enumerate(self.entries):
                if off != offset or n != min(BLOCK, self.source_count - i * BLOCK):
                    raise InvalidMap("Noncanonical block boundaries.")
                if mode in (0, 1):
                    valid = (
                        length == 0
                        and width == 0
                        and (mode == 0 or base + n <= self.target_count)
                    )
                elif mode == 2:
                    valid = (
                        width == 0
                        and base == 0
                        and 0 < length <= n * RUN.size
                        and length % RUN.size == 0
                    )
                elif mode == 3:
                    valid = (
                        0 <= width <= 63
                        and length == (n * width + 7) // 8
                        and base <= self.target_count
                    )
                else:
                    valid = False
                if not valid:
                    raise InvalidMap("Invalid codec descriptor.")
                offset += length
            if os.fstat(self.file.fileno()).st_size != self.payload_start + offset:
                raise InvalidMap("Truncated map or trailing data.")
            self.source_offsets = self._offsets(m["sources"])
            self.target_offsets = self._offsets(m["targets"])
            self.source_ids = {f["path"]: i for i, f in enumerate(m["sources"])}
        except (ValueError, KeyError, TypeError, struct.error) as error:
            self.file.close()
            raise InvalidMap("Malformed map.") from error
        except Exception:
            self.file.close()
            raise

    @staticmethod
    def _offsets(files):
        result = [0]
        for f in files:
            result.append(result[-1] + f["rows"])
        return result

    def _read(self, offset, length):
        self.file.seek(offset)
        data = self.file.read(length)
        self.bytes_read += len(data)
        if len(data) != length:
            raise InvalidMap("Truncated map range.")
        return data

    def close(self):
        self.file.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def resolve(self, positions):
        """Return destination pairs in original order, reading each touched block once."""
        groups = {}
        ordered = []
        for path, pos in positions:
            source_id = self.source_ids.get(path)
            if (
                source_id is None
                or type(pos) is not int
                or not 0 <= pos < self.metadata["sources"][source_id]["rows"]
            ):
                raise Conflict("Position is outside the captured source layout.")
            global_pos = self.source_offsets[source_id] + pos
            block, inner = divmod(global_pos, BLOCK)
            groups.setdefault(block, []).append((len(ordered), inner))
            ordered.append(None)
        for block, queries in groups.items():
            off, length, n, mode, width, base, checksum = self.entries[block]
            payload = self._read(self.payload_start + off, length)
            self.blocks_read += 1
            if hashlib.sha256(payload).digest() != checksum:
                raise InvalidMap("Relocation block integrity check failed.")
            runs = list(RUN.iter_unpack(payload)) if mode == 2 else []
            if mode == 2:
                end = 0
                for start, count, dest in runs:
                    if (
                        start < end
                        or count == 0
                        or start + count > n
                        or dest + count > self.target_count
                    ):
                        raise InvalidMap("Invalid run boundaries.")
                    end = start + count
            for out, inner in queries:
                target = None
                if mode == 1:
                    target = base + inner
                elif mode == 2:
                    for start, count, dest in runs:
                        if start <= inner < start + count:
                            target = dest + inner - start
                            break
                elif mode == 3:
                    bit = inner * width
                    byte, shift = divmod(bit, 8)
                    amount = (shift + width + 7) // 8
                    value = base + (
                        (
                            int.from_bytes(payload[byte : byte + amount], "little")
                            >> shift
                        )
                        & ((1 << width) - 1)
                    )
                    target = value - 1 if value else None
                if target is None:
                    raise Conflict(
                        "A referenced row was already absent at the rewrite base."
                    )
                if not 0 <= target < self.target_count:
                    raise InvalidMap("Relocation exceeds destination bounds.")
                f = bisect.bisect_right(self.target_offsets, target) - 1
                ordered[out] = (
                    self.metadata["targets"][f]["path"],
                    target - self.target_offsets[f],
                )
        return ordered
