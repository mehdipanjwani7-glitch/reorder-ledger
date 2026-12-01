import hashlib
import random
import tempfile
import unittest
from pathlib import Path

import numpy as np

from reorder_ledger.errors import Conflict, InvalidMap
from reorder_ledger.index import BLOCK, MISSING, Index, build


def files(path, rows):
    return [
        {
            "path": path,
            "rows": rows,
            "size": rows * 8,
            "sha256": hashlib.sha256(path.encode()).hexdigest(),
        }
    ]


class IndexTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.count = 0

    def tearDown(self):
        self.temp.cleanup()

    def make(self, mapping, live=None, sources=None, targets=None):
        values = np.array(mapping, dtype=np.uint64)
        if live is None:
            live = values != MISSING
        self.count += 1
        return build(
            self.root / str(self.count),
            table_uuid="test",
            parent_snapshot=1,
            schema_sha256="0" * 64,
            sources=sources or files("source", len(values)),
            targets=targets or files("target", int(np.count_nonzero(live))),
            mapping=values,
            live=live,
        )

    def test_random_permutations_and_gaps_against_a_dictionary_oracle(self):
        rng = random.Random(38345)
        for n in (1, 2, 7, 255, 1023, 1024, 1025, 3001):
            for _ in range(8):
                source_order = list(range(n))
                rng.shuffle(source_order)
                kept = source_order[: max(1, n * 3 // 4)]
                expected = {old: new for new, old in enumerate(kept)}
                values = [expected.get(i, int(MISSING)) for i in range(n)]
                info = self.make(values)
                with Index(info["path"], info["root"]) as index:
                    queries = [("source", i) for i in kept]
                    self.assertEqual(
                        index.resolve(queries), [("target", expected[i]) for i in kept]
                    )
                    if len(kept) < n:
                        missing = next(i for i in range(n) if i not in expected)
                        with self.assertRaises(Conflict):
                            index.resolve([("source", missing)])

    def test_affine_missing_run_and_packed_codecs(self):
        n = BLOCK * 4
        values = np.full(n, MISSING, dtype=np.uint64)
        values[BLOCK : 2 * BLOCK] = np.arange(BLOCK)
        for i in range(2 * BLOCK, 3 * BLOCK, 2):
            values[i] = BLOCK + (i - 2 * BLOCK) // 2
        rng = np.random.default_rng(71)
        values[3 * BLOCK :] = rng.permutation(BLOCK) + BLOCK + BLOCK // 2
        info = self.make(values)
        with Index(info["path"], info["root"]) as index:
            self.assertEqual([e[3] for e in index.entries][:2], [0, 1])
            wanted = [i for i, v in enumerate(values) if v != MISSING]
            self.assertEqual(
                index.resolve([("source", i) for i in wanted]),
                [("target", int(values[i])) for i in wanted],
            )
        # A few long runs are cheaper than a packed block.
        row = np.r_[
            np.arange(200, dtype=np.uint64),
            np.full(200, MISSING, dtype=np.uint64),
            np.arange(200, 824, dtype=np.uint64),
        ]
        run_info = self.make(row)
        self.assertEqual(run_info["codecs"][2], 1)

    def test_multifile_boundaries_and_input_order_are_exact(self):
        sources = files("a", 3) + files("b", 4)
        targets = files("x", 2) + files("y", 5)
        info = self.make([6, 2, 0, 1, 3, 5, 4], sources=sources, targets=targets)
        with Index(info["path"], info["root"]) as index:
            self.assertEqual(
                index.resolve([("b", 0), ("a", 0), ("a", 2), ("a", 0)]),
                [("x", 1), ("y", 4), ("x", 0), ("y", 4)],
            )

    def test_bijection_cannot_drop_duplicate_or_resurrect_rows(self):
        for values in ([0, 0, 1], [0, 1, 7], [0, MISSING, 2]):
            with self.assertRaises(InvalidMap):
                self.make(
                    values, live=np.ones(3, dtype=bool), targets=files("target", 3)
                )
        with self.assertRaises(FileExistsError):
            info = self.make([0, 1])
            build(
                info["path"],
                table_uuid="test",
                parent_snapshot=1,
                schema_sha256="0" * 64,
                sources=files("source", 2),
                targets=files("target", 2),
                mapping=np.arange(2, dtype=np.uint64),
                live=np.ones(2, dtype=bool),
            )

    def test_corruption_truncation_wrong_roots_and_trailing_bytes_fail(self):
        info = self.make(np.random.default_rng(7).permutation(4000))
        original = Path(info["path"]).read_bytes()
        with self.assertRaises(InvalidMap):
            Index(info["path"], "0" * 64)
        for offset in (0, 10, 20, 60, len(original) - 1):
            changed = bytearray(original)
            changed[offset] ^= 1
            path = self.root / f"bad-{offset}"
            path.write_bytes(changed)
            with self.assertRaises(InvalidMap), Index(path, info["root"]) as index:
                index.resolve([("source", i) for i in range(4000)])
        for raw in (original[:5], original[:-1], original + b"extra"):
            path = self.root / f"bad-size-{len(raw)}"
            path.write_bytes(raw)
            with self.assertRaises(InvalidMap):
                Index(path, info["root"])

    def test_one_sparse_request_does_not_read_the_full_map(self):
        n = 200_000
        info = self.make(np.random.default_rng(8).permutation(n))
        with Index(info["path"], info["root"]) as index:
            index.resolve([("source", 87), ("source", 88)])
            self.assertEqual(index.blocks_read, 1)
            self.assertLess(index.bytes_read, info["bytes"] / 10)

    def test_invalid_positions_never_alias_a_valid_row(self):
        info = self.make([1, 0])
        with Index(info["path"], info["root"]) as index:
            for query in [
                ("wrong", 0),
                ("source", -1),
                ("source", 2),
                ("source", True),
                ("source", 0.5),
            ]:
                with self.assertRaises(Conflict):
                    index.resolve([query])


if __name__ == "__main__":
    unittest.main()
