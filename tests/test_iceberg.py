import dataclasses
import os
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.manifest import ManifestContent, ManifestEntryStatus
from pyiceberg.types import LongType

from reorder_ledger.errors import Conflict, InvalidMap, Unsupported
from reorder_ledger.external import compact_external
from reorder_ledger.iceberg import commit, compact_sorted, entries, prepare


def bag(table):
    return Counter(tuple(row.values()) for row in table.scan().to_arrow().to_pylist())


class IcebergTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.uri = f"sqlite:///{self.root}/catalog.db"
        self.catalog = SqlCatalog(
            "test", uri=self.uri, warehouse=str(self.root / "warehouse")
        )
        self.catalog.create_namespace("test")
        self.schema = pa.schema([("id", pa.int64()), ("value", pa.string())])
        self.table = self.catalog.create_table(
            "test.rows", self.schema, properties={"format-version": "2"}
        )
        self.base = [(8, "z"), (2, "b"), (3, None), (2, "b"), (7, "e"), (1, "a")]
        self.table.append(
            pa.Table.from_pylist(
                [{"id": i, "value": v} for i, v in self.base], schema=self.schema
            )
        )
        self.file = entries(self.table)[ManifestContent.DATA][0].data_file.file_path

    def tearDown(self):
        self.temp.cleanup()

    def test_two_sorts_transport_precomputed_update_and_preserve_duplicate_null_rows(
        self,
    ):
        replacement = pa.Table.from_pylist(
            [{"id": 8, "value": "already computed"}], schema=self.schema
        )
        mutation = prepare(self.table, [(self.file, 0)], replacement=replacement)
        original = bag(self.table)
        first = compact_sorted(self.table, ["id"], rows_per_file=2)
        self.assertEqual(bag(self.table), original)
        second = compact_sorted(self.table, ["value"], rows_per_file=3)
        self.assertEqual(bag(self.table), original)
        result = commit(self.table, mutation)
        self.assertEqual(result["maps"], 2)
        expected = Counter(self.base)
        expected[(8, "z")] -= 1
        expected[(8, "already computed")] += 1
        self.assertEqual(bag(self.table), +expected)
        self.assertTrue(first["root"] and second["root"])
        # Repeating the exact operation after success cannot insert it twice.
        again = commit(self.table, mutation)
        self.assertEqual(again["already_committed"], result["snapshot"])
        self.assertEqual(bag(self.table), +expected)

    def test_base_deletes_are_not_resurrected_by_a_sort(self):
        commit(self.table, prepare(self.table, [(self.file, 1), (self.file, 2)]))
        mutation = prepare(self.table, [(self.file, 4)])
        expected = bag(self.table)
        compact_sorted(self.table, ["value"], rows_per_file=2)
        self.assertEqual(bag(self.table), expected)
        commit(self.table, mutation)
        expected[(7, "e")] -= 1
        self.assertEqual(bag(self.table), +expected)

    def test_bench_reader_applies_position_deletes_before_global_features(self):
        import duckdb

        from benchmarks.impact import fixture, query

        connection = duckdb.connect()
        data = fixture(connection, 20000)
        table = self.catalog.create_table(
            "test.workload", data.schema, properties={"format-version": "2"}
        )
        table.append(data)
        positions, output = query(connection, table, "analytics-features")
        self.assertGreater(len(positions), 0)
        batch = prepare(
            table,
            positions,
            replacement=output,
            preserve_columns=["id", "cohort", "payload"],
        )
        commit(table, batch)
        _, repeated = query(connection, table, "analytics-features")
        self.assertEqual(
            sorted(output.to_pylist(), key=lambda r: r["id"]),
            sorted(repeated.to_pylist(), key=lambda r: r["id"]),
        )
        self.assertEqual(table.scan().count(), len(data))

    @unittest.skipUnless(os.getenv("REORDER_VERIFY_DUCKDB"), "independent reader")
    def test_paired_benchmark_reuses_connection_after_fingerprint(self):
        from benchmarks.impact import run

        result = run(20000, 1)
        self.assertTrue(result["rounds"][0]["two_reader_table_fingerprint_equal"])

    def test_genuine_write_overlap_still_aborts(self):
        old = prepare(self.table, [(self.file, 0)], scope="position-readset")
        peer = prepare(self.table, [(self.file, 0)])
        compact_sorted(self.table, ["id"])
        commit(self.table, peer)
        before = bag(self.table)
        with self.assertRaises(Conflict):
            commit(self.table, old)
        self.assertEqual(bag(self.table), before)

    def test_read_dependency_overlap_aborts_even_for_disjoint_writes(self):
        old = prepare(
            self.table,
            [(self.file, 0)],
            reads=[(self.file, 0), (self.file, 2)],
            scope="position-readset",
        )
        peer = prepare(self.table, [(self.file, 2)])
        compact_sorted(self.table, ["id"])
        commit(self.table, peer)
        with self.assertRaises(Conflict):
            commit(self.table, old)

    def test_disjoint_prepared_batches_survive_earlier_batch_commits(self):
        batches = [
            prepare(self.table, [(self.file, p)], scope="position-readset")
            for p in (0, 1, 2, 3)
        ]
        compact_sorted(self.table, ["id"], rows_per_file=2)
        for batch in batches:
            commit(self.table, batch)
        self.assertEqual(bag(self.table), Counter(self.base[4:]))

    def test_global_projection_job_survives_result_column_updates_and_two_sorts(self):
        total = sum(i for i, _ in self.base)
        output = pa.Table.from_pylist(
            [{"id": 8, "value": f"total={total}"}], schema=self.schema
        )
        pending = prepare(
            self.table,
            [(self.file, 0)],
            replacement=output,
            scope="projection",
            read_columns=["id"],
            preserve_columns=["id"],
        )
        peer = prepare(
            self.table,
            [(self.file, 4)],
            replacement=pa.Table.from_pylist(
                [{"id": 7, "value": "peer result"}], schema=self.schema
            ),
            preserve_columns=["id"],
        )
        compact_sorted(self.table, ["id"], rows_per_file=2)
        commit(self.table, peer)
        compact_sorted(self.table, ["value"], rows_per_file=2)
        result = commit(self.table, pending)
        expected = Counter(self.base)
        expected[(8, "z")] -= 1
        expected[(7, "e")] -= 1
        expected[(8, f"total={total}")] += 1
        expected[(7, "peer result")] += 1
        self.assertEqual(bag(self.table), +expected)
        self.assertEqual(result["maps"], 2)

    def test_projection_contract_blocks_a_true_input_column_change(self):
        pending = prepare(
            self.table, [(self.file, 0)], scope="projection", read_columns=["id"]
        )
        peer = prepare(
            self.table,
            [(self.file, 4)],
            replacement=pa.Table.from_pylist(
                [{"id": 70, "value": "e"}], schema=self.schema
            ),
            preserve_columns=["value"],
        )
        commit(self.table, peer)
        with self.assertRaisesRegex(Conflict, "input projection"):
            commit(self.table, pending)

    def test_projection_contract_blocks_row_membership_changes(self):
        pending = prepare(
            self.table, [(self.file, 0)], scope="projection", read_columns=["id"]
        )
        commit(self.table, prepare(self.table, [(self.file, 4)]))
        with self.assertRaisesRegex(Conflict, "input projection"):
            commit(self.table, pending)

    def test_copied_receipt_cannot_disguise_an_append_as_projection_preserving(self):
        pending = prepare(
            self.table, [(self.file, 0)], scope="projection", read_columns=["id"]
        )
        peer = prepare(
            self.table,
            [(self.file, 4)],
            replacement=pa.Table.from_pylist(
                [{"id": 7, "value": "peer"}], schema=self.schema
            ),
            preserve_columns=["id"],
        )
        commit(self.table, peer)
        copied = dict(self.table.current_snapshot().summary.additional_properties)
        self.table.append(
            pa.Table.from_pylist([{"id": 99, "value": "new row"}], schema=self.schema),
            snapshot_properties=copied,
        )
        with self.assertRaisesRegex(Conflict, "copied metadata"):
            commit(self.table, pending)

    def test_false_column_preservation_declaration_cannot_be_published(self):
        replacement = pa.Table.from_pylist(
            [{"id": 80, "value": "changed"}], schema=self.schema
        )
        with self.assertRaisesRegex(Conflict, "actually changed"):
            prepare(
                self.table,
                [(self.file, 0)],
                replacement=replacement,
                preserve_columns=["id"],
            )
        batch = prepare(self.table, [(self.file, 0)], replacement=replacement)
        field_id = self.table.schema().find_field("id").field_id
        forged = dataclasses.replace(batch, preserved_columns=(field_id,))
        head = self.table.current_snapshot().snapshot_id
        with self.assertRaisesRegex(Conflict, "actually changed"):
            commit(self.table, forged)
        self.assertEqual(self.table.current_snapshot().snapshot_id, head)
        self.assertEqual(bag(self.table), Counter(self.base))

    def test_preservation_receipt_requires_equal_row_multiplicity(self):
        replacement = pa.Table.from_pylist(
            [{"id": 8, "value": "x"}, {"id": 8, "value": "x"}], schema=self.schema
        )
        with self.assertRaisesRegex(Conflict, "one replacement"):
            prepare(
                self.table,
                [(self.file, 0)],
                replacement=replacement,
                preserve_columns=["id"],
            )

    def test_projection_preservation_handles_nulls_and_saved_contracts(self):
        pending = prepare(
            self.table, [(self.file, 0)], scope="projection", read_columns=["value"]
        )
        packet = self.root / "projection.json"
        pending.save(packet)
        loaded = type(pending).load(packet)
        self.assertEqual(loaded.digest, pending.digest)
        peer = prepare(
            self.table,
            [(self.file, 2)],
            replacement=pa.Table.from_pylist(
                [{"id": 30, "value": None}], schema=self.schema
            ),
            preserve_columns=["value"],
        )
        commit(self.table, peer)
        commit(self.table, loaded)
        self.assertEqual(sum(bag(self.table).values()), len(self.base) - 1)
        self.assertIn((30, None), bag(self.table))

    def test_preserved_projection_does_not_allow_overwriting_the_same_row(self):
        pending = prepare(
            self.table, [(self.file, 0)], scope="projection", read_columns=["id"]
        )
        peer = prepare(
            self.table,
            [(self.file, 0)],
            replacement=pa.Table.from_pylist(
                [{"id": 8, "value": "newer"}], schema=self.schema
            ),
            preserve_columns=["id"],
        )
        commit(self.table, peer)
        with self.assertRaisesRegex(Conflict, "read set"):
            commit(self.table, pending)

    def test_layout_only_query_batch_rejects_any_intervening_logical_mutation(self):
        old = prepare(self.table, [(self.file, 0)])
        peer = prepare(self.table, [(self.file, 3)])
        compact_sorted(self.table, ["id"])
        commit(self.table, peer)
        with self.assertRaisesRegex(Conflict, "query-level revalidation"):
            commit(self.table, old)

    def test_spilling_engine_capture_has_the_same_row_and_rebase_contract(self):
        before = bag(self.table)
        mutation = prepare(self.table, [(self.file, 0)])
        info = compact_external(
            self.table,
            ["value"],
            rows_per_file=2,
            memory_limit_mb=32,
            spill_limit_mb=32,
        )
        self.assertEqual(info["output_row_batch_limit"], 2)
        self.assertEqual(bag(self.table), before)
        commit(self.table, mutation)
        self.assertEqual(bag(self.table), Counter(self.base[1:]))

    def test_uncaptured_layout_requires_retry_instead_of_guessing_positions(self):
        mutation = prepare(self.table, [(self.file, 0)])
        compact_sorted(self.table, ["id"], capture_map=False)
        with self.assertRaises(Conflict):
            commit(self.table, mutation)

    def test_external_sort_with_real_spill_and_wide_rows(self):
        if os.environ.get("REORDER_LARGE_TESTS") != "1":
            self.skipTest("Hosted pressure test; needs dedicated scratch space")
        import duckdb

        c = duckdb.connect()
        data = c.sql(
            "SELECT i::BIGINT AS id, md5(i::VARCHAR)||md5((i+97)::VARCHAR)||md5((i+7919)::VARCHAR)||md5((i+65537)::VARCHAR) AS value FROM range(400000) t(i)"
        ).to_arrow_table()
        self.table.overwrite(data)
        before = bag(self.table)
        f = entries(self.table)[ManifestContent.DATA][0].data_file.file_path
        mutation = prepare(self.table, [(f, 0)])
        info = compact_external(
            self.table,
            ["value"],
            rows_per_file=8192,
            memory_limit_mb=64,
            spill_limit_mb=1024,
        )
        self.assertGreater(info["observed_peak_spill_file_bytes"], 0)
        self.assertEqual(bag(self.table), before)
        commit(self.table, mutation)
        self.assertEqual(sum(bag(self.table).values()), 399999)

    def test_new_process_reopens_catalog_map_and_prepared_batch(self):
        mutation = prepare(self.table, [(self.file, 0)])
        packet = self.root / "mutation.json"
        mutation.save(packet)
        compact_sorted(self.table, ["id"])
        code = """
import sys
from pyiceberg.catalog.sql import SqlCatalog
from reorder_ledger.iceberg import Mutation,commit
c=SqlCatalog('test',uri=sys.argv[1],warehouse=sys.argv[2])
t=c.load_table('test.rows')
r=commit(t,Mutation.load(sys.argv[3]))
assert r['maps']==1
print('fresh process committed captured batch')
"""
        run = subprocess.run(
            [
                sys.executable,
                "-c",
                code,
                self.uri,
                str(self.root / "warehouse"),
                str(packet),
            ],
            check=False,
            env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        self.table.refresh()
        self.assertEqual(bag(self.table), Counter(self.base[1:]))

    def test_catalog_cas_conflict_rebases_original_batch_again(self):
        mutation = prepare(self.table, [(self.file, 0)])
        peer = self.catalog.load_table("test.rows")
        calls = []

        def intervene(attempt):
            calls.append(attempt)
            if attempt == 0:
                compact_sorted(peer, ["id"], rows_per_file=2)

        result = commit(self.table, mutation, before_cas=intervene)
        self.assertEqual(result["attempts"], 2)
        self.assertEqual(result["maps"], 1)
        self.assertEqual(calls, [0, 1])
        self.assertEqual(bag(self.table), Counter(self.base[1:]))

    def test_one_attempt_cannot_overwrite_a_concurrent_catalog_head(self):
        mutation = prepare(self.table, [(self.file, 0)])
        peer = self.catalog.load_table("test.rows")
        with self.assertRaises(Conflict):
            commit(
                self.table,
                mutation,
                attempts=1,
                before_cas=lambda _: compact_sorted(peer, ["id"]),
            )
        self.table.refresh()
        self.assertEqual(bag(self.table), Counter(self.base))

    def test_unknown_logical_change_and_schema_change_require_revalidation(self):
        mutation = prepare(self.table, [(self.file, 0)])
        self.table.append(
            pa.Table.from_pylist([{"id": 99, "value": "new"}], schema=self.schema)
        )
        with self.assertRaises(Conflict):
            commit(self.table, mutation)
        fresh = prepare(self.table, [(self.file, 0)])
        with self.table.update_schema() as update:
            update.add_column("extra", LongType())
        with self.assertRaises(Conflict):
            commit(self.table, fresh)

    def test_same_column_name_with_a_new_field_id_cannot_copy_old_values(self):
        with self.table.update_schema() as update:
            update.delete_column("value")
        with self.table.update_schema() as update:
            update.add_column("value", LongType())
        head = self.table.current_snapshot().snapshot_id
        for compactor in (compact_sorted, compact_external):
            with self.assertRaises(Unsupported):
                compactor(self.table, ["id"])
            self.assertEqual(self.table.current_snapshot().snapshot_id, head)

    def test_wrong_table_missing_map_and_corruption_do_not_commit(self):
        mutation = prepare(self.table, [(self.file, 0)])
        other = self.catalog.create_table(
            "test.other", self.schema, properties={"format-version": "2"}
        )
        with self.assertRaises(Conflict):
            commit(other, mutation)
        info = compact_sorted(self.table, ["id"])
        path = Path(info["path"])
        raw = path.read_bytes()
        path.unlink()
        with self.assertRaises(Conflict):
            commit(self.table, mutation)
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
        with self.assertRaises(InvalidMap):
            commit(self.table, mutation)
        self.assertEqual(bag(self.table), Counter(self.base))

    def test_prepared_output_mutation_is_detected(self):
        replacement = pa.Table.from_pylist(
            [{"id": 8, "value": "replacement"}], schema=self.schema
        )
        mutation = prepare(self.table, [(self.file, 0)], replacement=replacement)
        path = Path(mutation.additions[0][0].removeprefix("file://"))
        path.write_bytes(path.read_bytes() + b"modified")
        with self.assertRaises(Conflict):
            commit(self.table, mutation)
        self.assertEqual(bag(self.table), Counter(self.base))

    def test_mutation_validation_rejects_undeclared_writes_and_noninteger_positions(
        self,
    ):
        mutation = prepare(self.table, [(self.file, 0)])
        for changed in (
            {"deletes": ((self.file, 2),)},
            {"reads": ((self.file, True),)},
            {"operation_id": "wrong"},
        ):
            with self.assertRaises(Conflict):
                dataclasses.replace(mutation, **changed)

    def test_manifests_preserve_deleted_and_existing_status_and_sequences(self):
        old = entries(self.table)[ManifestContent.DATA][0]
        info = compact_sorted(self.table, ["id"])
        snapshot = self.table.metadata.snapshot_by_id(info["snapshot"])
        records = [
            e
            for m in snapshot.manifests(self.table.io)
            for e in m.fetch_manifest_entry(self.table.io, discard_deleted=False)
        ]
        removed = next(e for e in records if e.data_file.file_path == self.file)
        self.assertEqual(removed.status, ManifestEntryStatus.DELETED)
        self.assertEqual(removed.sequence_number, old.sequence_number)
        self.assertEqual(len(self.table.scan().to_arrow()), len(self.base))

    def test_independent_duckdb_reader_sees_the_same_standard_table(self):
        if os.environ.get("REORDER_VERIFY_DUCKDB") != "1":
            self.skipTest(
                "Enable REORDER_VERIFY_DUCKDB=1 after installing the official Iceberg extension"
            )
        import duckdb

        mutation = prepare(
            self.table,
            [(self.file, 0)],
            replacement=pa.Table.from_pylist(
                [{"id": 8, "value": "updated"}], schema=self.schema
            ),
        )
        compact_sorted(self.table, ["value"], rows_per_file=2)
        commit(self.table, mutation)
        connection = duckdb.connect()
        connection.execute("LOAD iceberg")
        result = connection.execute(
            "SELECT * FROM iceberg_scan(?)", [self.table.metadata_location]
        ).fetchall()
        self.assertEqual(Counter(result), bag(self.table))


if __name__ == "__main__":
    unittest.main()
