"""Actual HTTP + Arrow Flight contracts for read-only typed Catalog status methods."""
from contextlib import contextmanager
import unittest

import pyarrow as pa

from pangrova import Client, CatalogCollectionLimits, PangrovaError, ProtocolError, QueryError
from test_client import CoordinatorFixture, coordinator
from test_flight import result_server, streaming_status

TABLE = ("lake", "raw", "items")
INDEX_SQL = 'SHOW INDEXES FROM "lake"."raw"."items" WITH STATUS'
MATERIALIZATION_SQL = "SHOW MATERIALIZATIONS"
INDEX_DESCRIPTOR_SQL = 'SHOW INDEXES FROM "lake"."raw"."items"'

# These ordered fields are the published SQL metadata contracts, independent of
# the Python implementation's schema validator.
INDEX_SCHEMA = pa.schema([
    ("index_name", pa.string()), ("index_type", pa.string()), ("columns", pa.string()),
    ("state", pa.string()), ("stale_reason", pa.string()), ("created_at", pa.string()),
    ("algorithm", pa.string()), ("metric", pa.string()), ("index_id", pa.string()),
    ("generation", pa.int32()), ("build_snapshot_id", pa.string()),
    ("last_indexed_snapshot_id", pa.string()), ("updated_at", pa.string()),
    ("current_snapshot_id", pa.string()), ("publication_generation", pa.int32()),
    ("publication_snapshot_id", pa.string()), ("published_at", pa.string()),
    ("freshness_status", pa.string()), ("coverage_status", pa.string()),
    ("published_source_objects", pa.int64()), ("current_files", pa.int64()),
    ("covered_files", pa.int64()), ("coverage_ratio", pa.float64()),
])
INDEX_DESCRIPTOR_SCHEMA = pa.schema(list(INDEX_SCHEMA)[:13])
MATERIALIZATION_SCHEMA = pa.schema([
    ("name", pa.string()), ("tenant_id", pa.string()), ("kind", pa.string()), ("state", pa.string()),
    ("object_revision", pa.int64()), ("definition_revision", pa.int64()), ("definer", pa.string()),
    ("security_mode", pa.string()), ("requested_refresh_mode", pa.string()),
    ("requested_incremental_strategy", pa.string()), ("active_attempt_id", pa.string()),
    ("active_attempt_state", pa.string()), ("active_attempt_trigger", pa.string()),
    ("effective_refresh_kind", pa.string()), ("active_attempt_definition_revision", pa.int64()),
    ("active_attempt_base_object_revision", pa.int64()), ("active_attempt_matches_current_revision", pa.bool_()),
    ("published_generation", pa.string()), ("published_definition_revision", pa.int64()),
    ("published_refresh_kind", pa.string()), ("published_table", pa.string()), ("published_at", pa.string()),
    ("published_readable", pa.bool_()), ("source_freshness", pa.string()), ("source_observed_at", pa.string()),
    ("schedule_state", pa.string()), ("schedule_version", pa.int64()), ("target_lag", pa.string()),
    ("next_due_at", pa.string()), ("last_success_at", pa.string()), ("consecutive_failures", pa.int32()),
    ("created_at", pa.string()), ("updated_at", pa.string()),
])


def record(schema, rows):
    return pa.RecordBatch.from_arrays([pa.array([r.get(f.name) for r in rows], type=f.type)
                                      for f in schema], schema=schema)


def complete(schema, rows):
    return schema, [record(schema, rows)], False


def empty(schema):
    return schema, [], False


def rows_fixture():
    index_rows = [
        {"index_name": "vec", "index_type": "VECTOR", "columns": "embedding", "state": "ACTIVE",
         "algorithm": "HNSW", "metric": "COSINE", "generation": 3, "stale_reason": "",
         "current_snapshot_id": "snapshot-9", "publication_generation": 2,
         "publication_snapshot_id": "snapshot-8", "freshness_status": "CURRENT_SOURCE",
         "coverage_status": "PARTIAL", "published_source_objects": 2**53 + 17,
         "current_files": 2**53 + 19, "covered_files": 2**53 + 3, "coverage_ratio": 0.5},
        {"index_name": "restricted", "index_type": "VECTOR", "state": "ACTIVE",
         "generation": 0, "freshness_status": "UNKNOWN", "coverage_status": "UNKNOWN"},
    ]
    materialization_rows = [
        {"name": "lake.raw.rollup", "tenant_id": "tenant-a", "kind": "MATERIALIZED_VIEW",
         "state": "ACTIVE", "object_revision": 2**53 + 1, "definition_revision": 3,
         "requested_incremental_strategy": "AUTO", "active_attempt_id": "attempt-id",
         "active_attempt_definition_revision": 3, "active_attempt_base_object_revision": 2**53,
         "active_attempt_matches_current_revision": True, "published_generation": "generation-id",
         "published_definition_revision": 2, "published_readable": True, "schedule_version": 7,
         "consecutive_failures": 1, "source_freshness": "NOT_OBSERVED"},
        {"name": "lake.raw.pending", "tenant_id": "tenant-a", "kind": "DYNAMIC_TABLE",
         "state": "CREATING", "object_revision": 1, "definition_revision": 1,
         "published_readable": False, "source_freshness": "NOT_OBSERVED",
         "schedule_state": "DISABLED", "schedule_version": 1, "consecutive_failures": 0,
         "target_lag": ""},
    ]
    return index_rows, materialization_rows


@contextmanager
def statuses(replies):
    fixture = CoordinatorFixture()
    submissions, cancellations = [], []
    pending = iter(replies)
    failed = False
    with result_server() as server:
        def response(method, path, body):
            nonlocal failed
            if path == "/v1/query/submit":
                submissions.append(body["query"])
                server.schema, server.batches, failed = next(pending)
                server.eof.clear()
                return 200, fixture.receipt(body)
            if path.endswith("/cancel"):
                cancellations.append(path)
                return 202, {"query_id": fixture.query_id, "cancelled": True, "outcome": "CANCEL_ACCEPTED"}
            return 200, streaming_status(fixture, server, failed=failed)

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            yield client, submissions, cancellations


class CatalogStatusMetadataTest(unittest.TestCase):
    def test_indexes_status_preserves_typed_exact_values_restricted_nulls_and_empty(self):
        index_rows, _ = rows_fixture()
        with statuses([complete(INDEX_SCHEMA, index_rows), empty(INDEX_SCHEMA)]) as (client, sql, cancels):
            with client.iter_indexes_with_status(TABLE) as cursor:
                first = next(cursor)
                self.assertEqual(tuple(first), tuple(INDEX_SCHEMA.names))
                self.assertEqual(len(first), 23)
                self.assertIs(type(first["generation"]), int)
                self.assertEqual(first["generation"], 3)
                self.assertEqual(first["stale_reason"], "")
                self.assertEqual(first["publication_generation"], 2)
                self.assertEqual(first["published_source_objects"], 2**53 + 17)
                self.assertIs(type(first["current_files"]), int)
                self.assertEqual(first["current_files"], 2**53 + 19)
                self.assertIs(type(first["coverage_ratio"]), float)
                self.assertEqual(first["coverage_ratio"], 0.5)
                second = next(cursor)
                self.assertEqual(second["generation"], 0)
                for field in ("publication_generation", "publication_snapshot_id", "published_source_objects",
                              "current_files", "covered_files", "coverage_ratio"):
                    self.assertIsNone(second[field])
                with self.assertRaises(StopIteration):
                    next(cursor)
                self.assertEqual(first["published_source_objects"], 2**53 + 17)
            self.assertEqual(client.list_indexes_with_status(TABLE), [])
            self.assertEqual(sql, [INDEX_SQL, INDEX_SQL])
            self.assertEqual(cancels, [])

    def test_materializations_preserve_typed_revisions_boolean_unpublished_nulls_and_empty(self):
        _, materialization_rows = rows_fixture()
        with statuses([complete(MATERIALIZATION_SCHEMA, materialization_rows),
                       empty(MATERIALIZATION_SCHEMA)]) as (client, sql, cancels):
            listed = client.list_materializations()
            self.assertEqual(len(listed), 2)
            first, second = listed
            self.assertEqual(tuple(first), tuple(MATERIALIZATION_SCHEMA.names))
            self.assertEqual(len(first), 33)
            self.assertIs(type(first["object_revision"]), int)
            self.assertEqual(first["object_revision"], 2**53 + 1)
            self.assertEqual(first["active_attempt_base_object_revision"], 2**53)
            self.assertIs(first["active_attempt_matches_current_revision"], True)
            self.assertEqual(first["published_generation"], "generation-id")
            self.assertIs(first["published_readable"], True)
            self.assertIsNone(first["source_observed_at"])
            self.assertIs(type(first["schedule_version"]), int)
            self.assertEqual(second["consecutive_failures"], 0)
            self.assertIs(second["published_readable"], False)
            self.assertEqual(second["target_lag"], "")
            for field in ("active_attempt_id", "active_attempt_definition_revision",
                          "active_attempt_matches_current_revision", "published_generation",
                          "published_definition_revision", "published_at", "source_observed_at"):
                self.assertIsNone(second[field])
            with client.iter_materializations() as cursor:
                self.assertEqual(list(cursor), [])
            self.assertEqual(sql, [MATERIALIZATION_SQL, MATERIALIZATION_SQL])
            self.assertEqual(cancels, [])

    def test_index_status_rejects_descriptor_only_wrong_type_and_reordering_without_fallback(self):
        bad_ratio = INDEX_SCHEMA.set(22, pa.field("coverage_ratio", pa.string()))
        reordered = pa.schema([INDEX_SCHEMA.field(1), INDEX_SCHEMA.field(0), *list(INDEX_SCHEMA)[2:]])
        wide_generation = INDEX_SCHEMA.set(9, pa.field("generation", pa.int64()))
        for schema in (pa.schema(list(INDEX_SCHEMA)[:13]), bad_ratio, reordered, wide_generation):
            with self.subTest(schema=schema), statuses([empty(schema)]) as (client, sql, cancels):
                with self.assertRaises(ProtocolError):
                    client.list_indexes_with_status(TABLE)
                self.assertEqual(sql, [INDEX_SQL])
                self.assertEqual(len(cancels), 1)

    def test_materializations_reject_wrong_name_revision_and_boolean_without_fallback(self):
        wrong_name = MATERIALIZATION_SCHEMA.set(0, pa.field("incorrect_name", pa.string()))
        text_revision = MATERIALIZATION_SCHEMA.set(4, pa.field("object_revision", pa.string()))
        integer_boolean = MATERIALIZATION_SCHEMA.set(22, pa.field("published_readable", pa.int64()))
        for schema in (wrong_name, text_revision, integer_boolean):
            with self.subTest(schema=schema), statuses([empty(schema)]) as (client, sql, cancels):
                with self.assertRaises(ProtocolError):
                    client.list_materializations()
                self.assertEqual(sql, [MATERIALIZATION_SQL])
                self.assertEqual(len(cancels), 1)

    def test_status_uses_original_query_error_and_bounded_collection(self):
        index_rows, materialization_rows = rows_fixture()
        for sql, schema, rows, read in (
                (INDEX_SQL, INDEX_SCHEMA, index_rows, lambda c: c.list_indexes_with_status(TABLE)),
                (MATERIALIZATION_SQL, MATERIALIZATION_SCHEMA, materialization_rows, lambda c: c.list_materializations())):
            with self.subTest(sql=sql), statuses([(schema, [record(schema, rows)], True)]) as (client, submitted, cancels):
                with self.assertRaisesRegex(QueryError, "fixture terminal failure"):
                    read(client)
                self.assertEqual(submitted, [sql])
                self.assertEqual(cancels, [])
        with statuses([complete(INDEX_SCHEMA, index_rows)]) as (client, sql, cancels):
            with self.assertRaisesRegex(PangrovaError, "collection limit exceeded"):
                client.list_indexes_with_status(TABLE, limits=CatalogCollectionLimits(max_rows=1))
            self.assertEqual(sql, [INDEX_SQL])
            self.assertEqual(len(cancels), 1)


class IndexDescriptorMetadataTest(unittest.TestCase):
    def test_descriptor_preserves_ordered_nullable_typed_values_and_empty(self):
        index_rows, _ = rows_fixture()
        index_rows[0]["generation"] = 2**31 - 1
        with statuses([complete(INDEX_DESCRIPTOR_SCHEMA, index_rows),
                       complete(INDEX_DESCRIPTOR_SCHEMA, index_rows),
                       empty(INDEX_DESCRIPTOR_SCHEMA)]) as (client, sql, cancels):
            with client.iter_indexes(TABLE) as cursor:
                first, second = list(cursor)
                self.assertEqual(tuple(first), tuple(INDEX_DESCRIPTOR_SCHEMA.names))
                self.assertEqual(len(first), 13)
                self.assertEqual(first["index_name"], "vec")
                self.assertEqual(first["generation"], 2**31 - 1)
                self.assertIs(type(first["generation"]), int)
                self.assertEqual(first["stale_reason"], "")
                self.assertEqual(second["generation"], 0)
                self.assertIsNone(second["algorithm"])
                self.assertIsNone(second["build_snapshot_id"])
            self.assertEqual(client.list_indexes(TABLE), [first, second])
            self.assertEqual(client.list_indexes(TABLE), [])
            self.assertEqual(sql, [INDEX_DESCRIPTOR_SQL] * 3)
            self.assertEqual(cancels, [])

    def test_descriptor_rejects_wrong_width_order_name_and_physical_type_without_fallback(self):
        wrong_name = INDEX_DESCRIPTOR_SCHEMA.set(0, pa.field("incorrect_name", pa.string()))
        wrong_width = INDEX_DESCRIPTOR_SCHEMA.set(9, pa.field("generation", pa.int64()))
        wrong_type = INDEX_DESCRIPTOR_SCHEMA.set(9, pa.field("generation", pa.string()))
        short = pa.schema(list(INDEX_DESCRIPTOR_SCHEMA)[:12])
        reordered = pa.schema([INDEX_DESCRIPTOR_SCHEMA.field(1), INDEX_DESCRIPTOR_SCHEMA.field(0),
                               *list(INDEX_DESCRIPTOR_SCHEMA)[2:]])
        replies = [empty(schema) for schema in (wrong_name, wrong_width, short, reordered, INDEX_SCHEMA)]
        replies.append(complete(wrong_type, [{"index_name": "vec", "generation": "3"}]))
        for reply in replies:
            with self.subTest(schema=reply[0]), statuses([reply]) as (client, sql, cancels):
                with self.assertRaises(ProtocolError):
                    client.list_indexes(TABLE)
                self.assertEqual(sql, [INDEX_DESCRIPTOR_SQL])
                self.assertEqual(len(cancels), 1)

    def test_descriptor_uses_original_query_failure(self):
        index_rows, _ = rows_fixture()
        with statuses([(INDEX_DESCRIPTOR_SCHEMA, [record(INDEX_DESCRIPTOR_SCHEMA, index_rows)], True)]) as (
                client, sql, cancels):
            with self.assertRaisesRegex(QueryError, "fixture terminal failure"):
                client.list_indexes(TABLE)
            self.assertEqual(sql, [INDEX_DESCRIPTOR_SQL])
            self.assertEqual(cancels, [])
