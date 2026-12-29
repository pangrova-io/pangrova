"""Public SHOW SEMANTIC VIEWS / SHOW EMBEDDING MODELS via actual HTTP and Flight."""
import unittest

import pyarrow as pa

from pangrova import (CatalogCollectionLimits, EmbeddingModelDescription, PangrovaError, ProtocolError,
                      QueryError, SemanticViewStatus)
from test_catalog_status_metadata import complete, empty, record, statuses


# Keep the test schema independent of the SDK's decoder. These are the exact
# published SHOW column names and physical types from the Coordinator.
SEMANTIC = pa.schema([
    ("catalog_name", pa.string()), ("schema_name", pa.string()), ("view_name", pa.string()),
    ("version", pa.int64()), ("active", pa.bool_()), ("active_version", pa.int64()),
    ("publication_epoch", pa.int64()), ("validation_state", pa.string()), ("owner", pa.string()),
    ("created_at", pa.string()),
])
EMBEDDING = pa.schema([
    ("name", pa.string()), ("provider", pa.string()), ("endpoint", pa.string()),
    ("dimension", pa.int32()), ("max_batch_size", pa.int32()), ("version", pa.int32()),
    ("deployment_version", pa.string()), ("deployment_signature_sha256", pa.string()),
])
SEMANTIC_SQL = "SHOW SEMANTIC VIEWS"
EMBEDDING_SQL = "SHOW EMBEDDING MODELS"
SEMANTIC_ROWS = [
    {"catalog_name": "lake", "schema_name": "sales", "view_name": "unpublished",
     "version": 2**53 + 1, "active": False, "active_version": None, "publication_epoch": 0,
     "validation_state": "VALIDATED", "owner": "analyst", "created_at": "2026-01-01T00:00:00Z"},
    {"catalog_name": "lake", "schema_name": "sales", "view_name": "published",
     "version": 2**53 + 3, "active": True, "active_version": 2**53 + 3,
     "publication_epoch": 2**53 + 5, "validation_state": "VALIDATED", "owner": "analyst",
     "created_at": "2026-01-02T00:00:00Z"},
]
EMBEDDING_ROWS = [
    {"name": "embed", "provider": "example", "endpoint": "https://models.example",
     "dimension": 384, "max_batch_size": 32, "version": 2**31 - 1,
     "deployment_version": "model-3", "deployment_signature_sha256": "a" * 64},
    {"name": "embed2", "provider": "example", "endpoint": "https://models.example",
     "dimension": 768, "max_batch_size": 16, "version": 0,
     "deployment_version": "model-1", "deployment_signature_sha256": "b" * 64},
]


class SemanticModelMetadataTest(unittest.TestCase):
    def test_semantic_views_use_formal_scope_and_typed_rows(self):
        self.assertEqual(tuple(SemanticViewStatus.__annotations__), tuple(SEMANTIC.names))
        with statuses([complete(SEMANTIC, SEMANTIC_ROWS)] * 3 + [empty(SEMANTIC)]) as (
                client, sql, cancels):
            with client.iter_semantic_views() as cursor:
                rows = list(cursor)
                self.assertEqual(rows, SEMANTIC_ROWS)
                self.assertEqual(tuple(rows[0]), tuple(SEMANTIC.names))
                self.assertIs(rows[0]["active"], False)
                self.assertIsNone(rows[0]["active_version"])
                self.assertIs(type(rows[1]["active_version"]), int)
                self.assertEqual(rows[1]["active_version"], 2**53 + 3)
            self.assertEqual(client.list_semantic_views(("sales",)), SEMANTIC_ROWS)
            self.assertEqual(client.list_semantic_views(("lake", "sales")), SEMANTIC_ROWS)
            self.assertEqual(client.list_semantic_views(), [])
            self.assertEqual(sql, [SEMANTIC_SQL, SEMANTIC_SQL + ' FROM "sales"',
                                   SEMANTIC_SQL + ' FROM "lake"."sales"', SEMANTIC_SQL])
            self.assertEqual(cancels, [])

    def test_embedding_models_preserve_values_and_empty(self):
        self.assertEqual(tuple(EmbeddingModelDescription.__annotations__), tuple(EMBEDDING.names))
        with statuses([complete(EMBEDDING, EMBEDDING_ROWS)] * 2 + [empty(EMBEDDING)]) as (
                client, sql, cancels):
            with client.iter_embedding_models() as cursor:
                rows = list(cursor)
                self.assertEqual(rows, EMBEDDING_ROWS)
                self.assertEqual(tuple(rows[0]), tuple(EMBEDDING.names))
                self.assertIs(type(rows[0]["dimension"]), int)
                self.assertEqual(rows[0]["version"], 2**31 - 1)
                self.assertEqual(rows[1]["version"], 0)
            self.assertEqual(client.list_embedding_models(), EMBEDDING_ROWS)
            self.assertEqual(client.list_embedding_models(), [])
            self.assertEqual(sql, [EMBEDDING_SQL] * 3)
            self.assertEqual(cancels, [])

    def test_typed_schemas_reject_wrong_width_and_order_even_when_empty(self):
        for schema, command, read in (
                (SEMANTIC, SEMANTIC_SQL, lambda c: c.list_semantic_views()),
                (EMBEDDING, EMBEDDING_SQL, lambda c: c.list_embedding_models())):
            wrong_number = 3
            invalid_schemas = (
                schema.set(wrong_number, pa.field(schema.field(wrong_number).name, pa.string())),
                pa.schema([schema.field(1), schema.field(0), *list(schema)[2:]]),
                pa.schema(list(schema)[:-1]),
            )
            for invalid in invalid_schemas:
                with self.subTest(command=command, schema=invalid), statuses([empty(invalid)]) as (
                        client, sql, cancels):
                    with self.assertRaises(ProtocolError):
                        read(client)
                    self.assertEqual(sql, [command])
                    self.assertEqual(len(cancels), 1)

    def test_real_terminal_failure_and_collection_bound_are_not_empty_success(self):
        for schema, rows, command, read in (
                (SEMANTIC, SEMANTIC_ROWS, SEMANTIC_SQL,
                 lambda c, **kw: c.list_semantic_views(**kw)),
                (EMBEDDING, EMBEDDING_ROWS, EMBEDDING_SQL,
                 lambda c, **kw: c.list_embedding_models(**kw))):
            with self.subTest(command=command), statuses([(schema, [record(schema, rows)], True)]) as (
                    client, sql, cancels):
                with self.assertRaisesRegex(QueryError, "fixture terminal failure"):
                    read(client)
                self.assertEqual(sql, [command])
                self.assertEqual(cancels, [])
            with self.subTest(command=command), statuses([complete(schema, rows)]) as (
                    client, sql, cancels):
                with self.assertRaisesRegex(PangrovaError, "collection limit exceeded"):
                    read(client, limits=CatalogCollectionLimits(max_rows=1))
                self.assertEqual(sql, [command])
                self.assertEqual(len(cancels), 1)

    def test_invalid_scope_does_not_submit_sql(self):
        with statuses([]) as (client, sql, cancels):
            for scope in ("sales", (), ("lake", "sales", "revenue")):
                with self.subTest(scope=scope), self.assertRaises(ValueError):
                    client.list_semantic_views(scope)
            self.assertEqual(sql, [])
            self.assertEqual(cancels, [])


if __name__ == "__main__":
    unittest.main()
