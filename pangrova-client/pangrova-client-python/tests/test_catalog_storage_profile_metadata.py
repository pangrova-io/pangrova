"""Synthetic visible storage-profile metadata over the public HTTP/Flight client."""
import unittest
from typing import get_type_hints

import pyarrow as pa

from pangrova import CatalogCollectionLimits, PangrovaError, ProtocolError, QueryError
from test_catalog_status_metadata import complete, empty, record, statuses

SQL = "SHOW STORAGE PROFILES"
# The independently declared existing Java Catalog Metadata public SQL schema.
SCHEMA = pa.schema([(name, pa.string()) for name in ("name", "type", "bucket", "region", "endpoint")])
ROWS = [
    {"name": "fixture-a", "type": "S3", "bucket": None, "region": None, "endpoint": None},
    {"name": "fixture-b", "type": "GCS", "bucket": "fixture-bucket", "region": "",
     "endpoint": "https://storage.example.invalid"},
]


class CatalogStorageProfileMetadataTest(unittest.TestCase):
    def test_public_iterator_and_list_keep_only_five_columns_and_native_nulls(self):
        with statuses([complete(SCHEMA, ROWS), complete(SCHEMA, ROWS), empty(SCHEMA)]) as (client, sql, cancels):
            with client.iter_storage_profiles() as cursor:
                self.assertEqual(sql, [])
                first = next(cursor)
                self.assertEqual(tuple(first), tuple(SCHEMA.names))
                self.assertEqual(first, ROWS[0])
                self.assertIsNone(first["bucket"])
                self.assertIsNone(first["region"])
                self.assertIsNone(first["endpoint"])
                self.assertEqual(next(cursor), ROWS[1])
                with self.assertRaises(StopIteration):
                    next(cursor)
                self.assertEqual(first, ROWS[0])
            self.assertEqual(client.list_storage_profiles(), ROWS)
            self.assertEqual(client.list_storage_profiles(), [])
            self.assertEqual(sql, [SQL] * 3)
            self.assertEqual(cancels, [])

        # The public result description exposes exactly the native SQL fields.
        from pangrova import StorageProfileDescription
        from pangrova.catalog import StorageProfileDescription as CatalogStorageProfileDescription
        self.assertIs(StorageProfileDescription, CatalogStorageProfileDescription)
        self.assertEqual(get_type_hints(StorageProfileDescription),
                         {name: str | None for name in SCHEMA.names})

    def test_even_empty_result_requires_exact_order_width_names_and_arrow_types(self):
        malformed = [
            SCHEMA.set(0, pa.field("profile_name", pa.string())),
            pa.schema([SCHEMA.field(0), SCHEMA.field(1), SCHEMA.field(3), SCHEMA.field(2), SCHEMA.field(4)]),
            pa.schema(list(SCHEMA)[:4]),
            SCHEMA.append(pa.field("unexpected", pa.string())),
            # A synthetic extra field name only; no values or credentials are accessed.
            SCHEMA.append(pa.field("credentials", pa.string())),
            SCHEMA.set(3, pa.field("region", pa.int32())),
            SCHEMA.set(4, pa.field("endpoint", pa.large_string())),
            SCHEMA.set(2, pa.field("bucket", pa.null())),
            SCHEMA.set(3, pa.field("bucket", pa.string())),
        ]
        with statuses([empty(schema) for schema in malformed]) as (client, sql, cancels):
            for schema in malformed:
                with self.subTest(schema=schema):
                    with self.assertRaises(ProtocolError):
                        client.list_storage_profiles()
            self.assertEqual(sql, [SQL] * len(malformed))
            self.assertEqual(len(cancels), len(malformed))

    def test_terminal_error_remains_original_query_failure(self):
        with statuses([(SCHEMA, [record(SCHEMA, ROWS)], True)]) as (client, sql, cancels):
            with self.assertRaisesRegex(QueryError, "fixture terminal failure"):
                client.list_storage_profiles()
            self.assertEqual(sql, [SQL])
            self.assertEqual(cancels, [])

    def test_collection_limits_and_early_close_cancel_one_original_query_each(self):
        with statuses([complete(SCHEMA, ROWS), complete(SCHEMA, ROWS)]) as (client, sql, cancels):
            with self.assertRaisesRegex(PangrovaError, "collection limit exceeded"):
                client.list_storage_profiles(limits=CatalogCollectionLimits(max_rows=1))
            with client.iter_storage_profiles() as cursor:
                self.assertEqual(next(cursor), ROWS[0])
            self.assertEqual(sql, [SQL] * 2)
            self.assertEqual(len(cancels), 2)
