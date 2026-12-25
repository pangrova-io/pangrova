"""Public extended DESCRIBE over HTTP and a real Arrow Flight result."""
from contextlib import contextmanager
import unittest

import pyarrow as pa

from pangrova import Client, ProtocolError
from test_client import CoordinatorFixture, coordinator
from test_flight import result_server, streaming_status

NAMESPACE = ("lake", "raw")
SQL = 'DESCRIBE TABLE "lake"."raw"."items" EXTENDED'
SCHEMA = pa.schema([(name, pa.string()) for name in
                    ("column_name", "data_type", "file_storage", "write_default")])
# PangrovaTypeConverter.fromSqlTypeName("FILE").getDisplayName(), as used by
# the server's DescribeExtendedSdkIntegrationTest and Java's HTTP SDK test.
FILE_ROW = "ROW(uri VARCHAR,mime_type VARCHAR,size BIGINT,checksum VARCHAR,created_at TIMESTAMP)"


def column(name, declaration, storage, default=None):
    return dict(zip(SCHEMA.names, (name, declaration, storage, default)))


@contextmanager
def descriptions(replies):
    fixture = CoordinatorFixture()
    submissions, cancellations = [], []
    pending = iter(replies)
    with result_server() as server:
        def response(method, path, body):
            if path == "/v1/query/submit":
                submissions.append(body["query"])
                rows = next(pending)
                batch = pa.RecordBatch.from_arrays(
                    [pa.array([row[field.name] for row in rows], type=field.type) for field in SCHEMA],
                    schema=SCHEMA)
                server.schema, server.batches = SCHEMA, [batch] if rows else []
                server.eof.clear()
                return 200, fixture.receipt(body)
            if path.endswith("/cancel"):
                cancellations.append(path)
                return 202, {"query_id": fixture.query_id, "cancelled": True, "outcome": "CANCEL_ACCEPTED"}
            return 200, streaming_status(fixture, server)

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            yield client, submissions, cancellations


class CatalogFileMetadataTest(unittest.TestCase):
    def test_actual_declared_file_row_and_family_only_keep_marker_and_original_text(self):
        rows = [
            column("managed", FILE_ROW, "MANAGED"),
            column("原始图像", FILE_ROW, "EXTERNAL"),
            column("ordinary", FILE_ROW, None, ""),
            column("family_only", "STRUCT", "MANAGED"),
            column("external_family", "STRUCT", "EXTERNAL"),
            # A missing marker has never required a FILE-compatible declaration.
            column("unmarked", "connector_type", None, "42"),
        ]
        with descriptions([rows, rows, []]) as (client, sql, cancels):
            with client.iter_extended_columns(NAMESPACE, "items") as cursor:
                self.assertEqual(list(cursor), rows)
            self.assertEqual(client.describe_table_extended(NAMESPACE, "items"), rows)
            self.assertEqual(client.describe_table_extended(NAMESPACE, "items"), [])
            self.assertEqual(sql, [SQL] * 3)
            self.assertEqual(cancels, [])

    def test_unmarked_nested_and_unicode_declarations_keep_original_text(self):
        # With no semantic marker, DESCRIBE remains a text projection of
        # the connector's column declaration, not a JVM-specific lexical parser.
        declarations = [
            "ROW(a ARRAY(ROW(x DECIMAL(38,38),y TIMESTAMP_TZ(9))),"
            "A MAP(VARCHAR(7),VECTOR(65535,DOUBLE)))",
            "ROW(字段 VARCHAR)",
            'ROW("uri" VARCHAR)',
            "ROW(a TIMESTAMP WİTH TIME ZONE)",
            "ROW(a TIMESTAMP WITH TİME ZONE)",
            "ROW(\u0870 INTEGER)",
            "ROW(\uA7C0 INTEGER)",
        ]
        rows = [column(f"ordinary_{index}", declaration, None)
                for index, declaration in enumerate(declarations)]
        with descriptions([rows]) as (client, sql, cancels):
            self.assertEqual(client.describe_table_extended(NAMESPACE, "items"), rows)
            self.assertEqual(sql, [SQL])
            self.assertEqual(cancels, [])

    def test_a_marker_requires_original_emitted_file_signature_and_known_storage(self):
        # Arbitrary parseable ROWs, altered FILE shapes, and alternate lexical
        # spellings are not a FILE declaration. The server validates the exact
        # FILE signature, and emits only the fixed display text above.
        invalid = [
            ("MAP(VARCHAR,VARCHAR)", "MANAGED"), ("BIGINT", "MANAGED"), ("FILE", "MANAGED"),
            ("ROW(uri VARCHAR", "EXTERNAL"), ("ROW(uri VARCHAR) trailing", "MANAGED"),
            ("ROW(uri VARCHAR,uri VARCHAR)", "EXTERNAL"), ("ROW()", "MANAGED"),
            ("ROW(uri VARCHAR,)", "MANAGED"), ("ROW(uri)", "MANAGED"),
            ('ROW("uri" VARCHAR)', "MANAGED"), ("ROW(uri TYPE_NOT_PUBLISHED)", "MANAGED"),
            ("ROW(a ARRAY(ROW(x DECIMAL(38,38))))", "MANAGED"),
            ("ROW(uri VARCHAR)", "EXTERNAL"), ("ROW(字段 VARCHAR)", "MANAGED"),
            ("ROW(a TIMESTAMP WİTH TIME ZONE)", "MANAGED"),
            ("ROW(a TIMESTAMP WITH TİME ZONE)", "MANAGED"),
            ("ROW(\u0870 INTEGER)", "MANAGED"), ("ROW(\uA7C0 INTEGER)", "MANAGED"),
            (FILE_ROW.replace("size BIGINT", "size INTEGER"), "MANAGED"),
            (FILE_ROW.replace(",checksum VARCHAR", ""), "EXTERNAL"),
            (FILE_ROW.replace("mime_type", "mimetype"), "MANAGED"),
            (FILE_ROW.replace("VARCHAR", "VARCHAR(1)"), "MANAGED"),
            (FILE_ROW.lower(), "MANAGED"), (FILE_ROW.replace(",", ", "), "MANAGED"),
            (" " + FILE_ROW, "MANAGED"), ("ROW(a ARRAY(" * 1200 + "INTEGER", "MANAGED"),
            (FILE_ROW, "UNKNOWN"), (FILE_ROW, ""), ("STRUCT", "managed"), ("STRUCT ", "EXTERNAL"),
        ]
        replies = [[column("media", declaration, marker)] for declaration, marker in invalid]
        with descriptions(replies) as (client, sql, cancels):
            for declaration, marker in invalid:
                with self.subTest(declaration=declaration[:100], marker=marker):
                    with self.assertRaises(ProtocolError):
                        client.describe_table_extended(NAMESPACE, "items")
            self.assertEqual(sql, [SQL] * len(invalid))
            self.assertEqual(len(cancels), len(invalid))
