"""Verify the seeded table through the installed client and mutual TLS Flight."""
import json
import os
import sys
from decimal import Decimal
from unittest import TestCase
from uuid import uuid4

from pangrova import Client


def verify_session(client, sql, session_id, mutation_id):
    import pyarrow as pa

    check = TestCase()
    selected = client.get_sql_session_receipt(session_id, mutation_id)
    check.assertEqual(selected.revision, 1)
    check.assertEqual(dict(selected.properties),
                      {"catalog": "spec_catalog", "schema": "default", "timezone": "Europe/Paris"})
    check.assertEqual(client.get_sql_session(session_id), selected)
    with client.submit(sql, sql_session=selected.selection, idempotency_key=str(uuid4())) as query:
        rows = []
        with query.batches() as stream:
            for batch in stream:
                check.assertEqual(batch.num_columns, 4)
                check.assertEqual(batch.column(0).type, pa.int64())
                label = batch.column(1).type
                check.assertTrue(pa.types.is_string(label) or pa.types.is_large_string(label))
                check.assertEqual(batch.column(2).type, pa.decimal128(12, 2))
                check.assertEqual(batch.column(3).type, pa.int64())
                rows.extend(zip(*(column.to_pylist() for column in batch.columns)))
        check.assertEqual(rows, [(42, "label-42", Decimal("42.00"), None)])
        print(f"Python session={session_id} revision=1 query={query.query_id} rows={len(rows)}")


def main(*arguments):
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=60,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        if arguments[0] == "--session":
            return verify_session(client, *arguments[1:])
        sql, bindings, expected = arguments
        with client.submit(sql, tuple(json.loads(bindings))) as query, query.batches() as stream:
            rows = json.loads(expected)
            if isinstance(rows, list):
                values = [list(row) for batch in stream for row in zip(*(column.to_pylist() for column in batch.columns))]
                TestCase().assertEqual(values, rows)
                print(f"Python bound query={query.query_id} rows={len(values)}")
                return
            values = [item for batch in stream for item in batch.column(0).to_pylist()]
            TestCase().assertEqual(values, [int(expected)])
            print(f"Python bound query={query.query_id} value={values[0]}")


if __name__ == "__main__":
    main(*sys.argv[1:])
