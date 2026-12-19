"""Verify the seeded table through the installed client and mutual TLS Flight."""
import json
import os
import sys
from unittest import TestCase

from pangrova import Client


def main(sql, bindings, expected):
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=60,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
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
