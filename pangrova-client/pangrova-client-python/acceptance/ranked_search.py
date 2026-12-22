"""Verify a ranked index query through the installed client and mutual TLS Flight."""
import os
import sys
from unittest import TestCase

from pangrova import Client


def main(sql, width, score):
    dimensions = int(width)
    parameter = 2 if dimensions else "rarebird"
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=60,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        with client.submit(sql, (parameter,)) as query, query.batches() as stream:
            rows = [row for batch in stream for row in batch.to_pylist()]
            check = TestCase()
            check.assertEqual(len(rows), 1)
            row = rows[0]
            check.assertEqual(row["id"], 2)
            if dimensions:
                check.assertEqual(row["embedding"], [2.0] + [0.0] * (dimensions - 1))
            else:
                check.assertEqual(row["body"], parameter)
            check.assertAlmostEqual(row["_distance" if dimensions else "_score"], float(score), delta=1e-5)
            print(f"Python ranked query={query.query_id} width={dimensions} id=2")


if __name__ == "__main__":
    main(*sys.argv[1:])
