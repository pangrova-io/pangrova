"""Read a Stage key and its namesake directory through the installed client."""
import os
import sys
from unittest import TestCase

from pangrova import Client


def select(client, path, expected, size):
    with client.submit("LIST " + path) as query, query.batches() as stream:
        rows = [row for batch in stream for row in batch.to_pylist()]
        check = TestCase()
        check.assertEqual(len(rows), 1)
        check.assertEqual(rows[0]["name"], expected)
        check.assertEqual(rows[0]["size"], size)
        return query.query_id


def main(stage):
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=60,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        size = len(b"retained-child" if stage.endswith("/child.bin") else b"exact")
        exact = select(client, stage, stage, size)
        directory = select(client, stage.rsplit("/", 1)[0] + "/", stage, size)
        print(f"Python Stage exact={exact} directory={directory}")


if __name__ == "__main__":
    main(sys.argv[1])
