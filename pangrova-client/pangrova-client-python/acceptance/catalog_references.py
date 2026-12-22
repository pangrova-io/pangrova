"""Compare native references with independently reopened Iceberg or Paimon metadata."""

import os
import sys
from unittest import TestCase

from pangrova import Client


def main(pinned, current):
    check = TestCase()
    table = ("spec_catalog", "default", "version_probe")
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=60,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        tags = client.list_tags(table)
        branches = client.list_branches(table)
        snapshots = client.list_snapshots(table)
        if len(tags) == 1 and "tag_name" in tags[0]:
            check.assertEqual(client.list_tables((table[0],), schema_pattern=table[1], table_pattern=table[2]),
                              [(table[:2], table[2])])
            for row in tags + snapshots:
                check.assertIs(type(row["snapshot_id"]), int)
            check.assertEqual([(r["tag_name"], r["snapshot_id"]) for r in tags], [("pinned_release", pinned)])
            check.assertEqual(len(branches), 1)
            check.assertEqual(set(branches[0]), {"branch_name", "create_time"})
            check.assertEqual(branches[0]["branch_name"], "historical")
            check.assertIsNotNone(branches[0]["create_time"])
        else:
            for row in tags + branches + snapshots:
                check.assertIs(type(row["snapshot_id"]), int)
            check.assertEqual([(r["name"], r["snapshot_id"]) for r in tags], [("pinned_release", pinned)])
            check.assertCountEqual([(r["name"], r["snapshot_id"]) for r in branches],
                                   [("main", current), ("historical", pinned)])
        check.assertCountEqual([r["snapshot_id"] for r in snapshots], [pinned, current])
    print(f"Catalog pinned={pinned} current={current}")


if __name__ == "__main__":
    main(int(sys.argv[1]), int(sys.argv[2]))
