"""Read the public telemetry for an accepted JDBC submission with the installed Python SDK."""
import json
import os
import sys
from unittest import TestCase

from pangrova import Client


def main(query_id, expected):
    evidence = json.loads(expected)
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=30,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"]) as client:
        profile = client.query_profile(query_id)
    check = TestCase()
    check.assertIs(profile["telemetryAvailable"], True)
    check.assertIs(profile["success"], True)
    check.assertCountEqual([row["taskId"] for row in profile["attempts"]], evidence.keys())
    for row in profile["attempts"]:
        facts = evidence[row["taskId"]]
        check.assertEqual({key: row[key] for key in facts}, facts)
    print(f"Python task profile={query_id} count={len(evidence)}")


if __name__ == "__main__":
    main(*sys.argv[1:])
