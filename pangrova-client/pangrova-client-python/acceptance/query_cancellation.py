"""Cancel the exact submission accepted by the independent CLI process."""

import json
import os
import stat
import sys
from unittest import TestCase

from pangrova import Client


def main(receipt_file, query_id):
    check = TestCase()
    with os.fdopen(os.open(receipt_file, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as source:
        metadata = os.fstat(source.fileno())
        check.assertTrue(stat.S_ISREG(metadata.st_mode))
        check.assertEqual(metadata.st_uid, os.getuid())
        check.assertEqual(metadata.st_mode & 0o077, 0)
        content = source.read(1024 * 1024 + 1)
        check.assertLessEqual(len(content), 1024 * 1024)
    receipt = json.loads(content)
    check.assertEqual(receipt["receipt_version"], 1)
    check.assertEqual(receipt["phase"], "ACCEPTED")
    check.assertEqual(receipt["submission"]["query_id"], query_id)
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=30,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"]) as client:
        with client.resume_query(receipt["submission"]) as query:
            check.assertEqual(query.query_id, query_id)
            check.assertEqual(query.cancel(), "CANCEL_ACCEPTED")
            status = query.wait("DRAINED", timeout=55)
            check.assertEqual(status.state, "CANCELLED")
            check.assertIs(status.drained, True)
            check.assertEqual(query.cancel(), "ALREADY_TERMINAL")
    print(f"Cancelled CLI query={query_id} drained=true")


if __name__ == "__main__":
    main(*sys.argv[1:])
