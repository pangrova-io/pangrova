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


def publication(client, import_id, manifest, key, source, content, size):
    from pangrova.stage import StageClient
    check = TestCase()
    jobs = StageClient(client)
    status = jobs.status(import_id)
    check.assertEqual((status.import_id, status.state, status.manifest_sha256),
                      (import_id, "PUBLISHED", manifest))
    check.assertEqual((status.requested_sources, status.discovered_sources), (1, 1))
    page = jobs.source_page(import_id, offset=0, limit=1)
    check.assertEqual(page.status, status)
    check.assertEqual((page.offset, page.next_offset), (0, None))
    row, = page.sources
    check.assertEqual((row.ordinal, row.relative_path, row.phase), (0, key, "PUBLISHED"))
    check.assertEqual((row.source_sha256, row.content_sha256, row.size_bytes), (source, content, int(size)))
    print(f"Python Stage import={status.import_id} manifest={status.manifest_sha256} "
          f"source={row.source_sha256} content={row.content_sha256}")


def main(stage, *args):
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=60,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        if stage == "--publication":
            return publication(client, *args)
        size = len(b"retained-child" if stage.endswith("/child.bin") else b"exact")
        exact = select(client, stage, stage, size)
        directory = select(client, stage.rsplit("/", 1)[0] + "/", stage, size)
        print(f"Python Stage exact={exact} directory={directory}")


if __name__ == "__main__":
    main(*sys.argv[1:])
