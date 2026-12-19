"""Compare the installed Python history reader with the independent original WAL and Java receipt."""

from dataclasses import replace
from io import BytesIO
import json
import os
import sys
from unittest import TestCase

import pyarrow as pa

from pangrova import Client
from pangrova.dataset_history import (
    enroll_retained_history, export_history_stage_arrow_ipc, next_history_stage, pin_realtime_head,
    retained_history_source,
)


def main(name, definition, execution, event, record_digest, manifest, plan, member):
    check = TestCase()
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=90, query_timeout=90,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        source = retained_history_source(client, "orders_stream")
        check.assertEqual(source.original_commit_execution_id, execution)
        check.assertEqual((source.catalog, source.schema, source.table, source.base_snapshot_id),
                          ("events_catalog", "default", "orders", 2))
        if name == "orders_head":
            head = pin_realtime_head(client, source.catalog, source.schema, name, 1, source.stream,
                                     json.loads(definition), timeout=90)
            check.assertEqual(head.source, source)
            version = head.history
        else:
            check.assertEqual(name, "orders_frozen")
            version = enroll_retained_history(client, source.catalog, source.schema, name, 1,
                                              source.original_commit_execution_id, json.loads(definition))
        check.assertEqual(version.manifest_sha256, manifest)
        start = None
        for _ in range(2):
            draft = BytesIO()
            candidate = export_history_stage_arrow_ipc(client, version, draft, start=start, timeout=90)
            check.assertEqual(candidate.row_count, 1)
            checkpoint = candidate.checkpoint
            check.assertEqual((checkpoint.plan_sha256, checkpoint.member_id, checkpoint.confirmed_position,
                               checkpoint.exhausted), (plan, member, -1, True))
            with pa.ipc.open_stream(draft.getvalue()) as reader:
                check.assertEqual(reader.read_all().to_pylist(),
                                  [{"event_id": event, "source_record_sha256": record_digest}])
            check.assertIsNone(next_history_stage(client, version, checkpoint))
            start = replace(checkpoint, exhausted=False)
        print(f"History Python dataset={name} manifest={manifest} plan={plan} member={member} rows=1 replay=1")


if __name__ == "__main__":
    main(*sys.argv[1:])
