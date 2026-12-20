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
    retained_history_source, retained_history_range, materialize_history_range_arrow_ipc,
    retained_history_progress,
)


def verify_range(client, definition, first, last, first_event, first_digest, last_event, last_digest):
    check = TestCase()
    sources = retained_history_range(client, "orders_stream", first_execution_id=first,
                                     last_execution_id=last, timeout=90)
    check.assertEqual([source.original_commit_execution_id for source in sources], [first, last])
    draft = BytesIO()
    batches = materialize_history_range_arrow_ipc(client, "events_catalog", "default", "orders_range", 1,
                                                  "orders_stream", json.loads(definition), draft,
                                                  first_execution_id=first, last_execution_id=last, timeout=150)
    check.assertEqual([batch.source for batch in batches], list(sources))
    check.assertEqual([(batch.history.version, batch.stage_count, batch.row_count) for batch in batches],
                      [(1, 1, 1), (2, 1, 1)])
    check.assertTrue(all(batch.last_checkpoint.exhausted for batch in batches))
    manifests = [batch.history.manifest_sha256 for batch in batches]
    check.assertNotEqual(*manifests)
    with pa.ipc.open_stream(draft.getvalue()) as reader:
        check.assertEqual(reader.read_all().to_pylist(), [
            {"event_id": first_event, "source_record_sha256": first_digest},
            {"event_id": last_event, "source_record_sha256": last_digest},
        ])
    print(f"History Python range batches=2 stages=2 rows=2 manifests={','.join(manifests)}")


def main(name, definition, *arguments):
    check = TestCase()
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=90, query_timeout=90,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        if name == "orders_range":
            verify_range(client, definition, *arguments)
            return
        execution, event, record_digest, manifest, plan, member = arguments
        source = retained_history_source(client, "orders_stream")
        check.assertEqual(source.original_commit_execution_id, execution)
        check.assertEqual((source.catalog, source.schema, source.table, source.base_snapshot_id),
                          ("events_catalog", "default", "orders", 3 if name == "orders_merged" else 2))
        latest = retained_history_progress(client, "orders_stream")
        check.assertEqual(latest.source, source)
        check.assertEqual((latest.committed_rows, latest.committed_stages), (1, 1))
        check.assertGreater(latest.committed_bytes, 0)
        check.assertEqual(latest.base_version, source.base_snapshot_id)
        check.assertEqual(latest.base_row_count, 1 if name == "orders_merged" else 0)
        check.assertIsNone(latest.merged_into_version)
        if name in ("orders_head", "orders_merged"):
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
        original_progress = None
        for _ in range(2):
            draft = BytesIO()
            candidate = export_history_stage_arrow_ipc(client, version, draft, start=start, timeout=90)
            check.assertEqual(candidate.row_count, 1)
            progress = candidate.index_progress
            check.assertEqual(progress.base_version, source.base_snapshot_id)
            check.assertGreater(progress.indexed_sstables, 0)
            if original_progress is None:
                original_progress = progress
            else:
                check.assertEqual(progress, original_progress)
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
