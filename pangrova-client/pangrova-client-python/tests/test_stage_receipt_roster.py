from dataclasses import replace
import unittest

import pyarrow as pa
from pangrova.integrations import StageReceiptRoster
from pangrova.integrations._receipt_roster import RECEIPT_COLUMNS
from stage_output_fixture import receipt_fixture_intent


class StageReceiptRosterTest(unittest.TestCase):
    def test_exact_tiny_arrow_descriptor_and_bitset(self):
        _, intent = receipt_fixture_intent()
        roster = StageReceiptRoster.from_intent(intent)
        table = roster.arrow_table()
        self.assertEqual(tuple(table.column_names), RECEIPT_COLUMNS)
        self.assertTrue(all(field.type == pa.int64() for field in table.schema))
        self.assertEqual(roster.mask_arrow(table), 3)
        masks = [roster.encode_mask(roster.mask_arrow(table.slice(i, 1))) for i in range(2)]
        roster.require_complete(reversed(masks))
        for fragments in (masks[:1], [masks[0], masks[0]], ["ff"], ["Ff"], ["001"]):
            with self.assertRaises(ValueError):
                roster.require_complete(fragments)
        self.assertNotEqual(roster.commitment,
                            StageReceiptRoster.from_intent(replace(intent, transform_sha256="f"*64)).commitment)

    def test_duplicate_malformed_outside_and_changed_hash_fail_before_submit(self):
        _, intent = receipt_fixture_intent()
        roster = StageReceiptRoster.from_intent(intent)
        first, second = roster.rows()
        changed = dict(first)
        changed[RECEIPT_COLUMNS[1]] ^= 1
        for rows in ([first, first], [changed], [dict(first, artifact_ordinal=-1)],
                     [dict(first, artifact_ordinal=2)], [dict(first, artifact_ordinal=True)],
                     [dict(first, artifact_ordinal=0.0)], [dict(first, extra=0)]):
            with self.assertRaises(ValueError):
                roster.mask_rows(rows)
        bogus = roster.arrow_table().rename_columns(["wrong", *RECEIPT_COLUMNS[1:]])
        with self.assertRaises(ValueError):
            roster.mask_arrow(bogus)

    def test_maximum_metadata_roster_is_bounded_not_payload_materialization(self):
        _, intent = receipt_fixture_intent()
        base = intent.artifacts[0]
        artifacts = tuple(replace(base, source=replace(base.source, relative_path=f"out-{i:04d}.bin"))
                          for i in range(4096))
        roster = StageReceiptRoster.from_intent(replace(intent, artifacts=artifacts))
        block = roster.arrow_table()
        self.assertEqual(block.num_rows, 4096)
        self.assertEqual(block.nbytes, 4096 * len(RECEIPT_COLUMNS) * 8)
        fragments = [roster.encode_mask(roster.mask_arrow(block.slice(start, 128)))
                     for start in range(0, 4096, 128)]
        self.assertTrue(all(len(fragment) == 1024 for fragment in fragments))
        roster.require_complete(fragments)
