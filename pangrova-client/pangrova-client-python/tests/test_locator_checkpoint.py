"""Canonical private locator checkpoint value and local exhausted-member denial (no Arrow dependency)."""
import pangrova
import unittest
from time import monotonic

from pangrova._dataset_locator import LocatorCheckpoint, verify_locator_page
from pangrova.client import QueryBatchStream
from pangrova.dataset import DatasetReadError
from pangrova.errors import PangrovaError


class LocatorCheckpointTest(unittest.TestCase):
    PLAN = "a" * 64
    MEMBER = "b" * 64
    PREFIX = f"physical-locator-checkpoint-v1:{PLAN}:{MEMBER}:"

    def test_unqualified_locator_is_private_and_not_exported_as_sdk_capability(self):
        # The implementation now lives in the private SDK package to exercise
        # actual Flight consumption, but remains absent from the public API.
        for name in ("LocatorCheckpoint", "discover_physical_member", "read_and_confirm_physical_page"):
            self.assertNotIn(name, pangrova.__all__)
            self.assertFalse(hasattr(pangrova, name))

    def test_token_encodes_signed_64bit_exhausted_progress_without_credentials(self):
        for position, exhausted, suffix in (
            (-1, False, "-1:0"), (-1, True, "-1:1"), (0, False, "0:0"),
            (99, True, "99:1"), ((1 << 63) - 1, True, "9223372036854775807:1"),
        ):
            checkpoint = LocatorCheckpoint(self.PLAN, self.MEMBER, position, exhausted)
            self.assertEqual(checkpoint.to_token(), self.PREFIX + suffix)
            self.assertEqual(LocatorCheckpoint.from_token(checkpoint.to_token()), checkpoint)
        self.assertEqual(LocatorCheckpoint(self.PLAN, self.MEMBER).to_token(), self.PREFIX + "-1:0")

    def test_canonical_decoder_rejects_ambiguous_or_forged_encoding(self):
        for suffix in ("+1:0", "01:0", "-0:0", "-2:0", "9223372036854775808:0",
                       "1:true", "1:2", "1:0:", "1:0\n", "1", "1:00"):
            with self.subTest(suffix=suffix), self.assertRaises(ValueError):
                LocatorCheckpoint.from_token(self.PREFIX + suffix)
        with self.assertRaises(ValueError):
            LocatorCheckpoint.from_token(self.PREFIX.replace(self.PLAN, self.PLAN.upper()) + "1:0")
        with self.assertRaises(ValueError):
            LocatorCheckpoint(self.PLAN, self.MEMBER, 1, 1)

    class NoQuery:
        query_id = "local-completed"

        def _wait_deadline(self, condition, deadline):
            raise AssertionError("No query status or read is authorized by an invalid or exhausted checkpoint")

    def test_restored_exhausted_member_refuses_before_arrow_or_query_status_and_closes_owned_stream(self):
        checkpoint = LocatorCheckpoint(self.PLAN, self.MEMBER, -1, True)
        restored = LocatorCheckpoint.from_token(checkpoint.to_token())
        stream = QueryBatchStream(self.NoQuery(), None, monotonic() + 5, None)
        with self.assertRaisesRegex(DatasetReadError, "member is exhausted"):
            verify_locator_page(stream, restored, None, 3, 4096, read_id=self.NoQuery.query_id)
        with self.assertRaisesRegex(PangrovaError, "closed"):
            next(stream)

    def test_invalid_locator_page_budget_also_releases_an_already_owned_stream(self):
        checkpoint = LocatorCheckpoint(self.PLAN, self.MEMBER)
        for rows, size in ((0, 4096), (3, 0), (True, 4096)):
            stream = QueryBatchStream(self.NoQuery(), None, monotonic() + 5, None)
            with self.assertRaisesRegex(ValueError, "bound"):
                verify_locator_page(stream, checkpoint, None, rows, size, read_id=self.NoQuery.query_id)
            with self.assertRaisesRegex(PangrovaError, "closed"):
                next(stream)


if __name__ == "__main__":
    unittest.main()
