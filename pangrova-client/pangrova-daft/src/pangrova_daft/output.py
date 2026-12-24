"""Replayable metadata-only Daft sink for an already verified Stage intent."""
from importlib.metadata import version

import pyarrow as pa
from daft.io import DataSink
from daft.io.sink import WriteResult
from daft.recordbatch import MicroPartition

from pangrova.integrations import submit_stage_output_with_authority
from pangrova.integrations._stage_authority import require_stage_output_authority
from pangrova.integrations._receipt_roster import StageReceiptRoster, SUMMARY_COLUMNS
from pangrova.stage import StageClient


class StageReceiptDataSink(DataSink[str]):
    """The write and finalize hooks carry only immutable receipt identities."""

    def __init__(self, roster):
        if not isinstance(roster, StageReceiptRoster):
            raise TypeError("Exact Stage receipt roster required")
        self.roster = roster

    def _summary(self):
        schema = pa.schema([(name, pa.int64()) for name in SUMMARY_COLUMNS])
        return MicroPartition.from_arrow(pa.Table.from_pylist([self.roster.summary()], schema=schema))

    def schema(self):
        return self._summary().schema()

    def write(self, micropartitions):
        mask = 0
        for part in micropartitions:
            if len(part) > len(self.roster.expected):
                raise ValueError("Daft receipt partition exceeds original roster")
            mask = self.roster.add_mask(mask, self.roster.mask_arrow(part.to_arrow()))
        if mask:
            # No external data bytes were written.
            yield WriteResult(result=self.roster.encode_mask(mask), bytes_written=0, rows_written=mask.bit_count())

    def finalize(self, write_results):
        fragments = []
        for result in write_results:
            if len(fragments) >= 4096 or result.bytes_written != 0:
                raise ValueError("Invalid bounded Daft receipt task evidence")
            if self.roster.decode_mask(result.result).bit_count() != result.rows_written:
                raise ValueError("Daft receipt task count does not match its exact mask")
            fragments.append(result.result)
        self.roster.require_complete(fragments)
        return self._summary()


def submit_preverified_stage_output(frame, store, previous, stage, intent):
    """Validate receipt-only Daft results, then submit/observe on the caller.

    No Stage client, application authority or credentials enter the DataSink. This
    requires already acknowledged FILE and exact application intent, and does
    not claim payload writing, derived lineage, or distributed cursor commit.
    """
    if version("daft") != "0.7.26":
        raise RuntimeError("Unqualified Daft version")
    require_stage_output_authority(store)
    if not isinstance(stage, StageClient):
        raise TypeError("Caller-owned original application authority and authorized Stage client required")
    roster = StageReceiptRoster.from_intent(intent)
    observed = frame.write_sink(StageReceiptDataSink(roster)).to_pydict()
    if observed != {name: [value] for name, value in roster.summary().items()}:
        raise ValueError("Daft final receipt summary differs from original Stage roster")
    return submit_stage_output_with_authority(store, previous, stage, intent)
