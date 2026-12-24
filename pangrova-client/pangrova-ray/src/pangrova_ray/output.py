"""Replayable metadata-only Ray sink for an already verified Stage intent."""
from importlib.metadata import version

from ray.data import Datasink

from pangrova.integrations import submit_stage_output_with_authority
from pangrova.integrations._stage_authority import require_stage_output_authority
from pangrova.integrations._receipt_roster import StageReceiptRoster
from pangrova.stage import StageClient


class StageReceiptDatasink(Datasink[str]):
    """No FILE/object write and no driver credentials in Ray worker state."""

    def __init__(self, roster):
        if not isinstance(roster, StageReceiptRoster):
            raise TypeError("Exact Stage receipt roster required")
        self.roster = roster
        self.completed = False

    def on_write_start(self, schema=None):
        self.completed = False
        if schema is not None:
            self.roster.require_arrow_schema(schema)

    def write(self, blocks, ctx):
        mask = 0
        for block in blocks:
            mask = self.roster.add_mask(mask, self.roster.mask_arrow(block))
        return self.roster.encode_mask(mask)

    def on_write_complete(self, write_result):
        if write_result.num_rows != len(self.roster.expected):
            raise ValueError("Ray receipt row count differs from exact original Stage roster")
        self.roster.require_complete(write_result.write_returns)
        self.completed = True


def submit_preverified_stage_output(dataset, store, previous, stage, intent, *, concurrency=1):
    """Validate the receipt-only Ray dataset, then submit/observe on the caller.

    The driver supplies its original positive FILE receipts in intent; this
    does not recover uncertain FILE writes, publish derived Dataset lineage, or
    commit the application's cursor. The original application authority confirms separately
    after the original authorized Stage PUBLISHED receipts are available.
    """
    if version("ray") != "2.60.1":
        raise RuntimeError("Unqualified Ray version")
    require_stage_output_authority(store)
    if not isinstance(stage, StageClient):
        raise TypeError("Driver-owned original application authority and authorized Stage client required")
    if type(concurrency) is not int or not 1 <= concurrency <= 4096:
        raise ValueError("Explicit bounded receipt task concurrency required")
    sink = StageReceiptDatasink(StageReceiptRoster.from_intent(intent))
    dataset.write_datasink(sink, concurrency=concurrency)
    if not sink.completed:
        raise ValueError("Ray receipt validation did not complete")
    return submit_stage_output_with_authority(store, previous, stage, intent)
