"""Experimental framework-neutral Dataset integration surface, with no framework imports."""

from ._checkpoint import ApplicationCheckpoint, LocalCheckpointStore
from ._input import InputSelection, InputShard, PhysicalInputShard, ReadBudget, WorkerClientFactory
from ._output import (FileOutputIntent, FileOutputOutcomeUncertain,
                      FileOutputRosterAttempt, FileOutputRosterIntent, MultipartFileOutputAttempt,
                      StageOutputIntent, VerifiedStageArtifact, require_published_stage_output,
                      submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
from ._receipt_roster import SUMMARY_COLUMNS, StageReceiptRoster
from ._stage_authority import (StageOutputAuthority, StageOutputConfirmationAuthority,
                               confirm_stage_output_with_authority, require_stage_output_authority,
                               submit_stage_output_with_authority)
from ._file_authority import (FileRosterOutputAuthority, MultipartFileOutputAuthority,
                              require_multipart_attempt_transition, submit_multipart_file_output_with_authority,
                              submit_file_roster_with_authority)
from ._reader import (consume_physical_shard, discover_physical_shards, open_complete_physical_shard_batches,
                      open_physical_shard_pages, open_shard_batches)

__all__ = [
    "ApplicationCheckpoint", "InputSelection", "InputShard", "LocalCheckpointStore", "PhysicalInputShard",
    "ReadBudget", "WorkerClientFactory", "consume_physical_shard", "discover_physical_shards",
    "open_complete_physical_shard_batches", "open_physical_shard_pages", "open_shard_batches",
    "StageOutputIntent", "SUMMARY_COLUMNS", "StageReceiptRoster", "VerifiedStageArtifact",
    "require_stage_output_authority",
    "FileOutputIntent", "FileOutputOutcomeUncertain",
    "FileOutputRosterAttempt", "FileOutputRosterIntent", "MultipartFileOutputAttempt",
    "require_published_stage_output", "submit_or_observe_stage_output", "verify_acknowledged_stage_artifact",
    "StageOutputAuthority", "submit_stage_output_with_authority",
    "StageOutputConfirmationAuthority", "confirm_stage_output_with_authority",
    "FileRosterOutputAuthority", "submit_file_roster_with_authority",
    "MultipartFileOutputAuthority", "require_multipart_attempt_transition",
    "submit_multipart_file_output_with_authority",
]
