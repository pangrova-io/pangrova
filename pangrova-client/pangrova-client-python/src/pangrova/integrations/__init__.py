"""Experimental framework-neutral Dataset integration surface, with no framework imports."""

from ._checkpoint import ApplicationCheckpoint, LocalCheckpointStore
from ._input import InputSelection, InputShard, PhysicalInputShard, ReadBudget, WorkerClientFactory
from ._reader import consume_physical_shard, discover_physical_shards, open_physical_shard_pages, open_shard_batches

__all__ = [
    "ApplicationCheckpoint", "InputSelection", "InputShard", "LocalCheckpointStore", "PhysicalInputShard",
    "ReadBudget", "WorkerClientFactory", "consume_physical_shard", "discover_physical_shards",
    "open_physical_shard_pages", "open_shard_batches",
]
