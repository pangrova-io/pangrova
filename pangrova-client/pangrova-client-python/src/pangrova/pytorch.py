"""Optional PyTorch integration for Pangrova's fixed-topology training reads."""

from __future__ import annotations

from collections.abc import Iterator

from torch.utils.data import IterableDataset, get_worker_info

from .training import (
    TrainingBatch,
    TrainingCheckpoint,
    TrainingRangeReader,
    TrainingSpec,
    iter_training_shard,
)


class TrainingIterableDataset(IterableDataset):
    """Yield positioned Arrow batches; use DataLoader(batch_size=None).

    Configure rank explicitly before starting workers. The reader must be a
    picklable callable that opens a fresh process-local authorized range, not a
    live client connection. This object performs no distributed collective or
    elastic repartitioning; every rank must use the same fixed TrainingSpec and
    a checkpoint corresponding to its model state. Acknowledge batches in the
    training process after successful consumption, not inside the dataset.
    """

    def __init__(
        self,
        spec: TrainingSpec,
        checkpoint: TrainingCheckpoint,
        reader: TrainingRangeReader,
        *,
        rank: int = 0,
        prefetch_batches: int = 1,
        max_batch_bytes: int = 64 * 1024 * 1024,
        max_batch_rows: int = 65_536,
    ) -> None:
        super().__init__()
        if checkpoint.spec != spec:
            raise ValueError("checkpoint identity, projection and topology must match exactly")
        spec.shard(rank, 0)
        self.spec = spec
        self.checkpoint = checkpoint
        self.reader = reader
        self.rank = rank
        self.prefetch_batches = prefetch_batches
        self.max_batch_bytes = max_batch_bytes
        self.max_batch_rows = max_batch_rows

    def __iter__(self) -> Iterator[TrainingBatch]:
        info = get_worker_info()
        worker_count = 1 if info is None else info.num_workers
        worker_id = 0 if info is None else info.id
        if worker_count != self.spec.worker_count:
            raise ValueError("DataLoader worker count differs from the fixed training topology")
        return iter_training_shard(
            self.spec, self.checkpoint, self.rank, worker_id, self.reader,
            prefetch_batches=self.prefetch_batches,
            max_batch_bytes=self.max_batch_bytes,
            max_batch_rows=self.max_batch_rows,
        )
