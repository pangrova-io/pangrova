"""Optional application-side PyTorch adapter over exact Pangrova published reads.

The application owns model state, sample scheduling and acknowledgements. No
optimizer update, cursor advancement, row resequencing, padding or new transport
is performed by this adapter. Importing `pangrova` alone does not import torch.
"""
from __future__ import annotations

from contextlib import contextmanager
import os
from re import fullmatch
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import torch
from torch.utils.data import IterableDataset, get_worker_info

from ._checkpoint import ApplicationCheckpoint
from ..dataset import DatasetRangeCheckpoint
from ._input import InputSelection, PhysicalInputShard, WorkerClientFactory
from ._numeric import dense_column
from ._reader import open_physical_shard_pages, open_shard_batches
from ..dataset_physical import PhysicalDatasetCheckpoint
from ..dataset_client import iter_dataset_range
from ..errors import ProtocolError


def numeric_tensors(batch, columns):
    """Strict dense CPU values, copied out of the read-only Arrow lifetime."""
    return tuple(torch.tensor(dense_column(batch, column)) for column in columns)


@contextmanager
def iter_numeric_materialized_batches(worker_client_factory, request, *, timeout=None):
    """Use the original range reader for an existing application-owned cursor.

    Invoke within the loader worker, not on the driver. This supports the
    explicit-range application example without moving its rank/checkpoint
    policy into the SDK. No callback or yielded batch commits a cursor.
    """
    from contextlib import closing
    with iter_dataset_range(worker_client_factory, request, timeout=timeout) as batches:
        def converted():
            for start, stop, batch in batches:
                yield start, stop, *numeric_tensors(batch, request.columns)

        with closing(converted()) as stream:
            yield stream


class _OutputBudget:
    def __init__(self, maximum):
        if type(maximum) is not int or maximum <= 0:
            raise ValueError("A positive decoded output byte limit is required")
        self.remaining = maximum

    def reserve(self, size):
        if size > self.remaining:
            raise ValueError("Decoded CPU tensor or media byte budget exhausted")
        self.remaining -= size


def _owned_tensor(view, budget):
    budget.reserve(view.nbytes)
    # An owned native-endian writable array is required; torch cannot borrow
    # arbitrary Arrow endian/read-only buffers safely. Preserve dtype exactly.
    data = np.array(view, dtype=view.dtype.newbyteorder("="), copy=True, order="C")
    try:
        return torch.from_numpy(data)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"PyTorch cannot represent the declared dtype {view.dtype}") from exc


def _tensor_layout(field, values, layout, shapes, budget):
    if not (pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type)):
        raise ProtocolError("Declared tensor column must have original Arrow binary storage")
    if shapes is not None:
        t = shapes.type
        if not (pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t)):
            raise ProtocolError("Variable tensor shape must use Arrow list storage")
        if not pa.types.is_int32(t.value_type) or (
                pa.types.is_fixed_size_list(t) and t.list_size != len(layout.axes)):
            raise ProtocolError("Variable tensor shape must be an int32 list of the declared rank")
    out = []
    budget.reserve(len(values))  # bool validity tensor
    valid = []
    for i, scalar in enumerate(values):
        payload = memoryview(scalar.as_buffer()) if scalar.is_valid else None
        if shapes is None:
            view = layout.view(payload)
        else:
            shape = shapes[i]
            dims = None
            if shape.is_valid:
                if len(shape.values) != len(layout.axes):
                    raise ProtocolError("Variable tensor shape rank differs from declared axes")
                dims = tuple(shape.values.to_pylist())
            view = layout.view(payload, dims)
        valid.append(view is not None)
        out.append(None if view is None else _owned_tensor(view, budget))
    return {"values": tuple(out), "valid": torch.tensor(valid, dtype=torch.bool),
            "axes": layout.axes, "unit": layout.unit, "dtype": layout.dtype}


def _convert_columns(batch, manifest, columns, media_columns, budget):
    fixed = {item.column: item for item in getattr(manifest, "tensor_columns", ())}
    variable = {item.column: item for item in getattr(manifest, "variable_tensor_columns", ())}
    converted = {}
    for column in columns:
        field = batch.schema.field(column)
        values = batch.column(column)
        if column in fixed:
            converted[column] = _tensor_layout(field, values, fixed[column], None, budget)
        elif column in variable:
            layout = variable[column]
            converted[column] = _tensor_layout(field, values, layout, batch.column(layout.shape_column), budget)
        elif column in media_columns:
            if not (pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type)
                    or pa.types.is_string(field.type) or pa.types.is_large_string(field.type)):
                raise ValueError("Media references must be explicitly selected binary or string columns")
            # Charge Arrow backing contents conservatively before allocating any
            # Python bytes or text copies, plus validity. Decode remains app-owned.
            budget.reserve(values.get_total_buffer_size() + len(values))
            converted[column] = {"values": tuple(values.to_pylist()),
                                 "valid": torch.tensor(values.is_valid().to_pylist(), dtype=torch.bool)}
        elif (pa.types.is_integer(field.type) or pa.types.is_floating(field.type)
              or pa.types.is_boolean(field.type)) and not (
                  field.metadata or {}).get(b"ARROW:extension:name"):
            budget.reserve(len(values))  # bool validity
            dtype = field.type.to_pandas_dtype()
            # Charge the result before Arrow null fill/decode allocates.
            budget.reserve(len(values) * np.dtype(dtype).itemsize)
            view = pc.fill_null(values, pa.scalar(False if pa.types.is_boolean(field.type) else 0,
                                                  type=field.type)).to_numpy(zero_copy_only=False)
            # Fill null explicitly; mask always distinguishes valid zero from null.
            converted[column] = {"values": torch.from_numpy(np.array(view, dtype=dtype, copy=True)),
                                 "valid": torch.tensor(values.is_valid().to_pylist(), dtype=torch.bool)}
        else:
            # Preserve nullable VECTOR rows with an explicit row mask. A
            # nullable coordinate is not the same as a nullable vector and
            # remains unsupported rather than guessed/padded.
            tags = field.metadata or {}
            if tags.get(b"ARROW:extension:name") != b"pangrova.vector":
                raise ValueError(f"{column}: unsupported Arrow training type")
            width = tags.get(b"ARROW:extension:metadata", b"")
            if fullmatch(rb"[1-9][0-9]{0,4}", width) is None or int(width) > 65535:
                raise ValueError(f"{column}: invalid declared VECTOR dimension")
            width = int(width)
            if (not (pa.types.is_list(values.type) or pa.types.is_fixed_size_list(values.type))
                    or values.type.value_type not in (pa.float32(), pa.float64())
                    or (pa.types.is_fixed_size_list(values.type) and values.type.list_size != width)):
                raise ValueError(f"{column}: invalid declared VECTOR storage")
            dtype = values.type.value_type.to_pandas_dtype()
            budget.reserve(len(values) + len(values) * width * np.dtype(dtype).itemsize)
            out = np.zeros((len(values), width), dtype=dtype)
            for i, value in enumerate(values):
                if value.is_valid:
                    if len(value.values) != width or value.values.null_count:
                        raise ValueError(f"{column}: VECTOR width differs or coordinates contain null")
                    out[i] = value.values.to_numpy(zero_copy_only=True)
            converted[column] = {"values": torch.from_numpy(out),
                                 "valid": torch.tensor(values.is_valid().to_pylist(), dtype=torch.bool)}
    return converted


def convert_arrow_batch(batch, manifest, columns, *, output_max_bytes, media_columns=()):
    """Convert one original Arrow batch to owned tensors and explicit validity.

    Fixed/variable SQL tensors retain their per-row exact shapes and nulls; no
    padding, cast-to-float, inferred dimension or image decoder. Media values
    are opt-in references or raw binary/text, never object-storage reads.
    """
    columns = tuple(columns)
    media_columns = tuple(media_columns)
    if (not columns or len(set(columns)) != len(columns)
            or any(column not in manifest.columns for column in columns)
            or not set(media_columns).issubset(columns)
            or not set(columns).issubset(batch.schema.names)):
        raise ValueError("Consumer columns must be unique original projected columns")
    return _convert_columns(batch, manifest, columns, media_columns, _OutputBudget(output_max_bytes))


def local_loader_slot(slots, rank=0):
    worker = get_worker_info()
    count, index = (1, 0) if worker is None else (worker.num_workers, worker.id)
    if count != slots:
        raise ValueError("Actual PyTorch DataLoader workers differ from declared slots")
    if worker is not None and sys.platform == "darwin":
        # Preserve the old example's resource-tracker lifetime contract.
        from multiprocessing import resource_tracker
        os.set_inheritable(resource_tracker.getfd(), False)
    return rank * slots + index


def _global_rank():
    if torch.distributed.is_available() and torch.distributed.is_initialized():
        return torch.distributed.get_rank(), torch.distributed.get_world_size()
    if ("RANK" in os.environ) != ("WORLD_SIZE" in os.environ):
        raise ValueError("Supply both torchrun RANK and WORLD_SIZE, or neither")
    return int(os.environ.get("RANK", 0)), int(os.environ.get("WORLD_SIZE", 1))


class PangrovaIterableDataset(IterableDataset):
    """Fixed logical input assignment independent of DDP rank or worker count.

    Recreate the dataset and DataLoader after each epoch/reassignment; persistent
    workers cannot observe a parent's cursor changes. Distributed uneven-step
    handling (e.g. DDP.join) remains an application choice; no sample duplication
    or padding is introduced here. Physical shards are explicitly discovered using
    the original B1 API, not by turning object paths into arbitrary read grants.
    """

    def __init__(self, selection: InputSelection, client_factory: WorkerClientFactory, *,
                 shard_count=1, worker_slots=1, columns=None, media_columns=(),
                 output_max_bytes=16 * 1024 * 1024, physical_shards=(),
                 physical_schema=None, physical_checkpoints=(), application_checkpoints=(), epoch=0):
        super().__init__()
        if not isinstance(selection, InputSelection) or not isinstance(client_factory, WorkerClientFactory):
            raise ValueError("Use an exact input selection and a named worker-local client factory")
        self.rank, self.world_size = _global_rank()
        if (type(worker_slots) is not int or worker_slots <= 0 or not 0 <= self.rank < self.world_size
                or worker_slots * self.world_size > selection.budget.max_concurrency):
            raise ValueError("Declared rank/loader slots exceed the input concurrency budget")
        if type(shard_count) is not int or not 1 <= shard_count <= 4096:
            raise ValueError("Choose a positive bounded fixed logical shard count")
        if selection.mode == "SNAPSHOT" and shard_count != 1:
            raise ValueError("Ordinary snapshot cannot manufacture stable row-range shards")
        self.selection, self.factory, self.shard_count = selection, client_factory, shard_count
        self.worker_slots = worker_slots
        self.columns = selection.projection if columns is None else tuple(columns)
        self.media_columns = tuple(media_columns)
        if (not self.columns or len(set(self.columns)) != len(self.columns)
                or not set(self.columns).issubset(selection.projection)
                or not set(self.media_columns).issubset(self.columns)):
            raise ValueError("Consumer columns differ from the original selected projection")
        _OutputBudget(output_max_bytes)
        self.output_max_bytes = output_max_bytes
        self.physical_shards = tuple(physical_shards)
        self.physical_schema = physical_schema
        cursors = tuple(physical_checkpoints)
        if selection.mode == "PHYSICAL":
            if (len(self.physical_shards) > 4096 or not isinstance(physical_schema, pa.Schema)
                    or tuple(physical_schema.names) != selection.projection
                    or any(not isinstance(shard, PhysicalInputShard)
                           or shard.selection != selection for shard in self.physical_shards)
                    or len({shard.shard_id for shard in self.physical_shards}) != len(self.physical_shards)):
                raise ValueError("Physical work requires bounded original members and their exact schema")
            self.physical_shards = tuple(sorted(self.physical_shards, key=lambda shard: shard.shard_id))
            self.physical_checkpoints = dict(cursors)
            if (len(self.physical_checkpoints) != len(cursors)
                    or not self.physical_checkpoints.keys() <= {s.shard_id for s in self.physical_shards}
                    or any(not isinstance(c, PhysicalDatasetCheckpoint) for c in self.physical_checkpoints.values())):
                raise ValueError("Restore only application-confirmed cursors for the selected members")
        elif self.physical_shards or physical_schema is not None or cursors:
            raise ValueError("Physical arguments require qualified physical mode")
        else:
            self.physical_checkpoints = {}
        checkpoints = tuple(application_checkpoints)
        if type(epoch) is not int or not 0 <= epoch < 1 << 63:
            raise ValueError("Epoch must be a canonical nonnegative integer")
        if any(not isinstance(c, ApplicationCheckpoint) or c.epoch != epoch for c in checkpoints):
            raise ValueError("Only exact application checkpoints from the selected epoch may resume")
        self.application_checkpoints = {c.shard_id: c for c in checkpoints}
        if len(self.application_checkpoints) != len(checkpoints) or (checkpoints and cursors):
            raise ValueError("Supply one confirmed checkpoint authority per shard")
        if selection.mode == "PHYSICAL":
            assigned = {s.shard_id: s for s in self.physical_shards}
        else:
            assigned = {s.shard_id: s for i in range(shard_count)
                        if (s := selection.shard(i, shard_count)) is not None}
        if checkpoints and selection.mode == "SNAPSHOT":
            raise ValueError("Unordered snapshot cannot resume at application ordinals")
        for key, value in self.application_checkpoints.items():
            if key not in assigned:
                raise ValueError("Checkpoint does not belong to this selection/shard plan")
            value.require_shard(assigned[key])

    def __iter__(self):
        slot = local_loader_slot(self.worker_slots, self.rank)
        slots = self.worker_slots * self.world_size
        if self.selection.mode == "PHYSICAL":
            for index in range(slot, len(self.physical_shards), slots):
                shard = self.physical_shards[index]
                application = self.application_checkpoints.get(shard.shard_id)
                start = (application.cursor if application else
                         self.physical_checkpoints.get(shard.shard_id, shard.start))
                with open_physical_shard_pages(self.factory, shard, start, self.physical_schema) as pages:
                    for previous, batches, candidate in pages:
                        # One atomic original page draft. Bound converted output
                        # across the whole page, never imply a per-batch commit.
                        budget = _OutputBudget(self.output_max_bytes)
                        out = tuple(_convert_columns(batch, self.selection.manifest, self.columns,
                                                     self.media_columns, budget) for batch in batches)
                        yield {"shard_id": shard.shard_id, "previous": previous,
                               "candidate": candidate, "batches": out}
            return
        for index in range(slot, self.shard_count, slots):
            shard = self.selection.shard(index, self.shard_count)
            if shard is None:
                continue
            application = self.application_checkpoints.get(shard.shard_id)
            cursor = (application.cursor if application else
                      DatasetRangeCheckpoint.begin(shard.request) if shard.request is not None else None)
            with open_shard_batches(self.factory, shard, checkpoint=cursor) as batches:
                for start, stop, batch in batches:
                    previous = cursor
                    # Delivered position is only a draft, not committed output.
                    candidate = previous.advance(start, stop) if previous is not None else None
                    yield {"shard_id": shard.shard_id, "start": start, "stop": stop,
                           "previous": previous, "candidate": candidate,
                           "columns": convert_arrow_batch(batch, self.selection.manifest, self.columns,
                                                          output_max_bytes=self.output_max_bytes,
                                                          media_columns=self.media_columns)}
                    cursor = candidate
