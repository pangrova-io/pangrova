---
title: "Python training datasets"
description: "Read an explicitly published Training Dataset through fixed-topology PyTorch workers"
---

# Python training datasets

The first Training Dataset client contract consumes the immutable `all` split of
an explicitly published version in its manifest order. It requires a Coordinator
with the Training Dataset metadata, bounded page planning, authorized range read and close endpoints,
and the matching Worker Flight implementation. The client cannot produce or
publish a Training Dataset from a live table by itself. Server and independent
process deployment qualification are separate from the Python client tests.

## Installation

Install the optional Python client extra from the repository:

```bash
python -m pip install './pangrova-client/pangrova-client-python[pytorch]'
```

The extra installs Flight-capable PyArrow and PyTorch. The base Python SDK does
not import PyTorch unless `pangrova.pytorch` is used.

## Read a published version

Use the authenticated Python `Client`; the same REST and Flight trust settings
apply to Training Dataset reads. Use an explicit published version number, not
a latest alias. A reader factory must be picklable and create a fresh Client in
each DataLoader worker. Define it at module scope and obtain current
credentials from your application's authorized credential provider instead of
serializing a live connection or old Flight ticket.

```python
import os

from pangrova.client import Client
from pangrova.pytorch import TrainingIterableDataset
from pangrova.training import TrainingCheckpoint, TrainingSpec
from pangrova.training_client import TrainingClientReader, get_training_manifest
from torch.utils.data import DataLoader


def connect():
    return Client(
        os.environ["PANGROVA_URL"],
        token=os.environ["PANGROVA_TOKEN"],
        ca_file=os.environ["PANGROVA_REST_CA"],
        flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
    )


def main():
    with connect() as client:
        manifest = get_training_manifest(client, "lake", "training", "samples", 7)
    spec = TrainingSpec(manifest, "all", ("feature", "label"),
                        world_size=1, worker_count=2, epoch=0)
    acknowledged = TrainingCheckpoint.initial(spec)
    dataset = TrainingIterableDataset(spec, acknowledged, TrainingClientReader(connect),
                                      rank=0, prefetch_batches=1)
    loader = DataLoader(dataset, batch_size=None, num_workers=2,
                        prefetch_factor=1, multiprocessing_context="spawn")
    for delivered in loader:
        arrow_batch = delivered.payload
        print(delivered.cursor, arrow_batch.num_rows)
        # This example only consumes and displays batches. A real trainer
        # acknowledges after processing the batch and updating its model.
        acknowledged = acknowledged.acknowledge(delivered.cursor)
    print(acknowledged.positions)


if __name__ == "__main__":
    main()
```

The server accepts the exact manifest digest, order version, projection, and
half-open global ordinal range. The client first asks the Coordinator for the
next bounded, contiguous page of the logical shard. The Coordinator plans
against the immutable segment boundaries, full referenced object bytes and
object-count limits, not a fixed row-count heuristic. Protocol v1 admits at
most 64 MiB of full referenced object bytes and 256 objects per page, subject
to an eligible Worker's actual resource and cache admission. The page response
contains only the exact logical request echo, page end ordinal, byte count
and object count; it exposes no storage URI. The client opens exactly that
page, verifies the echoed range and projection, expiration, row count and
stream EOF, closes its read receipt, and only then plans the next page with
fresh authorization. Direct range readers and the PyTorch adapter withhold
the final batch/cursor until exact row count and clean Flight EOF are verified.
A failure prevents planning the next page; earlier successfully consumed and
explicitly acknowledged batches are not rolled back or repeated automatically.
A failed receipt close after EOF does not establish physical Worker drain.
The Worker performs the
actual authorized read; the Python adapter does not download unrelated rows
and filter them locally. `batch_size=None` keeps the positioned Arrow batch
intact. Convert its selected columns to tensors or apply a training transform
in the consuming process; this API does not infer a model-specific padding or
collation strategy.

## Fixed partitions and checkpoints

Each rank uses the same `TrainingSpec`. Its logical shard for each worker is
`rank * worker_count + worker_id`. The split is divided into contiguous ranges
whose lengths differ by at most one, so every ordinal belongs to exactly one
shard, including uneven or empty ranges. A DataLoader with `num_workers=0`
represents one logical worker. `world_size`, worker count, projection, epoch,
manifest digest and its immutable metadata are part of checkpoint identity.
Changing them rejects resume. Phase one does not implement global reshuffling,
additional epochs, dynamic rank/worker resharding or distributed checkpoint
coordination.

The worker returns both payload and logical cursor. Delivery, local prefetch,
Flight EOF, and DataLoader IPC do not advance checkpoint state. Only the
consumer's `acknowledge` call advances the next contiguous position of that
shard. Duplicate or out-of-order acknowledgement is rejected. Store
`acknowledged.to_dict()` atomically with the model and optimizer checkpoint
after successful consumption. Restoring uses `TrainingCheckpoint.from_dict()`;
reload and compare the same explicitly published manifest before constructing a
new dataset and DataLoader. Do not reuse old workers or mutate their checkpoint
in place. A multi-rank trainer must coordinate its model checkpoint and all
rank positions itself before treating the combined state as durable.

## Memory, expiry, cancellation and limitations

- `prefetch_batches` is a synchronous read-ahead bound of 0–16 waiting payload
  batches per worker. The current batch and DataLoader's own process-prefetch
  queue are additional. Choose both bounds intentionally. The defaults reject
  received batches above 65,536 rows or 64 MiB of retained Arrow buffers; the server/Flight transport owns
  its own frame size and memory bounds before receipt. This is not a claim that
  application tensor allocation or IPC copies are included in those limits.
- Paging preserves the fixed global shard boundaries and acknowledged ordinal.
  Each page has its own current authorization and Flight ticket. A restart from
  a checkpoint inside a prior page replans from that exact ordinal against the
  same manifest; no previously acknowledged rows are requested again.
- Every stream has a ticket expiry no later than the version's immutable
  retention deadline. The reader checks expiry on receipt, after fetching and
  before yielding; `delivered.payload` checks it again in the consuming process
  because an IPC queue may have delayed the batch. No expired ticket is renewed
  or reused automatically. On denial or interruption, reopen the same manifest
  from the last durable acknowledged cursor with fresh authorization. Keep
  clients' clocks synchronized; server authorization remains authoritative.
- The context-managed reader closes Flight and sends the exact read ID's
  authenticated `DELETE` close request on normal completion or graceful
  interruption. This acknowledges close/cancel intent, not physical Worker
  drain; hard process loss requires server-side retention and reconciliation.
  Already delivered bytes cannot be revoked retroactively by a client.
- The Python checkpoint contains no ticket, read ID or credential. Persist it
  according to the application's model checkpoint and data governance policy.
- Unit and local protocol fixtures validate the client contract, including
  spawned DataLoader processes. They do not establish distributed Pangrova
  acceptance, Native snapshot read correctness, external object storage
  qualification, or throughput under a representative training workload.

For same-revision deployment qualification, see [Live Python SDK acceptance](python-acceptance.md).
