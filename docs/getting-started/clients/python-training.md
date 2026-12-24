---
title: "Python Dataset reader"
description: "Stream immutable versioned Dataset ranges with Arrow"
---

# Python Dataset reader

Install the Python SDK's `arrow` extra. The SDK exposes authenticated
logical snapshot streams and explicit materialized range reads.
External frameworks own distributed worker assignment, shuffle, batching,
prefetch, training checkpoints and model state.

The Dataset lifecycle uses the existing Training Dataset SQL and REST names.
These development-cohort APIs require a same-revision server with the relevant
authorities and connector configuration. They have distinct read strategies:

- `SNAPSHOT`: reference one or more retained sources and stream the defined SQL projection
  without duplicating data. The query must confirm terminal success after
  Flight EOF; no ordinal order, count or range resume is promised.
- `MATERIALIZED`: explicitly export immutable, ordered artifacts; the exact
  range and ordinal protocol below applies only to this strategy.

The SDK does not install or import PyTorch.

## Inspect lifecycle state

`get_dataset_version_status(client, catalog, schema, name, version)` reads
the exact public version metadata even during DEFINED/PUBLISHING, FAILED
or retirement states. It exposes the strategy, capability, schema and
retention identity, optional manifest/generation/count, and current state.
`status.source_versions` is a required nonempty immutable tuple of qualified
source IDs, storage-format names and exact snapshot tokens (strings, not rounded
numeric values), including pending or retired lifecycle metadata. A missing
source set is a protocol error, never inferred or synthesized. A multi-source
tuple lists the independently selected snapshot of each source. For a
published SNAPSHOT with the SNAPSHOT_SQL read capability, the SDK opens
the retained SQL selection using the same manifest. Pending and retired
versions retain their lineage metadata. Execution requires fresh authorization
on every source.

```python
import os
from pangrova import Client
from pangrova.dataset_client import get_dataset_version_status

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    status = get_dataset_version_status(client, "lake", "analytics", "samples", 1)
    for source in status.source_versions:
        print(source.source_id, source.format, source.snapshot)
    print(status.state, status.retention_until)
```

State and the retention deadline are metadata, not proof that a read can be
admitted. Absence of a manifest/count never means an empty published dataset.
The published manifest helpers additionally require PUBLISHED and unexpired
retention before attempting a read. Lifecycle mutations use the normal
authorized SQL commands.

## Framework-neutral Arrow batches

A trainer or data-loading framework can discover a published version once using
`get_dataset_manifest`. Both manifest types preserve the canonical immutable
`source_versions` vector, including mixed-format source snapshots. The logical
snapshot still does not have a global row-count or ordering contract.

```python
import os
from pangrova import Client
from pangrova.dataset import DatasetRangeRequest, MaterializedDatasetManifest
from pangrova.dataset_client import get_dataset_manifest, iter_dataset_batches

def connect():
    return Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"])

with connect() as client:
    manifest = get_dataset_manifest(client, "lake", "analytics", "samples", 1)

for source in manifest.source_versions:
    print(source.source_id, source.format, source.snapshot)

# Only an ordered materialization provides an explicit ordinal request.
if isinstance(manifest, MaterializedDatasetManifest):
    selection = (DatasetRangeRequest(manifest, 0, manifest.row_count, manifest.columns)
                 if manifest.row_count else None)
else:
    selection = manifest

if selection is not None:
    with iter_dataset_batches(connect, selection) as batches:
        for start, stop, batch in batches:
            # Process one Arrow RecordBatch in the external application.
            # Logical snapshot: start and stop are both None.
            # Ordered range: start and stop are the verified ordinal interval.
            print(start, stop, batch.num_rows)
```

This helper delegates to the existing bounded Flight and range readers. A
logical materialized range pins the original Arrow schema, including field
and schema metadata, across each nonempty admitted page. It does not select
a training framework, assign workers, reorder samples,
automatically retry or advance application checkpoints. An ordered checkpoint
also stores its canonical source version vector and uses encoding version 2;
it can be restored only for the exact saved publication and range.

## Standard Arrow RecordBatchReader

For external consumers that accept an Arrow reader or the Arrow C Stream
interface, use `open_dataset_record_batch_reader` with the same exact selection
as above. The reader exposes its verified Arrow schema even for a zero-row
logical snapshot. A nonempty ordered range obtains its first verified batch
before returning the reader, then continues through bounded pages.

For a published **zero-row materialization**, pass its exact manifest rather
than requesting a fictitious row range. The SDK refreshes that version using
the ordinary authenticated metadata endpoint and reads the Arrow schema
captured at publication; it does not open a Flight read. Field types,
nullability, nested fields and metadata are available even with no batches.
If the version has no retained schema evidence, the call fails explicitly
instead of guessing from column names. Nonempty materializations still
require an explicit ordered range.

```python
from pangrova.dataset_client import open_dataset_record_batch_reader

# The selection above is None only for a zero-row ordered publication.
reader_input = manifest if selection is None else selection
with open_dataset_record_batch_reader(connect, reader_input) as reader:
    print(reader.schema)
    for batch in reader:
        print(batch.num_rows)
```

PyArrow consumers can accept the reader directly, or import its Arrow C
Stream with `pyarrow.RecordBatchReader.from_stream(reader)`. Consume and close
such external readers within the SDK context; exiting it releases the
entered Flight read even if the consumer stopped early. The SDK does not
introduce a second storage path, copy the complete Dataset into a Table,
or promise an external framework's buffering limits. Use batch iteration
rather than `read_all()` for large datasets. For materialized application
checkpoints use the ordinal-aware `iter_dataset_batches` above: the standard
Arrow stream itself does not contain ordinal or progress receipts.

## Apache Arrow Dataset Scanner integration

The repository example [arrow_dataset_scanner.py](https://github.com/pangrova-io/pangrova/blob/main/examples/python/arrow_dataset_scanner.py)
uses the official Apache Arrow Dataset Scanner from the installed Arrow extra.
It consumes the existing public Dataset streaming contracts, without creating
another storage connector or loading the full Dataset into a Table.

Run it against a published, retained logical snapshot:

```sh
ACERO_ALIGNMENT_HANDLING=reallocate python examples/python/arrow_dataset_scanner.py \
  --dataset lake.analytics.samples --version 1 --column id --batch-rows 8192
```

It keeps one bounded Flight input batch at a time and gives only that batch
to Scanner, with batch and fragment read-ahead disabled. Application-side
projection and filtering do **not** push additional selection into Pangrova's
Native engine. Define the desired SQL projection/filter in the Dataset first,
or choose the server-side projection when preparing an ordered range. The
optional application Scanner can further process the resulting Arrow batch.

Set the official Arrow 20 Acero option ACERO_ALIGNMENT_HANDLING=reallocate
before starting the external process. Flight data buffers can have different
alignment from Acero input requirements. The option reallocates only buffers
that require alignment; do not suppress the warning using the ignore option.
The example's standalone process supplies this default, but importing the
example does not mutate an application's global Arrow settings.

For an explicitly ordered materialized range, the same example provides
scan_ordered_range. Supply the original DatasetRangeRequest, an independently
restored DatasetRangeCheckpoint, a bounded input-batch budget and an
application-owned transaction context manager. The context manager receives
the exact preceding and candidate raw checkpoints and yields a sink for
each projected Scanner output. The application must commit all outputs and
the candidate checkpoint together on successful exit, alongside the
application's own transformation/processing revision; the SDK checkpoint
binds the exact *input* projection and range, not a trainer's mutable code.
Even an input batch
entirely eliminated by filtering advances the *raw* interval once committed.
No new filtered row ordinals are invented. An interrupted or completed range
can be reopened from the exact durable checkpoint; a completed range opens no
new Flight read. Snapshot streams still do not have a row-order or resumable
ordinal contract.

Local qualification runs the official Arrow Scanner over real loopback REST
and Flight streams carrying mixed-source manifest metadata, and verifies the
ordered consumer's atomic output/checkpoint commits using SQLite. These
fixtures do not prove deployed mixed-format Native execution, trainer
throughput, or physical object-store read performance.

## Inspect the latest committed event batch

```python
import os
from pangrova import Client
from pangrova.dataset_history import retained_history_progress

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    batch = retained_history_progress(client, "orders_stream", timeout=30)
    print(batch.source.original_commit_execution_id, batch.committed_rows)
    print(batch.source.base_snapshot_id, batch.base_version, batch.merged_into_version)
```

The [progress read](./rest-api.md#inspect-retained-event-progress) reports
the latest nonempty batch. A value of `3` in `merged_into_version` identifies
a batch originally committed on base 2 and merged into base 3. New batches
on base 3 have `merged_into_version=None`. To train on a fixed batch,
[enroll the original commit](../../sql-reference/streaming.md) before reading.

### Submit one background base merge

Pause producers and follow the [first-generation maintenance requirements](../../sql-reference/streaming.md#first-generation-maintenance-boundary).
The dataset owner can submit a frozen version 2 batch once. Use the
`RetainedHistory` handle returned by enrollment as `history`. Supply one
application-generated idempotency key kept with that operation.

```python
from pangrova.dataset_history import submit_retained_history_base_merge

query = submit_retained_history_base_merge(
    client, history, idempotency_key=operation_key, timeout=30
)
receipt = query.receipt
# Store the receipt securely before waiting. It contains a signed routing ticket.
status = query.wait("DRAINED", timeout=120)
if status.state != "FINISHED" or status.disposition != "NONE":
    raise RuntimeError("Check the original publication before resuming producers")
```

HTTP 202 confirms acceptance only. After a disconnect, restore your saved
receipt with `client.resume_query(receipt)` and observe the same query.
Keep the receipt out of logs. Closing a nonterminal query handle requests
cancellation. The SDK never resubmits the merge. If acceptance or completion
is uncertain, reconcile the original publication before any further write.
Use `retained_history_progress` to check that the same commit reached
`merged_into_version == 3` before resuming producers.

## Logical retained snapshot

```python
import os
from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    snapshot = get_snapshot_dataset_manifest(client, "lake", "analytics", "samples", 1)
    with open_snapshot_dataset(client, snapshot) as batches:
        for batch in batches:
            print(batch.num_rows)
        assert batches.terminal_status.state == "FINISHED"
```

The direct read uses the configured authenticated ingress to observe the
ordinary query ID. The current open-snapshot response does not carry a signed
HA route receipt: owner unavailability fails the read rather than guessing a
replacement route or reopening the ticket.

## Stream Arrow IPC files

The Python SDK can stream a complete retained snapshot or one already planned
materialized page directly into an application-owned Arrow IPC draft using the
installed Arrow extra. Each call preserves the exact projection and writes
batches incrementally without building a complete Arrow Table.

```python
from pangrova.dataset_client import export_snapshot_dataset_arrow_ipc

# Using a snapshot returned by get_snapshot_dataset_manifest:
with open("snapshot.arrow.draft", "xb") as draft:
    observed_rows = export_snapshot_dataset_arrow_ipc(client, snapshot, draft)
# Publish the application-owned draft only after successful return and file close.
```

For an ordered materialized range, first obtain its bounded immutable prefix
with `next_dataset_page(client, request)`, then pass `page.request` to
`export_dataset_range_arrow_ipc(client, page.request, draft)`. A successful
return confirms that page's exact cardinality, terminal query success and
accepted read-close intent. Checkpoint advancement and publication remain the
external application's responsibility. The snapshot variant returns only the
observed row count, never a stable ordinal or cardinality guarantee, and even
an empty snapshot exports its exact schema. Neither function closes the
caller-owned output. Pass a writable Python binary sink directly (including
a synchronous sink whose writes can accept a prefix), or a native Arrow output
such as `pyarrow.OSFile` or `pyarrow.BufferOutputStream`. Do not pre-wrap it in
`pyarrow.PythonFile`, `BufferedOutputStream` or `CompressedOutputStream`:
these wrappers may hide a short underlying write. If the read, output or final
close fails, discard the unpublished draft rather than using its potentially
incomplete content.

To supply a complete nonempty logical range as a single Arrow IPC stream,
use `export_logical_dataset_range_arrow_ipc(connect, request, draft)`. It
automatically visits the exact bounded planned pages in ordinal order,
closes each admitted read before planning the next, and preserves one exact
Arrow schema and its metadata across the complete stream. The return count
confirms the requested range, not application processing or checkpoint
commit. Publish the caller-owned draft after success and file close.

For a retained, published zero-row materialization, use
`export_empty_dataset_arrow_ipc(client, manifest, draft)`. This function
copies the exact validated publication schema IPC stream (schema and EOS)
without reserializing it, preserving metadata and the original bytes. It
returns zero rows only after the full stream has been written and leaves the
output open. Like the Java `DatasetClient.emptyArrowSchemaStream`, this
uses the ordinary exact version metadata API, not a fictitious empty range
or a Flight ticket. Nonempty materializations still require an explicit
range. Use the same caller-owned draft publication and ordinary timeout
rules as the other exporters.

The Python Dataset page iterator, logical-range stream, framework batch
iterator, and Arrow IPC exporters accept an optional `timeout` in seconds.
For a logical range it is one monotonic budget across all pages, not a new
timeout for each Client or Flight stream. It bounds metadata planning, read
admission, Flight transfer and terminal observation in addition to the
original per-read and retention limits. An admitted read still receives its
ordinary cleanup when the budget expires; a caller-owned partial IPC draft
is not successful and must not be published. Omitting `timeout` preserves the
existing per-Client and per-read defaults.

## Ordered materialized range

```python
import os
from pangrova import Client
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range

def connect():
    return Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"])

with connect() as client:
    manifest = get_materialized_dataset_manifest(client, "lake", "analytics", "samples", 1)

if manifest.row_count:
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, ("id",))
    checkpoint = DatasetRangeCheckpoint.begin(request)
    with iter_dataset_range(connect, request) as batches:
        for start, stop, batch in batches:
            # Hand the Arrow RecordBatch to the external consumer.
            print(start, stop, batch)
            # Only after the application's own processing succeeds:
            checkpoint = checkpoint.advance(start, stop)
            # Persist checkpoint.to_dict() in the application's durable state.
```

A caller may assign independent nonoverlapping half-open ranges to its
framework workers. A `DatasetRangeCheckpoint` binds the complete immutable
manifest, projection, original logical range and explicitly confirmed next
ordinal. Serialize `checkpoint.to_dict()` as JSON in application-owned state
and restore it with `DatasetRangeCheckpoint.from_dict(saved)`. Call
`restored.remaining_request()` for the exact remaining request, or pass the
independently loaded original request to require complete identity agreement.
A completed checkpoint returns `None`: do not open an empty range or establish
a new read. It remains a local value even after retention expires.

The range iterator releases its own reference to a consumed Arrow batch
before requesting the next batch or page. The application should likewise
finish processing and release each batch instead of appending batches into a
list. This bounds client-held row buffers; Flight transport buffering and
buffers explicitly retained by the application are separate. Direct readers
using `open_dataset_range` also close their page iterator when the context
exits, including on an early stop. Keeping the returned session for metadata
inspection does not keep its last batch alive.

The checkpoint is not a signed server receipt or proof that application
processing committed. The application owns persistence and the coordination
of its consumed results and checkpoint. Actual remaining requests still
reauthorize the exact version and retention. The SDK neither acknowledges
consumer processing nor transparently retries expired tickets. Delivery is
not an exactly-once processing guarantee.

Each bounded page obtains a fresh Client from the supplied factory and
reauthorizes planning and opening. The server chooses the page boundary based
on the complete storage object sizes, not an assumed row size. The SDK
validates the exact range echo, projection, count and final Flight EOF.
The page's final batch is withheld until the exact read query also reports
`FINISHED` through the ordinary authenticated status endpoint. A late
`FAILED`, `CANCELLED`, or unavailable owner prevents final delivery and does
not advance the application's checkpoint. Like the snapshot read, this
receipt has no signed HA owner route: the SDK cannot fabricate completion or
replay the ticket after owner loss.
Closing the context early releases its exact read ID. Close acknowledgment
does not assert physical drain or object deletion.

Local tests verify real loopback HTTP/Flight protocol behavior. A deployed
same-revision acceptance run is separately required; see
[Live Python SDK acceptance](python-acceptance.md).

## Plan bounded materialized pages for external consumers

Frameworks which assign their own ranks, tasks, or export partitions can
subdivide an exact ordered `DatasetRangeRequest` in constant space. The
caller supplies the global partition count and index; no list of all rows,
objects, or partitions is constructed. The same manifest, request and
partition count produce the same logical boundaries. Empty partitions
return `None`. These are ordinal allocations, not physical splits or
load/byte balancing guarantees.

Use `iter_dataset_pages` to discover one server-selected storage page at a time.
It yields the exact immutable range plus the page's full referenced object
bytes and object count. It closes each metadata Client before yielding.
A plan does not open Flight, retain a lease, or acknowledge consumption.
Limit any external metadata lookahead and reauthorize each read.

```python
from pangrova.dataset import DatasetRangeCheckpoint
from pangrova.dataset_client import iter_dataset_pages, open_dataset_range

# 'request' is one exact immutable, nonempty DatasetRangeRequest; 'connect'
# supplies process-local authenticated Clients as above.
# The external scheduler has assigned partition 2 of 8.
assigned = request.partition(2, 8)
if assigned is not None:
    confirmed = DatasetRangeCheckpoint.begin(assigned)
    remaining = confirmed.remaining_request(assigned)
    if remaining is not None:
        for page in iter_dataset_pages(connect, remaining):
            print("planned storage bytes:", page.full_object_bytes)
            with connect() as client, open_dataset_range(client, page.request) as session:
                position = page.request.start
                for batch in session.batches:
                    # Replace printing with the application's own durable consumption.
                    print(batch.num_rows)
                    confirmed = confirmed.advance(position, position + batch.num_rows)
                    position = confirmed.next_position
                    # Persist confirmed.to_dict() with consumption state.
```

On restart, deserialize the saved confirmed checkpoint, validate it against
the original assigned partition, and replan from its remaining request.
A completed checkpoint needs no planning or Flight call. Discard any
unconsumed planned pages: neither the planning sequence nor a queue position
can be substituted for a consumption checkpoint. Physical page boundaries
are determined by the current authorized server; the stable continuation is
the immutable ordinal, not a page number. No equivalent global ordinal
contract is advertised for a direct SNAPSHOT selection.

## Qualified independent physical member reads

If the published snapshot metadata advertises the server's optional
`physical_read` capability for its exact release and source cohort, the
`pangrova.dataset_physical` SDK can enumerate its sealed physical member
assignments with `iter_physical_dataset_members(..., timeout=20)`. The
optional timeout starts with iteration and is shared by successive metadata
requests; it is not renewed for each page.

Applications can use `read_physical_dataset_page` for a caller-owned bounded
streaming draft, or `consume_physical_dataset_member` for the existing bounded
whole-page callback. Both use the same authorized physical page, original
source version, Flight EOF, terminal FINISHED observation and accepted close
intent. For the multi-page consumer, an optional `timeout` is one elapsed-time
read budget across all entered pages. Cleanup still runs even after expiry.
It does not roll back earlier successful application commits; recover your
durable checkpoint if a later page or callback fails.

The repository example `examples/python/physical_dataset_dispatch.py` assigns
members in discovery order within each worker generation. It uses the public
SDK and checks for the advertised capability before creating any consumer state.
Each successful callback commits its output and checkpoint in the same SQLite
transaction. Supply the application Arrow schema without the locator or the reserved
`pangrova:result:ordinal` metadata key. The client verifies every transport
ordinal, including the hidden locator at index zero, then delivers the original
application fields and metadata to the callback.

Reopen the same database with the same snapshot, Arrow projection
and worker count after a restart. A short or empty page can finish a member.
A worker with no current assignment cannot infer that discovery is complete.
Call `complete()` to check both discovery and all member checkpoints.

To change the local worker count, finish discovery and have one application
owner call `generation = dispatcher.reassign(new_count)`. Start consumers with
`PhysicalDatasetDispatch(database, manifest, schema, new_count, generation=generation)`.
The initial generation is zero. The transaction keeps completed assignments and
all confirmed positions. It distributes remaining members by discovery ordinal
modulo the new count. An old process can finish a network read, but cannot
publish output after the cutover, even if its worker number is reused. Discard
its draft. The new owner replays from the last committed position. Keep the
generation and worker count with the application's launch configuration. After
an interrupted cutover both are in the SQLite `dispatch_metadata.identity` JSON.
Each process reads one bounded page at a time without prefetch or a batch cache.
Set row and byte limits per page and a page limit per call. Include the number
of concurrent consumers and the application's tensor copies in the memory budget.

Physical member IDs and checkpoints never authorize a read or a deletion.
If the server does not advertise this capability, use the ordinary published
snapshot or materialized range reader. There is no automatic fallback from a
physical checkpoint to a different row order or a current snapshot.

## External PyTorch consumption

Pangrova does not run the trainer. Install PyTorch separately in your own
application environment along with the SDK's Arrow extra. The runnable
`examples/python/pytorch_arrow.py` example receives a JSON array of
application-assigned disjoint SELECT statements (one per global rank/loader slot).
For example, with a single process and an existing numeric table:

```json
["SELECT feature, label FROM lake.analytics.numeric_samples"]
```

```bash
python examples/python/pytorch_arrow.py --queries /approved/queries.json \
  --column feature --column label --workers 0
```

The example opens one process-local Client and a managed Query per DataLoader
iterator. A graceful iterator close before terminal success closes the Flight
reader and requests logical query cancellation; abrupt worker termination is
not a synchronous cancellation or physical drain guarantee. It pulls one
Arrow RecordBatch at a time. The example converts non-null numeric scalars
without casting BIGINT IDs or DOUBLE features to float32. A column declared
as Pangrova VECTOR becomes a row-by-dimension tensor retaining its float32
or float64 coordinates. Ragged, null and untyped list inputs are not silently
padded, flattened or imputed. Tensor data belongs to the consumer.
PyTorch's DataLoader uses `batch_size=None` because a
RecordBatch is already a batch, with external-worker prefetch limited in the
example. Increasing worker count requires explicitly disjoint caller queries
and appropriate cluster memory/concurrency allocation; the SDK does not
infer sharding or create identical readers on every worker.

On macOS the example keeps each spawned DataLoader worker's multiprocessing tracker pipe
local to Python. This lets the rank exit after its last tensor even while PyTorch's
shared-memory manager finishes cleaning up.

Other external consumers can use the same read-only NumPy minibatch view.
For example, run the following application loop from the repository's
`examples/python` directory with scikit-learn installed separately. Open the
published Dataset `selection` as above; it must include a non-null VECTOR
column named `embedding`:

```python
from sklearn.preprocessing import StandardScaler
from arrow_numeric import dense_column
from pangrova.dataset_client import open_dataset_record_batch_reader

scaler = StandardScaler()
with open_dataset_record_batch_reader(connect, selection) as reader:
    for batch in reader:
        scaler.partial_fit(dense_column(batch, "embedding"))
```

The application owns the estimator and its state. This example does not
persist checkpoints, train a model in Pangrova or change the storage contract.

For deterministic materialized data, the same external example accepts
`--dataset`, an exact published `--version` and a JSON array of explicitly
assigned, nonoverlapping half-open ordinal ranges. For example, for an
existing 1,000,000-row materialization with BIGINT columns `id` and `feature`:

```json
[[0, 500000], [500000, 1000000]]
```

```bash
python examples/python/pytorch_arrow.py --dataset lake.analytics.samples \
  --version 1 --ranges /approved/ranges.json \
  --column id --column feature --workers 2
```

To read **the whole ordered materialization**, omit `--ranges`. For a fixed
world size and loader count, each process computes only its own ordinal
intervals from the immutable manifest. The global rank (not node-local
rank) and local worker index uniquely determine each interval. Every row
belongs to one slot, without padding. Empty slots, including an empty
version, open no Flight stream. This balances row counts, not bytes, tokens,
or training steps; the application still coordinates synchronous training.

If your loader must resume with a *different* number of processes, choose
stable logical input shards independently of today's topology. This is an
alternative for consumer-owned pipelines, not a way to reopen a fixed-rank
checkpoint directory. In `examples/python/trainer_rank.py`, `RankLayout.input_shards`
lazily enumerates only the nonempty shards assigned to this worker:

```python
from trainer_rank import RankLayout
from pangrova.dataset import DatasetRangeCheckpoint
from pangrova.dataset_client import iter_dataset_range

layout = RankLayout(rank, world_size, slots_per_rank)
for shard_id, shard in layout.input_shards(whole_range, shard_count=1024,
                                          worker_id=local_worker, worker_count=slots_per_rank):
    # Application-owned storage, keyed by immutable selection + shard id.
    cursor = load_committed(shard_id, shard) or DatasetRangeCheckpoint.begin(shard)
    remaining = cursor.remaining_request(shard)
    if remaining is None:
        continue
    with iter_dataset_range(connect, remaining) as batches:
        for start, stop, batch in batches:
            after = cursor.advance(start, stop)
            commit_output_and_cursor(shard_id, batch, cursor, after)
            cursor = after
```

Keep the published selection, projection and logical shard count fixed. Stop
or fence the old workers before redistributing incomplete shards; the example
does not coordinate concurrent owners. An application transaction must commit
the output and the exact checkpoint together. A completed shard can then move
to another worker without opening a Flight read. The overall processing order
can change; do not infer unchanged training steps or model reproducibility.


```bash
torchrun --standalone --nproc-per-node=2 examples/python/pytorch_arrow.py \
  --dataset lake.analytics.samples --version 1 \
  --column id --column feature --workers 2 --checkpoint-dir /state/samples-epoch-1
```

For caller-defined subsets, supply the same `--ranges` file on every rank,
ordered by global rank then local loader, with one nonempty range per slot.
Automatic whole-version and explicit subset assignments have different
checkpoint identities and cannot resume one another.

Each worker opens its own authenticated clients and emits bounded tensors,
preserving BIGINT IDs as int64. Only the rank's **consuming process** records
progress, after the example has printed its batch. Reading, tensor conversion,
queueing and prefetch do not acknowledge consumption. To restart, rerun the
same command with `--resume` against the same per-rank SQLite databases
(`rank-N.sqlite3`). The example uses the SDK's single application checkpoint
owner, exact immutable assignment marker and per-shard compare-and-swap.
A replacement fences each prior local shard; stop or drain the previous
rank before restarting. Completed ranges open no Flight stream; unacknowledged
data is replayed. New runs refuse to overwrite existing state, and an obsolete
rank JSON file is rejected without importing or overwriting it. Use a
dedicated persistent local application directory per job/epoch, one active
consumer per global rank and the corresponding durable SQLite file available
to its replacement; this is not shared multi-host SQLite. Elastic world size
or loader-slot reassignment is unsupported by this fixed-layout example.
Its confirmation follows printed delivery, not a training update. For real
training, atomically persist the confirmed per-slot cursors with the
corresponding model/optimizer and RNG state under the application's existing
collective checkpoint protocol. Plain SQL inputs do not provide this restart
guarantee.

Choose batch limits compatible with the deployment. Interleaved DataLoader
output is not global delivery order. The independent high-volume real Arrow
and PyTorch gate in [Live Python SDK acceptance](python-acceptance.md#high-volume-arrow-and-external-pytorch-consumer)
validates every row and exact per-range projection against the retained
materialization; running the example alone does not qualify production.
The installed-wheel rank/restart qualification independently launches two
ranks and two spawned workers per rank, compares all original ranges and
requires a completed restart to open no Flight stream. It is separate from
the high-volume gate, which requires its approved Torch wheelhouse, retained
source, published Dataset and authenticated deployment.

A direct snapshot SQL read does not promise global order or restart ordinals. Image/audio/document
bytes should be streamed through the authorized FILE chunk reader into a
bounded external decoder or sink, not accumulated or converted to a giant
tensor. Model state, optimizer/checkpoint, shuffle and distributed training
remain the application's responsibility.

For a materialized RGB-D observation index, `examples/python/rgbd_episode.py`
illustrates a bounded frame read using a fixed Dataset version and exact FILE
version. The application supplies the original media layout and frame checksum;
it does not make external media retention implicit or qualify Native deployment.
Assign fixed, disjoint logical ordinal partitions to external consumers:

```bash
python examples/python/rgbd_episode.py --dataset lake.training.frames --version 7 \
  --volume lake.robot.media --worker-origin https://worker.example:8081 \
  --partitions 8 --partition 3
```

Each selected observation yields its exact global ordinal, episode ID, integer
nanosecond timestamp, RGB8 plane and little-endian uint16 depth plane. The
example opens only the selected byte range of the original conditional FILE
version and verifies its SHA-256 before giving it to the application. With
NumPy installed in the **application** environment, `numpy_planes(frame)`
provides read-only, shaped `(height, width, 3)` uint8 and `(height, width)`
little-endian uint16 array views of that same bounded frame allocation. Release
the arrays and frame after consumption; writable normalization, GPU transfer,
tensor conversion and model training are external responsibilities.

A two-camera application can store one row per camera and capture instant.
Project the camera ID, joint readings and action from the same materialized
version and join them to the verified frame by global ordinal. Group cameras by
episode ID and integer nanosecond timestamp. In a local run, two independent
Workers served a versioned MinIO Stage and an Iceberg-backed materialization.
The SDK verified 12 byte ranges across four objects for two episodes, three
instants per episode and two cameras. The external LeRobot 0.7.1 image dataset
writer and reader preserved every RGB pixel, millimeter depth sample, joint
reading, action and original timestamp. The consumer stored the uint16 depth
planes as INT32 and checked each reopened value against its source.

To produce an offline LeRobot v3 dataset, add `examples/python` to the
application import path. Run the two steps in separate environments so
that LeRobot can use its own PyArrow version. In the SDK application,
supply a complete materialized manifest and a FILE client with access to
the original versions.

```python
from lerobot_rgbd import export_snapshot

digest = export_snapshot(connect, files, space, manifest, "frames.arrow")
print(manifest.manifest_sha256, digest)
```

Transfer the completed IPC file and its two digests through trusted
channels. In the offline application with LeRobot 0.7.1, NumPy and PyAV,
pass the printed values as `manifest_sha256` and `digest`.

```python
from lerobot_rgbd import convert_snapshot
from lerobot.datasets.lerobot_dataset import LeRobotDataset

convert_snapshot("frames.arrow", digest, manifest_sha256, "episodes", fps=10)
episodes = LeRobotDataset("local/observations", root="episodes",
                          download_videos=False, video_backend="pyav")
first = episodes[0]
```

The example accepts up to 4,096 frames, 1 GiB of raw media, a fixed shape
and two cameras named `front` and `wrist`. Each IPC batch holds one verified frame.
The converter groups by episode ID and integer nanosecond timestamp,
then requires a complete pair, matching joint, action, label and IMU
values, and the declared cadence. It keeps the source timestamps and
camera IDs alongside LeRobot’s relative time and records the original
episode order and digests in `meta/pangrova.json`. Budget disk for the IPC
file and encoder staging, and memory for one episode of telemetry and
depth. Use fresh output paths. The default H.264 videos use YUV420 and
can change RGB values. Use `video=False` for exact image samples. Depth
stays in integer millimeters in both layouts.

To include both offline readers in the independent RGB-D acceptance
test, set `-Dpangrova.e2e.lerobot.python` to the absolute path of that
application’s Python interpreter. The consumer receives local data and
digests only. The SDK process retains the client credentials.

For synchronized inertial and joint data, use
`examples/python/rgbd_observations.py` with the same connection factory,
FILE client, space and published manifest. The projection reads the media
descriptor and the following columns together from each Arrow row.

| Columns | Meaning |
| --- | --- |
| `frame_id`, `camera_id`, `label` | Unique nonnegative integer per frame in this version, camera name and sample label |
| `action_code`, `joint_millirad` | Recorded action and joint position in milliradians |
| `ax_mm_s2`, `ay_mm_s2`, `az_mm_s2` | Integer acceleration in millimeters per second squared |
| `gx_mrad_s`, `gy_mrad_s`, `gz_mrad_s` | Integer angular velocity in milliradians per second |
| `fx_mpx`, `fy_mpx`, `cx_mpx`, `cy_mpx` | Positive focal lengths and in-frame principal point in millipixels |

For a vehicle recording, keep the RGB, depth and IMU clocks separately as
`timestamp_ns`, `depth_timestamp_ns` and `imu_timestamp_ns`. The drive example
uses measured forward speed (`forward_mm_s`), yaw rate (`turn_mrad_s`) and
heading (`heading_mrad`) in place of a joint and a commanded action. These
measurements describe the motion the vehicle executed. Preserve controller
commands separately when available. With a projected lidar image, zero depth
means no return. Select the nearest measured pixel to the principal point
before deriving the four-component RGB and depth feature.

For optional format compatibility, the [KITTI raw data](https://www.cvlibs.net/datasets/kitti/raw_data.php)
sequence `2011_09_26_drive_0005_sync` pairs rectified `image_02` frames with
Velodyne returns, OXTS measurements and tracklet labels. Use the calibration
for the recording date. Transform forward points to rectified camera
coordinates, project through `P_rect_02` and retain the closest positive
camera depth at each pixel. Store millimeters in the second plane, discarding
out-of-frame and unrepresentable returns. Keep the original sensor timestamps
at nanosecond precision and the time zone used for conversion. Record OXTS
forward velocity and angular velocity about the up axis as the measured
motion. Associate each frame with the set of active tracklet classes.
Obtain the data directly from KITTI only with authorization for the intended
use. KITTI is not a mandatory production training-data source; the
[required multi-sensor driving case](multimodal-pilot.md#required-industry-cases-and-source-eligibility)
can use a lawfully authorized real equivalent with the same sensor, time,
calibration, pose, projection and split guarantees.

Create an empty Lance table with `frame_id BIGINT, embedding VECTOR(4)`
dedicated to this Dataset version. Use a unique frame ID across all cameras.
The example below writes a single batch. Repeating an insert appends rows.

```python
from rgbd_observations import OBSERVATION_COLUMNS, insert_features, nearest_frames, observations
from pangrova.dataset import DatasetRangeRequest

table = ("lake_features", "training", "frames_v7")
request = DatasetRangeRequest(manifest, 0, min(256, manifest.row_count), OBSERVATION_COLUMNS)
features = {}
with observations(connect, files, space, request) as samples:
    for ordinal, sample in samples:
        if sample.frame_id in features:
            raise ValueError("duplicate frame ID")
        features[sample.frame_id] = sample.center_feature()
        del sample
insert_features(client, table, features)
query_id, matches = nearest_frames(client, table, next(iter(features.values())), 3)
```

This example requires a nonempty manifest. Each feature holds the red,
green, blue and millimeter depth samples at the pixel containing the
calibrated principal point. Exact L2 distance uses those four raw values
without unit normalization. Results include the frame ID and distance.
Use this deterministic representation to check data alignment and retrieval
before choosing a task-specific embedding.

For restartable jobs, the example's `consume_frame_range` accepts an immutable
`DatasetRangeRequest`, its saved `DatasetRangeCheckpoint`, and a caller-owned
transaction context manager. The transaction receives the previous and
proposed per-frame cursors and yields a sink that consumes `(ordinal, frame)`.
Advance the durable position only when that sink and its transaction exit
successfully. Persist the exact FILE space, packed layout revision
(`packed-rgb8-depth-u16le-v1`) and application checkpoint identity together
with application outputs. On restart, restore the saved cursor and independently
load the same Dataset version and assigned range. Reading a Flight descriptor,
opening a FILE range or converting arrays is not consumption acknowledgement.
One descriptor row represents exactly one frame, so each invocation requests
only the next `frame_budget` rows (or the remaining shorter interval),
draining those reads to successful terminal EOF. It does not request a
larger range and discard prefetched descriptors. The immutable checkpoint
still covers the application's entire original assignment.

The component regression uses actual PyArrow Flight, disk-backed HTTP FILE
ranges and a real SQLite application transaction. A bounded interval followed by
a fresh client and restored checkpoint reads only the remaining media and
descriptors. An optional external NumPy qualification reuses the same flow
with actual array views; run it in an application environment that supplies NumPy:

```bash
python pangrova-client/pangrova-client-python/tests/qualification/rgbd_numpy_consumer.py
```

Neither component qualification proves distributed trainer execution, a managed
production Native Worker, or retention of externally referenced media.

## External document and image shard supply

For applications that consume grouped image/text samples or document
payloads as local archives, `examples/python/multimodal_shard.py` writes one
bounded, uncompressed standard TAR shard from an exact materialized Dataset
range. The application owns the descriptor table and the selected FILE
space. Publish the following columns in its descriptor Dataset:

| Column | Meaning |
| --- | --- |
| `sample_id` | Stable application sample ID (string) |
| `caption` | UTF-8 text or annotation (string, at most 1 MiB) |
| `media_path`, `media_version`, `media_size`, `media_etag` | Exact relative FILE location and original conditional read identity; size is BIGINT, ETag may be null |
| `media_sha256`, `media_type` | Original content SHA-256 and declared MIME (PNG, JPEG, plain text, PDF, MP4 or WAV) |

The immutable ordinal is the archive member stem. Each sample comprises
`<ordinal>.txt` (caption), `<ordinal>.png`, `.jpg`, `.document.txt`,
`.pdf`, `.mp4` or `.wav` (original media), and `<ordinal>.json` (Dataset/FILE identity and
checksums). WebDataset 1.0.2 and a PyTorch 2.5.1 DataLoader reopened two
such shards in local qualification. An Iceberg and a Lance source supplied
four text and PNG samples. A historical CTAS selected the original rows
after both sources advanced. The client then published a materialized Dataset
from the resulting Iceberg snapshot and exported its two ranges. A local
Transformers 4.57.3 tokenizer reproduced the expected token IDs, and its
ViT image processor reproduced every channel of both 8 × 6 images. The
application retained each original FILE version and checked its SHA-256.

A second four-sample run included MP4 and PCM WAV alongside text and PNG.
The client reopened the two TAR shards through WebDataset. PyAV decoded all
three 16 × 16 RGB frames and their presentation times (0, 0.25 and 0.5
seconds). Python's WAV reader verified all 1,024 mono samples at 8 kHz.
The media bytes came from the original FILE versions.

### Publish a revision with caption embeddings

Keep the descriptor Dataset version and the external model digest alongside
the feature backfill. In the local text/image example, Ollama returned 384
coordinates per caption for `all-minilm`. The application wrote the sample ID,
event time, quality flag, model digest and JSON-encoded vector to Lance, then
ran `MATERIALIZE FEATURE VIEW … VERSION 1 SNAPSHOT '…'` against the selected
Lance version. A later append was excluded and the quality filter retained
five feature rows, including a repeated input.

To construct the revised training input, bind the **same** Lance version and the
descriptor Iceberg snapshot when joining. For example, substitute the captured
numeric source versions for the placeholders below.

```sql
CREATE TABLE lake.training.caption_training_v2 AS
SELECT DISTINCT d.sample_id, d.caption, d.media_path, d.media_version,
       d.media_size, d.media_etag, d.media_sha256, d.media_type,
       f.embedding_dim, f.model_digest, f.vector_json
FROM lake.training.descriptors FOR VERSION AS OF <descriptor_snapshot> AS d
JOIN features.training.captions FOR VERSION AS OF <feature_version> AS f
  ON d.sample_id = f.sample_id
WHERE f.quality = 1
```

Publish training Dataset version 2 with its `source_snapshots` bound to the
resulting Iceberg snapshot. The Python range client reopened both published
versions. Version 1 returned the original four captions and the original
manifest hash. Version 2 returned four unique rows with each model digest
and all 384 coordinates matching the external model response.

Choose fixed partitions, a maximum sample count and a bounded local shard
size. One invocation exports one shard and prints its resulting application
cursor and artifact receipt:

```bash
python examples/python/multimodal_shard.py \
  --dataset lake.training.image_text --version 7 \
  --volume lake.training.media --worker-origin https://worker.example:8081 \
  --output-dir /approved/shards --partitions 8 --partition 3 \
  --max-samples 128 --max-shard-bytes 536870912 > state-next.json
```

Persist the printed state with the artifact receipt before advancing the
application's assignment. The next invocation uses the same options and
`--checkpoint state-next.json`; write its new state to a separate file.
The exported shard's filename is deterministic for the fixed job assignment
and ordinal interval. An exact replay may reuse an existing byte-identical
artifact, never overwrite conflicting output. The example requires a local
POSIX output directory supporting hard links and directory synchronization;
one application writer owns each assignment. Saving the printed cursor is
not automatically atomic with installing a filesystem artifact. An export
checkpoint confirms only the source ordinal and the application's artifact
receipt; it does not restore a trainer's sample order, shuffle/RNG state,
batch or distributed worker topology, model or optimizer state.

For applications with transactional output, the `export_shard` function
provides the complete verified private shard to a publication callback
`publish(before, after, artifact)`. The callback owns committing the output
receipt and its checkpoint together. A completed checkpoint opens no
Dataset or FILE stream. Each source is located from its selected descriptor
and exact FILE version, not by listing storage directories. The original read
uses one authorized sequential FILE range per media object in bounded chunks
and verifies its full SHA-256 before publication. The example never collects the full media file into
memory; its TAR copy window is 64 KiB and its configured per-shard disk limit
is at most 512 MiB. Choose fixed limits appropriate for the media before
starting an assignment. If its exact selected shard cannot fit, no output
receipt or checkpoint is published; the application must explicitly choose
a new suitable assignment rather than silently changing its saved identity.
External current-version media must still be retained and independently
authorized; the descriptor does not pin external bytes.

The component regression uses actual PyArrow Flight, file-backed HTTP ranges,
a real synthetic PNG and multi-MiB UTF-8 document, standard-library TAR
readback and a SQLite application receipt/checkpoint transaction. A fresh
reader following a committed shard opens only the remaining Dataset range.
This is not a deployed Native Worker or a distributed training benchmark.


### Declare nested sample arrays and named structures

Declare a projected scalar array explicitly in the Training Dataset definition,
for example `"schema": {"sample_id": "BIGINT", "point_xyz": "ARRAY(ARRAY(DOUBLE))"}`.
For detection windows, use `ARRAY(STRUCT(time_ns BIGINT, confidence DOUBLE))`.
The declaration must match the SQL plan and serialized physical type, including
nested field names and field order.
The rest of the Dataset flow is unchanged: define, publish, acquire an
authorized read, and open the published Arrow stream through the Python SDK.

The published physical schema binds the array and element nullability as
planned by SQL. Treat a missing array, an empty array and an array with a null
element as three different observations; do not replace nulls with numeric
zeros unless the training application explicitly requires that policy.
Arrays do not encode tensor axis order, units or shape constraints; keep those
as data fields and validate them in the consumer. This contract allows up to
eight levels of arrays or named structures with unparameterized scalar leaves
and at most 32 fields per structure. Maps, FILE, vector and the managed-Blob
lookalike are not admitted through the generic nested route. Deployments must
qualify each connector and read strategy against their actual Arrow/Native path.

### Qualify complete typed industry samples from the original snapshot

The fixed/variable tensor examples qualify their own binary contracts. For a
full sample that contains detection boxes, point geometry, audio and RGB-D,
do not correlate independently reopened unordered SNAPSHOT streams by row
position. Reuse the same protected Arrow row and the original stable sample
ID when comparing all these values.

Prepare a small independent Arrow IPC **file** from the original producer
data (at most 4,096 rows and 64 MiB). It must have the independently expected
full physical Arrow schema, including named nested fields, integer widths,
nullability and metadata. Do not generate an oracle by exporting the
unverified Dataset which is being qualified. The producer declares the
following logical fields using the existing SQL Dataset definition:

```sql
sample_id BIGINT, time_ns BIGINT,
detections ARRAY(STRUCT(time_ns BIGINT, confidence DOUBLE, bbox ARRAY(DOUBLE))),
point_cloud ARRAY(ARRAY(DOUBLE)),
point_values VARBINARY, point_shape ARRAY(INTEGER),
audio_pcm VARBINARY, audio_shape ARRAY(INTEGER),
audio_start_sample BIGINT, audio_stop_sample BIGINT,
rgb VARBINARY, depth VARBINARY
```

Use the existing retained single-source SNAPSHOT publication for the actual
Lance, Iceberg or Paimon source version. Preserve the original declared
tensor metadata via `tensor_columns` and `variable_tensor_columns` in the
Dataset definition; for the qualification input, provide the independently
expected wire layouts, source identity and the exact published manifest and
schema digests. For example, a two-by-two RGB-D sample has these layout fields
inside the private `typed-contract.json`:

```json
{
  "dataset": {"catalog": "lake", "schema": "training", "name": "samples", "version": 7,
    "manifestSha256": "<exact published manifest sha256>",
    "schemaSha256": "<exact published schema sha256>"},
  "source": {"sourceId": "lake.raw.samples", "format": "LANCE", "snapshot": "12"},
  "oracleSha256": "<independent Arrow IPC file sha256>",
  "fixedTensorColumns": [
    {"column":"rgb","dtype":"uint8","shape":[2,2,3],"axes":["height","width","channel"],
      "byteOrder":"little","unit":"1","byteLength":12},
    {"column":"depth","dtype":"uint16","shape":[2,2],"axes":["height","width"],
      "byteOrder":"little","unit":"mm","byteLength":8}
  ],
  "variableTensorColumns": [
    {"column":"audio_pcm","shapeColumn":"audio_shape","dtype":"int16","axes":["sample"],
      "byteOrder":"little","unit":"pcm"},
    {"column":"point_values","shapeColumn":"point_shape","dtype":"float32","axes":["point","coordinate"],
      "byteOrder":"big","unit":"m"}
  ]
}
```

Replace the placeholders with the actual original immutable identities and
use the source's actual image dimensions, units and byte order. The original
audio interval is in sample units and half-open. A non-null variable point
tensor has shape `[N,3]`, including `[0,3]`; null shape and null payload remain
distinct from zero length. It does not imply that a separate nested point
cloud containing missing point elements can be reconstructed by silently
dropping those elements.

With the installed same-source SDK, PyArrow and NumPy, the existing qualified
deployment evidence and authorized client environment:

```bash
export PANGROVA_ACCEPTANCE_REVISION="$(git rev-parse HEAD)"
python pangrova-client/pangrova-client-python/acceptance/multimodal_typed_snapshot.py \
  --contract typed-contract.json --oracle original-samples.arrow \
  --deployment-evidence deployment.json --report typed-verified.json
```

It reads the actual published snapshot once and compares its stable IDs,
complete per-row values, logical nested offsets/validity and immutable
readonly tensor views with the independent source. It fails on changed
schema, layout, source, missing/repeated rows, changed PCM interval, altered
association between modalities, or unsuccessful terminal Flight. Repeat from
a fresh installed SDK process, with a new report file, for each actual
connector and deployment route; no physical qualification is inferred from
a source-format label. The local mandatory fixture uses real PyArrow
Parquet/IPC and TLS REST/Flight and exercises each of the three manifest
source-format declarations. That does not establish real backend connector
storage, metadata-only media-read counts, production throughput or source
license qualification. The existing independent connector/Native tests and
deployed storage counters remain separate gates.

### Stream a retained Dataset Blob across bounded Flight windows

For an authorized single-source Lance Dataset with the retained Blob Flight
capability, reopen the exact published manifest and use the source manifest
commitment, original cell length and stable row ID from trusted release
evidence. Each window obtains and closes its own authorized read, then confirms
physical drain on that exact original query before returning bytes or opening
the next window. An accepted close alone is not evidence of physical drain.

```python
from pangrova.dataset_blob import iter_dataset_blob_range_flight

for chunk in iter_dataset_blob_range_flight(
    client, published_snapshot, "payload", stable_row_id,
    start=first_offset, stop=last_offset,
    expected_size_bytes=recorded_cell_size,
    source_manifest_sha256=recorded_source_manifest,
):
    consume_exact_window(chunk.start, chunk.stop, chunk.data)
```

Offsets are half-open and each window is at most 64 KiB. No REST fallback or
re-resolution of the current object is permitted. A revoked subsequent lease
or a different source commitment stops the stream before that window is
released. Bind application acknowledgements and an independently computed byte
digest to your own durable outputs. This iterator does not make ordinary
Stage media historical and does not acquire new retention holds.

### Read a batch of independently verified media slices

When a reviewed sample manifest supplies the exact current FILE identity,
half-open byte offsets and SHA-256 of each slice, use the public Python
client to validate a small batch before decoding it. Compute the expected
hash from the original slice at ingestion, not from the read being verified.

```python
from pangrova.files import FileVersion, VerifiedFileRangeRequest

# recorded_members is a verified manifest page. Each file value is a
# FileVersion.to_dict() receipt saved at intake, not freshly resolved metadata.
requests = [
    VerifiedFileRangeRequest(
        member["sample_id"],
        FileVersion.from_dict(member["file"]),
        member["start"],
        member["stop"],
        member["slice_sha256"],
    )
    for member in recorded_members
]
for result in files.iter_verified_ranges(requests, byte_budget=4 * 1024 * 1024):
    consume_sample_slice(result.request.request_id, result.data)
```

The client rejects duplicate IDs and oversized batches before obtaining any
Worker grant. A batch may contain at most 256 intervals and 8 MiB total;
a caller may choose a lower limit. Every slice uses its own authorized,
version-conditional request and is delivered only after its length and hash
match. An authorization, identity, truncation or digest failure stops at
that slice. The method does not commit progress, cache, or fetch past versions
of ordinary Stage objects. Commit samples only after application processing;
use the existing retained Dataset Blob path when historical media is required.

## Ray Data from an ordered materialized range

The independent optional `pangrova-ray` package builds a Ray Data
`Datasource` over the original immutable Dataset selection. Install its
wheel (Ray Data 2.60.1) and the matching Pangrova SDK on each worker.
The base SDK does not import or depend on Ray. For the separately configured
live RGB-D fixture, install the adapter wheel and Ray Data 2.60.1 in the
interpreter supplied as `pangrova.e2e.ray.python`; the test rejects a missing
or mismatched package. This adapter's full
framework and multi-node qualification remains a separate release gate.

Install a trusted worker-local module (for example `my_worker.py`) on each
worker, with a no-argument `connect()` that constructs an authorized Pangrova
Client from that worker's local workload identity and transport settings.
Only its module/function name is serialized; never serialize credentials,
a Client, a grant or live Flight reader. Use the published manifest and
the exact projected Arrow schema of your source.

```python
import pyarrow as pa
from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
from pangrova_ray import RayReadPlan, read_dataset, ORDINAL

# Example projection contract: verify types, nullability and metadata
# against the actual immutable published source schema.
expected_schema = pa.schema([("id", pa.int64()), ("label", pa.string())])
selection = InputSelection(manifest, "MATERIALIZED", ("id", "label"),
                           ReadBudget(100_000, 64 * 1024 * 1024, 16, 2, 120),
                           0, manifest.row_count)
plan = RayReadPlan(selection, WorkerClientFactory("my_worker", "connect"),
                   expected_schema, logical_shards=8, max_block_bytes=16 * 1024 * 1024)
dataset = read_dataset(plan, concurrency=2)
for block in dataset.iter_batches(batch_format="pyarrow", batch_size=256, prefetch_batches=0):
    print(block.column(ORDINAL), block.column("id"))
```

Choose a fixed logical roster of 1 to 4,096 shards, independent of Ray's
runtime parallelism. Each ordered task opens its own bounded Flight
reads and emits a signed 64-bit global `__pangrova_ordinal`; reserve
that name outside the projection. Logical SNAPSHOT reads are unordered
and use one task, without invented offsets. Qualified physical reads
discover one original bounded member page at a time using
`discover_ray_physical_plans`; metadata continuation is not a consumption
checkpoint. Physical output and snapshots do not manufacture stable ordinals.

A block whose retained Arrow buffers plus ordinals exceed the configured
limit fails before delivery. Configure Ray's object store, task scheduling,
transformed data and application memory separately.

Ray can reorder or re-execute tasks. Keep transformations free of writes.
Only the consuming application may atomically commit durable outputs and
progress. A retry can return the same ordinal; arrival or read completion
is not application consumption. The existing `ray_rgbd.py` acceptance driver
checks a bounded set of 12 positions and frame IDs, then uses its fixture's
ordinary SQL output and retrieval path after tasks finish. This one
in-process duplicate check is not a distributed sink or exactly-once claim.

## External typed Parquet interchange

Applications using Arrow Dataset, Hugging Face Datasets, Ray Data, Spark, or
another Parquet-capable framework can consume an explicit immutable
materialized range through the repository's
[parquet_dataset_export.py](https://github.com/pangrova-io/pangrova/blob/main/examples/python/parquet_dataset_export.py)
example. This is an external interchange file, **not** a new Pangrova
connector or a server-side export/publication capability. No new SDK
dependency is required beyond its existing Arrow extra.

A local check exported 16 ordered `BIGINT`/`INTEGER` pairs, including IDs above
2⁵³, from a frozen materialized version. Hugging Face Datasets 4.0.0 and Ray Data
2.60.1 reopened the Parquet file and matched the row order and value digest from
PyTorch and JAX readers of the same version. TensorFlow 2.22.0 matched that digest
after writing and reopening a TFRecord with serialized INT64 and INT32 tensors.
The macOS check ran PyArrow 20.0.0 and TensorFlow in separate processes because
loading their native libraries together failed during initialization.

For a local TensorFlow shard, `examples/python/tensorflow_records.py`
validates a completed Parquet export against its original SHA-256 and
the exact assigned `DatasetRangeRequest`. Pass the individual artifact’s
interval and projection, including the original starting ordinal. The
example requires non-null `id BIGINT` and `score INTEGER` in that order.
It checks the original publication footer before staging two temporary
NumPy arrays. A separate TensorFlow interpreter writes the records,
reopens them and compares every value before the new file becomes visible.

```python
from tensorflow_records import convert

convert("pairs.parquet", artifact.sha256, request, "pairs.tfrecord",
        tensorflow_python="/path/to/tensorflow/bin/python")
```

In the TensorFlow application, iterate in the original row order. Each
element carries at most 1,024 IDs and scores. The final batch may be
shorter. The reader checks the manifest, ordinal, cardinality and tensor
lengths as it consumes batches. Exhaust the iterator to verify the whole
shard. Keep the file in trusted application storage.

```python
from tensorflow_records import training_batches

for ids, scores in training_batches("pairs.tfrecord", manifest_sha256, start, stop):
    print(ids.dtype, scores.dtype, ids.shape)
```

LeRobot 0.7.1 also reopened the numeric pairs as two offline episodes. Its
declared feature schema preserved the INT32 action, while its default scalar
reader returned an INT64 tensor. The consumer checked the value range before
converting the action back to INT32. This check covered numeric frames.

```bash
python examples/python/parquet_dataset_export.py \
  --dataset lake.training.samples --version 7 \
  --column id --column embedding --column capture \
  --start 0 --stop 1000000 --max-rows 65536 --row-group-rows 4096 \
  --max-bytes 536870912 --output-dir /application/approved-files
```

One invocation prepares one bounded file (at most 65,536 rows with these
options). It reads the chosen columns via authenticated, version-specific
Flight ranges, writes typed Arrow batches directly to Parquet 2.6 with ZSTD,
and verifies the completed footer, row count and Arrow schema before making
the output available. Schema metadata, fixed-size vectors, decimal values,
nested fields and nanosecond timestamps remain typed; the example does not
convert them to Python dictionaries or pandas. Use a schema supported by
the Arrow Parquet writer and the intended consumer. The example coalesces
adjacent typed inputs across Flight pages into row groups of at most the
requested size, conservatively retaining at most 4 MiB of referenced input
buffers for pending groups. A larger already bounded input is written directly;
the existing maximum of 4,096 row groups and encoded-file byte budget remain
unchanged. Row groups can be smaller when the buffer ceiling requires it.
Neither the pending-buffer ceiling nor Parquet compression guarantees a fixed
encoder or total process memory footprint.

The file's `pangrova.dataset-publication` footer holds the immutable Dataset
manifest, exact mixed-format source version vector, projection and original
global ordinal interval for that file. It is metadata, not an authorization
grant or a server-issued publication receipt. The example never enumerates
source storage directories. It streams one bounded input batch, admits at
most 4,096 row groups and at most 512 MiB encoded output, including footer
bytes. If the caller's selected rows exceed a limit, reduce the assigned
file rows and reopen the unchanged application checkpoint.

The CLI emits a content-addressed file receipt and a candidate checkpoint.
The application must durably choose the receipt and commit its position
together before the next invocation (pass only that committed
`checkpoint` JSON object via `--checkpoint`). The library-style
`export_parquet` function accepts the same application-owned commit callback
as the other ordered consumers. A completed checkpoint opens no further
read. Independent encoders or Flight batch boundaries can change Parquet
bytes on replay; do not infer byte-identical encoding or trainer exactly-once
from the stable logical range. An unpublished candidate is not part of the
committed data set.

For an exactly published **zero-row materialization**, omit `--start`,
`--stop` and `--checkpoint`. Select the columns as usual. The example uses
the authenticated, retained Arrow schema from the existing version endpoint to
produce a strictly typed zero-row Parquet file (no row groups and no Flight
request). It independently reopens the file before reporting the candidate
receipt. Its `pangrova-empty-parquet-v1` footer records the original immutable
manifest and projected columns, not a fabricated range or consumption
checkpoint. The CLI returns `"checkpoint": null`; the application owns
publication of the schema-only candidate just as it owns populated files. The
library-style `export_empty_parquet` accepts an artifact-only callback.
If publication schema evidence is absent, or a selected type cannot make the
same strict Arrow/Parquet round trip even with zero rows, the export fails
without reporting a candidate. External framework-specific empty-input
semantics still require qualification.

The downstream framework receives the **explicit committed file list**, not
a mutable directory scan. For example, with official PyArrow:

```python
import pyarrow.dataset as ds

# Load these paths from the application's verified output receipt manifest.
scanner = ds.dataset(committed_parquet_paths, format="parquet").scanner(
    columns=["id", "embedding"], batch_size=4096,
    batch_readahead=0, fragment_readahead=0
)
for batch in scanner.to_batches():
    print(batch.num_rows)
```

Validate every receipt's exact size/digest and file interval before including
it in the list. The application assigns workers and controls training
shuffle, RNG, optimizer state, and coordinated checkpoints. The Arrow-only
contract fixture independently reads the real generated files with Arrow
Dataset Scanner after a SQLite application receipt/cursor commit, and checks
the exact nested typed values, including nanosecond time and BIGINT IDs.
The three-format vector in that fixture exercises the public metadata
contract, not the physical connectors. Deployed mixed-format Native/Flight
execution, alternate framework installation and throughput are separately
qualified.
