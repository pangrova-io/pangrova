---
title: "Streaming"
description: "Stream ingestion and dynamic table SQL"
---

# Streaming

Stream syntax and dynamic-table syntax have different maturity boundaries.

## Current Execution Status

| Surface | Current wiring |
|---|---|
| Stream DDL | Enabled on QUERY with streaming and an authenticated MetaServer SQL session |
| CDC ingestion | The maintenance leader can assign a bounded Kafka range to a Worker for an append-only managed Iceberg table with an existing snapshot. Full recovery qualification is pending. |
| Continuous-query refresh | On MetaServer, an accepted declaration records the target lag. It does not start a scheduled refresh. |
| Dynamic tables and materialized views | MetaServer supports declarations, status, suspend/resume and non-cascading drop. A successful new declaration is pending its first refresh, not a published result. |
| Manual refresh | A QUERY host with a managed writer accepts manual full refreshes for [eligible Iceberg views and dynamic tables](#refresh-materialized-view). |
| Materialization observability | `SHOW MATERIALIZATIONS` reads declaration status. Use refresh history to trace manual attempts and published generations. See [Materialization observability](#materialization-observability). |

For a managed Iceberg stream, one MetaServer commit advances the catalog head,
the original write receipt and the stream offsets. Kafka and object storage act
outside that transaction. A successful CREATE records the definition. Verify
publication and progress separately before relying on an ingest. See [Streaming Architecture](../architecture/streaming.md) for
execution and recovery details.


## Stream DDL

### CREATE STREAM

A creator needs current INSERT access to the target. Use a fully qualified
target and a [protected definition provider](../architecture/streaming.md#stream-definitions-in-metaserver).
The session owner can inspect, suspend, resume and drop the stream while that
access remains current. Reusing the name after a drop creates a fresh checkpoint.
Avoid inline credentials in SQL or source properties.

```sql
CREATE STREAM IF NOT EXISTS clickstream_ingest
FROM KAFKA (
  'bootstrap.servers' = 'kafka-broker-1:9092,kafka-broker-2:9092',
  'topic' = 'web.clickstream.events',
  'group.id' = 'pangrova-clickstream-consumer'
)
FORMAT 'debezium-json'
INTO prod.analytics.events
WITH (
  'batch_size' = '1000',
  'cdc.write.privileges' = 'INSERT'
);
```

<!-- behaviour: streaming.cdc-write-authority -->

Set `cdc.write.privileges` to `INSERT` for the managed Iceberg path.
The creator needs current read access to the full input, INSERT permission
and permission to alter the table at publication. A replacement table with
the same name cannot inherit another table's published offsets.
The declaration syntax also accepts comma-separated combinations of
`INSERT`, `UPDATE` and `DELETE` for providers supporting those operations.
The Coordinator never infers write authority from the source format. Missing or
invalid actions fail before connector allocation. A decoded event outside the declared
operation set fails the batch without catalog publication or offset advancement.
A stream and its destination must declare the same target kind. The default
is `BUSINESS_ROWS`. On a deployment qualified for Lance event ingestion, set
`'cdc.target.kind'='EVENT_TABLE'` on both the event table and the stream.
The stream still requires an explicit list of permitted source operations.
The destination stores each change as an immutable event.

To install independently accepted realtime roles, start the Coordinator
with `--realtime-trust-key /absolute/key.der --realtime-release /absolute/release.json`.
The version 1 release manifest binds signed reports to the running Coordinator,
Worker artifact, Native library and registered inventory. Each role needs its
own Ed25519 proof and one provider. `REALTIME_EVENT_INITIALIZATION` accepts S3
or OSS. `REALTIME_EVENT_PUBLICATION` and `REALTIME_HISTORY_READ` require S3.
Initialization alone never enables ingestion.

For the private retained-history reader, pass both options to its Worker and
add `--realtime-coordinator-artifact /absolute/coordinator.jar`. The Worker
requires the history proof and verifies its own running artifact. The
ordinary ingestion Worker needs no history grant. Omit the realtime options
to leave these grants disabled. A missing proof file, duplicate role, or
artifact mismatch stops startup.

Before issuing a task, the Coordinator checks eligible CDC Workers against
the fixed Native and output buffer reservation. Memory already assigned to
prepared work is deducted from the latest available capacity. If no Worker
fits, processing waits for capacity without advancing the source offset.
For an event stream, each maintenance visit bounds the publication by
the number of eligible Workers and the existing publication limit. With
no eligible Worker, the visit ends before acquiring a new execution owner
or allocating a write. The next visit checks current capacity again.
The original Iceberg SDK path sizes its grant on the chosen Worker.

Each staging task must fit both event object I/O grants. The Worker counts
the cumulative Arrow IPC bytes, including recovered fragments, before it
requests another durable object slot. If a complete source record cannot
fit or the task exhausts its fixed grant, the Worker reports
`STREAMING-0002`. The Coordinator fences the affected stream revision as
`FAILED` and leaves the last committed offset unchanged. Reduce `batch_size`
for a multi-record batch or increase the applicable per-task grant before
resuming the stream. A single record must still fit the Arrow fragment
limit. Temporary loss of Worker capacity does not trigger this transition.

On failover, journal recovery starts after the Coordinator can receive
authenticated Worker callbacks. Before dispatching event publication,
the new Coordinator requires a fresh heartbeat from a qualified Worker
after registry recovery begins. Until one arrives, publication stays pending.
A committed shard whose journal entry
is still pending must be reopened at its recorded version and writer epoch.
The successor checks the original evidence before acknowledging the Kafka
offset. While that evidence remains unresolved, the stream cannot admit
another batch.

For an exact committed execution, MetaServer checks the current stream owner,
table identity and permissions in the same read view. It reconstructs the
publication digest from the original Worker results before returning the
shard IDs, versions, writer epochs, row counts and request digests. This
lookup issues no new publishing permission. A history listing omits these
per-stage results. A missing or inconsistent result cannot serve as proof
of a committed empty batch. The authorized event head identifies the original
transaction object alongside its prepared manifest and any merged data.
Readers must use the recorded version ID, length and SHA-256 digest for
each object, even when the provider exposes a newer version under the key.

When a batch finds incompatible target kinds, the Coordinator records
`FAILED` on that stream revision before allocating a write. The committed
offset stays unchanged. Correct the stream settings or the destination
and use `ALTER STREAM orders_stream RESUME` to resume processing. Missing
event I/O budgets and an unsupported target connector also require
operator intervention. Temporary Worker unavailability leaves the
stream eligible for scheduling. Before reserving an event batch the
Coordinator checks for 512 MiB of available task memory per Worker
(256 MiB Native and 256 MiB JVM), after system reservations and other
admitted work. It checks the same requirement again at dispatch.

Paimon primary-key tables and a bounded subset of Iceberg tables support CDC
`UPDATE` and `DELETE`. Paimon primary-key MERGE uses one ordered source
partition and one SDK writer per bounded publication range. Multiple polls of
that range are staged together; independent writers that start at the same
snapshot cannot establish the order of repeated changes to the same key.
Multi-partition MERGE is not qualified for publication. INSERT-only streams
retain independent bounded append ranges. Iceberg mutations require a format v2 table that is
unpartitioned or has one stable identity partition specification, whole Parquet files, Parquet position
deletes, and boolean, integer, bigint, string, exact fixed-scale decimal, DATE, TIME, TIMESTAMP,
VARBINARY or non-partition FIXED columns.
An update may change
identity partition values; the delete uses the exact source file's partition and
the after-image is written to its new partition. Transformed and evolved
partition specifications remain unsupported. Before-image scans also validate
each surviving row against its declared identity partition; inconsistent
existing data requires an explicit repair before mutation. Capture complete
before and after images. Each before-image must identify exactly one visible
row, including changes from earlier events in the same range. Values in the
supported INTEGER and BIGINT image columns are compared in the exact target
integer domain; fractional or out-of-domain values are not silently narrowed.
DECIMAL images are normalized to the declared precision and scale without rounding;
SDK file pruning and before-image comparison use that same exact decimal domain.
Temporal images preserve their declared units; Iceberg v2 TIME and TIMESTAMP require exact
microsecond precision. A timestamp without time zone keeps its wall time, while a zoned
timestamp is represented by the UTC instant. The SDK partition and before-image domains agree.
Binary images keep their exact declared byte content (including empty, NUL and non-UTF-8 bytes),
and FIXED data columns require the SDK-declared byte length. The official Iceberg 1.12 FIXED
partition manifest limitation remains; a VARBINARY identity partition is supported.
Use a single source partition to preserve that event order.
The connector rejects a mutation scan above 1,024 files, 100,000 records, or
64 MiB of file data. The ordered CDC range has a 16 MiB payload limit and at most 10,000 offsets.
Append-only Iceberg streams continue to use the append sink.
The Coordinator admits up to 1,000 source offsets per partition in each
publication cycle. An empty poll can occur while records are still available.
If the provider reports an exclusive end below the admitted range end, the batch
fails before publication and offset acknowledgement. A record at or beyond
the range end can establish that a compacted interval was traversed.
Kafka can also complete an invisible tail from its actual exclusive read
position after a successful poll, only after all returned records are
processed and exact assignment and log bounds are revalidated. A log end
alone never completes a range. A completed range with no decoded rows still
finishes its original connector INSERT or MERGE sink and publishes a real
fingerprint-bearing catalog commit before acknowledging offsets. No
processing time or event counts are inferred from invisible offsets.
In COMBINED mode, each successful Worker reports the counts of consumed records,
control records, decoded envelopes and missing event times for each staged range.
It also reports the earliest and latest source event times when available.
The Coordinator validates these observations against the issued task and its
source ranges before publication. Both COMBINED and MAINTENANCE retain the
range observations in the write intent and compact commit receipt. An event
with no source time keeps its timestamp unknown.
Both roles recover offsets from the exact committed journal receipt under the
current stream checkpoint. A missing prior interval blocks advancement; replay
of an already acknowledged receipt is idempotent.

After a role upgrade, stream generations with unresolved
legacy transactions require reconciliation before they can ingest new offsets.

The identifier after `FROM` selects a source provider on the Coordinator. Kafka is
the bundled source. Its `bootstrap.servers` and `topic` settings must be nonblank.
Without an explicit `group.id`, each creation uses its own checkpoint identity as
the consumer group suffix. Kafka readers use byte-array deserializers and explicit
offset commits. Once a durable range is admitted, its exact partition assignment
and next offset must be within the current broker log bounds. A retention
gap or truncated log fails the batch rather than silently resetting to an
earlier or later offset. For each new partition the Coordinator first
reconciles existing committed publication receipts, then freezes its initial
next offset with the source observation, before admitting work or declaring the
stream idle. A valid group-committed position takes precedence; otherwise
`auto.offset.reset` selects earliest, latest (the Kafka default), or none
(fail without a group offset). Existing durable positions never use that
policy again. Choose earliest to consume the currently retained history.
A missing prefix of an existing checkpoint requires reconciliation, not an
implicit reset.
`FORMAT` selects a separate envelope decoder. Unknown providers,
unsupported formats, and invalid required source settings fail before the definition
is stored. Restart uses the provider identifier recorded with that definition.

### Read the latest committed event batch

Use a separate read version to sample a stream while keeping an older
training version unchanged. The head is the latest **committed batch with
decoded events** at the Coordinator's journal lookup for the current tenant
and stream generation. It excludes pending writes. Each request selects one
commit even when ingestion continues during planning or export. An unqualified
SQL scan of an event table remains unavailable.

A committed interval containing only control records, such as Debezium
tombstones, still advances the source offset. Its original receipt proves
zero decoded events, so it creates no readable stage or Dataset version.
The Coordinator verifies trailing control receipts together with the latest
event batch before returning that batch. A stream with no committed events
returns HTTP 404 for source discovery and head pinning. An explicit enrollment
of a control-only execution fails validation before any version is created.
Missing evidence never counts as proof of an empty interval.

This operation uses the same S3 retention, role, access and budget
requirements as [frozen history](#freeze-a-committed-event-batch-for-training).
Choose a fresh version ID and a future retention deadline for each new
commit. The version holds the original object revisions and a read manifest
without copying event rows. The existing Dataset retention service releases
those holds after expiry and reader drain. A reused version with a different
commit or definition fails.

POST to
`/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/retained-history/head/{stream}`.
Supply only `definition`, a single-source `SNAPSHOT` definition with the
projection, schema, lineage and `retention_until_epoch_ms`. Omit
`source_snapshots` and `originalCommitExecutionId`. The Coordinator supplies
both from the same authorized receipt. Keep the returned `source` and
`history` together.

In Java or JDBC, call `datasets.pinRealtimeHead(id, stream, definition, timeout)`
and pass the returned `history()` to `exportHistoryStageArrowIpc` and
`nextHistoryStage`. In Python, use an authenticated client and a writable
Arrow draft.

```python
from pangrova.dataset_history import pin_realtime_head, export_history_stage_arrow_ipc, next_history_stage

head = pin_realtime_head(client, "events_catalog", "default", "orders_head", 1,
                         "orders_stream", definition, timeout=90)
candidate = export_history_stage_arrow_ipc(client, head.history, draft, timeout=90)
next_start = next_history_stage(client, head.history, candidate.checkpoint, timeout=90)
```

Use `next_start` with the same history for the next stage. A new head
request may select a different commit. To reopen an earlier selection,
use its recorded execution ID and base snapshot with the explicit
history API below.

### Check the current event base

Use [event progress](../getting-started/clients/rest-api.md#inspect-retained-event-progress)
to inspect the latest committed data batch and its published base in a
single read. The row, stage and byte counts describe only that batch.
Pending writes and later control records leave its identity unchanged.

| Point in the stream | `source.baseSnapshotId` | `baseVersion` | `mergedIntoVersion` |
|---|---:|---:|---|
| First data batch commits | 2 | 2 | `null` |
| That batch becomes the published base | 2 | 3 | 3 |
| A new data batch commits on the merged base | 3 | 3 | `null` |

For physical index coverage, read the pinned stage's `indexProgress`.
A committed batch alone does not establish which index files were retained.

### Read a range of committed event batches

Use execution IDs from authorized history discovery as inclusive boundaries.
POST to `/v1/training-datasets/retained-history/sources/{stream}/range`
with a required `lastExecutionId` and an optional `firstExecutionId`.
Omitting the first ID starts at the first committed receipt of the current
stream generation. The response contains `batchCount` and `batches`, each
with a zero-based `ordinal` and a `source` suitable for explicit enrollment.
Java and JDBC expose `datasets.retainedHistoryRange(stream, first, last, timeout)`,
where `first` is an `Optional<String>`. The [CLI](../getting-started/clients/cli.md#list-committed-batches)
prints the ordered list of sources.

Both range and head lookups verify up to 64 committed receipts, including
control-only intervals. A larger interval fails without returning a partial
list. Choose closer recorded boundaries to narrow a range. Explicit endpoints
must identify committed event batches. An unknown, control-only or reversed
endpoint returns HTTP 404. A change of physical source or a gap between
admitted intervals on one partition also prevents reading the range.
A range must stay on a single base version. When a merge separates two
batches, export each interval separately using its own first and last
execution IDs.

Each control-only receipt still participates in tenant, source and continuity
checks. Only batches with decoded events receive an ordinal, count toward
`batchCount` and use a read version. For example, two event batches separated
by a control-only commit use versions 1 and 2 when the first version is 1.
A stage in a readable batch can still produce zero rows after projection.
Discovery requires the same table read and metadata access as head selection.
It provides no storage grants. Each subsequent enrollment and stage read
checks the original authorization and retained S3 object versions.

Java, JDBC, the CLI and Python can write every stage to one Arrow IPC stream.
Use the same definition as a head request, with no source selector. Reserve
consecutive Dataset versions, one per batch. The examples below use a writable,
unpublished draft and two original execution IDs saved by the application.

For Java, obtain `datasets` from the HTTP client or JDBC connection. Supply
a new writable byte channel. The client leaves the channel open.

```java
var firstVersion = new DatasetVersionId("events_catalog", "default", "orders_range", 1);
var receipts = datasets.exportHistoryRangeArrowIpc(
        firstVersion, "orders_stream", Optional.of(firstId), lastId,
        definition, draft, Duration.ofSeconds(180));
```

For Python, supply a writable binary stream.

```python
from pangrova.dataset_history import materialize_history_range_arrow_ipc

receipts = materialize_history_range_arrow_ipc(
    client, "events_catalog", "default", "orders_range", 1,
    "orders_stream", definition, draft,
    first_execution_id=first_id, last_execution_id=last_id, timeout=180,
)
```

One deadline covers discovery, enrollment, Flight reads and stage traversal.
The client verifies each stage's schema, including stages with zero rows.
Each read must finish and its close must succeed before the next stage opens.
Rows appear in journal commit order and then in each batch's sealed stage order. The stream contains the selected event projection. Reconstructing
current table state from change events requires a separate operation.
Each receipt identifies the source, pinned read version, stage count,
observed rows and final checkpoint. Publish the completed draft together
with its receipts. On any failure discard the draft. The individual versions
already pinned remain subject to normal retention. Repeating the same
interval and definition can reopen them.

### First-generation maintenance boundary

The dataset owner can explicitly publish the first base from a frozen event
batch. Send `POST /v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/retained-history/merge-base`
with the single JSON field `manifestSha256` from the retained history response.
The dataset version in the path identifies the freeze. The server resolves the
source table, commit, storage versions and Workers. Extra fields are rejected.

Enrollment, opening a stage, finding its successor and merging the base each
require a separate authenticated request. The Coordinator records the action,
tenant, dataset and version in the query journal through a request fingerprint.
After publication the fingerprint also binds the exact manifest. A stage read
cannot authorize a merge. The merge requires access to every event column and
permission to alter the source table.

On success the response includes `executionId`, `baseVersion` (2),
`publishedVersion` (3) and `rows`. Keep the execution ID for reconciliation.
Do not repeat the request after a timeout. Verify the original publication
with the operator before attempting any further maintenance. The existing
frozen history continues to refer to version 2.

Pause producers and check the last committed offset before requesting the
merge. After publication, resume the same stream. Its next batch uses
version 3 and the same event store. The head still identifies the last
committed batch until a new data-bearing batch commits. Then the head and
its pinned training read identify version 3. A read pinned before the merge
continues to use the original version 2 objects.

The catalog must prove that version 3 is the observed successor of the
initialized table. Workers verify the original manifest and data file by
S3 version, size and SHA-256. A replacement at the same key cannot satisfy
that proof. Publication allows up to 8 MiB of cumulative SDK range reads
against the verified data file in addition to its checksum pass. This limit
is separate from the staged event read budget. Missing evidence or an
exhausted budget prevents acknowledgement of the new offset. A temporary
loss of qualified Workers does not by itself invalidate the target.

Java and Python retained history handles bind the base selected at enrollment
or returned with the head. The client verifies the base in each stage receipt
before reading Arrow data. For an explicit freeze, use the discovered
`baseSnapshotId` as the value in `source_snapshots`. A second merge of
the same table is unavailable.

Choose one client for each publication. With a Java retained history handle,
call `rest.trainingDatasets().mergeRetainedHistoryBase(history, Duration.ofMinutes(2))`.
With the Python SDK, import `merge_retained_history_base` from
`pangrova.dataset_history` and call
`merge_retained_history_base(client, history, timeout=120)`.
Both clients send a single request.

#### Submit one background merge

For a background operation send the same POST and body with both
`Prefer: respond-async` and `Idempotency-Key`. Choose a unique key of
1 to 256 visible ASCII characters, excluding commas. Keep the same key
and exact request when reconciling a lost submission response. The
Coordinator needs signed query routing and asynchronous query dispatch.
A `202` response with `Preference-Applied: respond-async` confirms durable
acceptance. Only the original owner may dispatch the operation. A duplicate
submission within the acceptance retention window returns the original
receipt. Changing the target or manifest under that key is rejected.

In Java, call
`datasets.submitRetainedHistoryBaseMerge(history, key, Duration.ofSeconds(30))`.
Keep the receipt private. Use `rest.resumeQuery(receipt)` to follow the
original query and wait for `QueryWaitTarget.DRAINED` with an absolute
deadline. Require a successful terminal state and check event progress
against the original commit. An owner outage can leave the operation
unconfirmed. Do not submit again with another key or after the acceptance
record expires. Have an operator verify the original publication by query ID.
The background request schedules one merge under the requesting user's
permissions. It does not enable periodic maintenance.

With [JDBC](../getting-started/clients/jdbc.md#dataset-stage-and-file-access),
use `PangrovaConnection.trainingDatasets()` for submission and
`PangrovaConnection.resumeQuery(receipt)` for observation. The
[CLI](../getting-started/clients/cli.md#submit-one-background-event-merge)
takes the exact enrollment output with `--query-job-action submit-history-merge`
and reopens its private receipt with `status` or `await`.

The private S3 maintenance operation accepts one committed, data-bearing batch
on an empty, initialized version 2 event table. It requires an active source
hold, unfiltered table `SELECT` and `ALTER`, and two distinct enrolled Workers.
The selected batch must contain one complete stage of at most 10,000 events.
The SDK must find a single complete generation with exactly those rows.

One Worker prepares a private file of at most 64 MiB. The catalog reserves
its exact name, size and digest before upload. A second Worker opens the
original object versions for the candidate manifest, transaction and data,
and compares every event against the committed stage. A missing response
leaves the operation unconfirmed. Reissuing a storage write could create a
second object version and is blocked.

After the original deadline, the Worker waits for any local SDK call to finish
and discards the expired plan's private spill. It releases the memory grant and
catalog lease only after local cleanup succeeds. This leaves remote versions
and the durable operation status unchanged. Local cleanup cannot authorize
publication or another upload.

The catalog requires a joined local retirement before the version 3 switch.
It locks the original head and checks for later batches across every stream
on that base. A pending event write on the same base also blocks the switch,
including a write whose shard has reached storage but whose source checkpoint
is still pending. A writer cannot start publication with a superseded base.
Ordinary `COMPACT`, history exports and checkpoint reads do not schedule
this private operation. A successful export alone gives no publication rights.

To inspect the version 3 transaction, use the official Lance Python SDK
15.0.0 and call `dataset.read_transaction(3)`. The update should reference
version 2 and identify the compacted shard. The Java 0.39.0 SDK can scan
the rows but cannot decode this transaction’s MemWAL compaction marker.

### Freeze a committed event batch for training

This private API requires both roles to have the independent S3 history
proof. Enable the Coordinator's Dataset lifecycle with `indexing.enabled`,
configure a positive `coordinator.training-dataset.source-read.max-bytes-per-task`,
and install the current Worker mTLS file-custody roster. The tenant must be
active. The selected S3 object versions need Object Lock in COMPLIANCE mode
through the requested retention deadline. Bucket versioning alone is insufficient.

Source discovery, range selection and progress expose unfiltered batch
metadata. The Coordinator checks the current table and metadata permissions
before reading the journal and again before returning results. An applicable
row filter or column mask blocks those metadata operations. Direct
enrollment first authorizes and compiles the protected source query. An
unknown execution ID and one belonging to a different tenant, table or base
snapshot return the same unavailable-receipt error. Frozen reads remain
bound to the original authorized plan and manifest. Discard any partial
output if a policy change prevents reopening that plan.

1. Call `client.trainingDatasets().retainedHistorySource("orders_stream")`
   or `GET /v1/training-datasets/retained-history/sources/orders_stream`.
   The caller needs table read and metadata access. Keep the returned
   `originalCommitExecutionId` and `baseSnapshotId` together. Discovery selects
   the latest committed receipt for the current tenant and stream generation.
   While the next batch awaits confirmation, readers still see the previous
   commit. A stream with only pending work or a missing history role gives no
   source. A replacement stream cannot inherit the previous generation's receipt.
2. Call `enrollRetainedHistory(id, executionId, definition, timeout)` with
   a new Dataset version ID and a single-source `SNAPSHOT` definition.
   Use the returned table and decimal base snapshot in `source_snapshots`.
   The Coordinator checks the original journal receipt, source privileges
   and Dataset creation privileges. It derives the shard selection itself.
   Save the returned manifest and retention deadline. An identical request
   by the same owner can reopen that version. A different commit requires
   a new version.
3. Call `exportHistoryStageArrowIpc(version, Optional.empty(), draft, timeout)`.
   Commit the draft and returned completed checkpoint together only after
   the call succeeds. On failure discard the draft and reuse the same
   stage start. Call `nextHistoryStage(version, completed, timeout)` and
   pass its returned start to the next export. Empty means the sealed
   manifest has ended.

The HTTP version path is
`/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/retained-history`.
POST an object containing `originalCommitExecutionId` and `definition` there.
POST `manifestSha256` and `checkpointToken` to its `/open-stage` or
`/next-stage` subpath. Only the first open accepts a null checkpoint.
The open response contains `read`, `checkpointToken` and `indexProgress`. Use the exact
Flight ticket, check terminal query success and close the lease with
`DELETE /v1/training-datasets/reads/{readId}`. A completed token retains
the same plan and member, with position −1 and the exhausted bit set.
The Java and Python clients handle the ticket, terminal status and lease close.
JDBC exposes the same reader through `PangrovaConnection.trainingDatasets()`.
The [CLI history commands](../getting-started/clients/cli.md#read-a-frozen-event-history)
export a complete stage and report the next start in the same receipt.

After a successful stage export, use Java or JDBC `candidate.indexProgress()`,
Python `candidate.index_progress` or the CLI receipt's `indexProgress` to
inspect the frozen MemWAL index. HTTP callers must complete the Flight read,
check query success and release the lease before saving this observation.

| Field | Meaning for this stage |
|---|---|
| `baseVersion` | Accepted Lance base at commit time, either 2 or 3. A batch committed on version 2 keeps that value after the merge. |
| `shardScopeSha256` | Opaque shard identity scoped to the tenant, table generation and event store |
| `shardVersion`, `writerEpoch` | Exact shard manifest version and writer epoch from the committed publication |
| `indexedSstables` | Number of frozen SSTables with a retained manifest, both primary-key B-tree files and a Bloom filter |
| `physicalCohortSha256` | Digest of the immutable physical dependencies for that observation |

Compare shard versions only when the shard scope matches. The same stage
replays its original observation after later commits. Several stages can
share an SSTable, so adding their counts overstates coverage. This receipt
does not measure live index lag, source offsets or background compaction.
The range export checks the selected base for every stage. Use single-stage
export to inspect individual index receipts.

For Python, install the Arrow extra. Use an authenticated `Client` with the
Worker Flight credentials. The following example accepts a Dataset definition
for the selected source and a writable binary draft from your application.

```python
from pangrova.dataset_history import (
    enroll_retained_history, export_history_stage_arrow_ipc,
    next_history_stage, retained_history_source,
)

source = retained_history_source(client, "orders_stream")
table = f"{source.catalog}.{source.schema}.{source.table}"
definition["source_snapshots"] = {table: str(source.base_snapshot_id)}
history = enroll_retained_history(
    client, source.catalog, source.schema, "orders_frozen", 1,
    source.original_commit_execution_id, definition, timeout=90,
)
candidate = export_history_stage_arrow_ipc(client, history, draft, timeout=90)
# Atomically commit the draft and candidate.checkpoint in your application.
# After that commit, discover the next stage of the same publication.
start = next_history_stage(client, history, candidate.checkpoint, timeout=90)
```

Stop when `start` is `None`. Otherwise pass `start=start` and a fresh draft
to the next export. On failure discard that draft and retain the input start.
To reopen the version later, reuse the original execution ID and definition
including the retention deadline. Rediscovering the stream may select a newer
commit.

Each publication selects one committed batch. Later ingestion cannot change
that selection. Ordinary snapshot reads and unpinned SQL scans do not grant
access to a retained event version.

### ALTER STREAM

**SUSPEND:**

```sql
ALTER STREAM clickstream_ingest SUSPEND;
```

**RESUME:**

```sql
ALTER STREAM clickstream_ingest RESUME;
```

Each tenant has capacity for 10 active streams in the bundled Coordinator.
A RUNNING or CREATING stream occupies one slot. Creating a new stream and
resuming a suspended or failed stream share the same atomic capacity check,
including commands accepted by different Coordinators. SUSPEND frees a slot;
a rejected RESUME leaves the previous stream definition and checkpoint intact.
An existing active stream can still be configured when capacity is full.

**SET properties:**

```sql
ALTER STREAM clickstream_ingest SET (
  'batch_size' = '500'
);
```

`batch_size` is an integer from 1 to 1,000 (default 1,000). It is the
maximum admitted exclusive offset width per source partition in one publication
cycle, not the number of visible source records or decoded rows. Compacted
ranges and control records can therefore contribute fewer rows. Both execution
roles use the same admitted interval; a smaller bound changes only later ranges,
not earlier committed receipts. CREATE and SET reject an invalid bound before
persisting the definition. The former `max_consecutive_failures` setting does
not implement an automatic failure policy and should not be configured.
A RUNNING stream restarts with a new ownership epoch when properties change. Each source batch has its own durable checkpoint; the former
`checkpoint.interval` example did not configure a timer. The Coordinator discovers `CdcFormatFactory` implementations through Java
`ServiceLoader`. The distribution provides `debezium-json`, `canal-json`, and
`maxwell-json`. SQL `FORMAT` matches the installed identifier exactly. An unknown
format fails before the stream is stored. A plugin registers its factory in
`META-INF/services/org.pangrova.streaming.api.format.CdcFormatFactory` and
declares its contract version through `apiVersion()`. The Coordinator requires
`CdcFormatFactory.API_VERSION` from every installed factory and checks identifiers
before constructing any decoder. A factory returns one thread-safe decoder
whose `formatId()` matches its identifier. Duplicate IDs, incompatible versions,
and mismatched decoder identifiers fail startup.

For schema-bearing Debezium JSON, source-declared primitive `float` and `double`
use the original binary floating-point domain (32-bit and 64-bit respectively).
Logical Decimal and schema-less JSON numbers retain their decimal values and
scale. Canal FlatMessage JDBC REAL and DOUBLE similarly restore the declared
32-bit and 64-bit source domains; JDBC FLOAT alone does not prove a binary
width and retains its exact decimal-text representation. Canal FlatMessage JDBC
BIT represents an unsigned integer, even for BIT(1); values above signed BIGINT
can be written exactly to DECIMAL(20,0). When appending to Iceberg or Paimon, a binary floating-point input to
`DECIMAL(p,s)` is accepted only when its exact value fits both the declared
precision and scale. For example, binary `0.5` fits `DECIMAL(10,2)`;
binary `0.1` does not. If rounding is intended, provide an explicitly
converted decimal value from the source. Distinct map keys must remain
distinct after destination conversion. A rejected value fails its staged
range without publishing the target or acknowledging its offsets.

DDL persists the requested state on the accepting coordinator. Only the elected
maintenance coordinator starts pipelines; it reconciles changes accepted by other
coordinators every five seconds. This interval is not a stop/publication guarantee
for a catalog commit already in progress. Use the full target name in `INTO` so
the stored catalog and schema identify the intended table.

### DROP STREAM

```sql
DROP STREAM IF EXISTS clickstream_ingest;
```

### SHOW STREAMS

```sql
SHOW STREAMS;
```

### DESCRIBE STREAM

```sql
DESCRIBE STREAM clickstream_ingest;
```

Both commands report tenant-visible stream identity, target table, source
format, lifecycle state and creation time. `DESCRIBE STREAM` also returns
`source_provider`, `updated_at`, `target_kind` and `event_worker_capacity`.
An empty result has the same columns. Provider settings, credentials and
runtime diagnostics stay private.

For a running `EVENT_TABLE` stream, `event_worker_capacity` samples the
maintenance leader's current CDC placement check for this tenant. The
observation reserves no resources. Placement is checked again at dispatch.

| Value | Meaning |
|---|---|
| `AVAILABLE` | At least one eligible CDC Worker can fit the event task memory grant. |
| `BACKPRESSURED` | No eligible Worker fits. The next maintenance visit checks capacity again. |
| `DISABLED` | The maintenance leader lacks Worker dispatch or the event I/O grants. |
| `UNOBSERVED` | This Coordinator cannot confirm local maintenance leadership and capacity. |
| `INACTIVE` | The event stream is outside the running state. |
| `NOT_APPLICABLE` | The target kind is `BUSINESS_ROWS`. |

Capacity does not establish publication success, index coverage or Kafka
progress. Java `catalogMetadata().describeStream(name, timeout)` and Python
`client.describe_stream(name)` expose the same fields through Flight.

---

## Dynamic Table

**MetaServer:** An accepted new declaration is pending its initial refresh.
For current SQL availability, see [Current execution status](#current-execution-status).
The refresh and scheduling examples below describe the materialization kernel contract,
not an end-to-end execution path on MetaServer. Every published
generation is immutable; refresh reserves a durable attempt, executes through
the Native execution path, and publishes through the kernel head. Names must be
unquoted `catalog.schema.table` identifiers. `CREATE ... WAREHOUSE` and
`CREATE ... WITH (...)` are rejected until a materialization policy exists.

A source table without a selected data snapshot is not eligible for Native
materialization in this cohort, even for FULL refresh. Dynamic Tables,
Continuous Queries and Materialized Views reject that source rather than omit
its selector and read an unrelated latest version after a first write. Ordinary
query-local selected empty reads still yield zero splits. Explicit empty-source
Native authority is a separate qualification gate.

### CREATE CONTINUOUS QUERY

```sql
CREATE CONTINUOUS QUERY catalog.schema.active_orders
REFRESH EVERY 'PT5M'
AS SELECT * FROM catalog.schema.orders WHERE status = 'ACTIVE';
```

A continuous query is created as a Dynamic Table whose target lag is the
`REFRESH EVERY` interval. On MetaServer this records a supported declaration;
it does not start the scheduler or publish a generation. In the kernel's full
refresh lifecycle, creation bootstraps a generation and the scheduler claims it when due. After a successful scheduled
refresh, the next deadline is its durable publication time plus the interval.
This is a scheduling target, not a guaranteed execution interval. The default
remains `FULL`. A single replay-safe current Iceberg projection/filter on an official
JDBC catalog with local HadoopFileIO can select the original retained FULL
path; its owner and release follow the same durable materialization lifecycle.
Other supported ordinary sources retain the existing FULL path. The first
cohort's independent Native scheduling qualification is required before a
production support claim. To require proven incremental refresh, specify
`REFRESH_MODE = INCREMENTAL`
after the interval and optionally pin `INCREMENTAL_STRATEGY = APPEND_ONLY` or
`PARTITION_REPLACE`. Both use the same eligibility and publication rules as a
Dynamic Table; unsupported changes fail rather than trigger a hidden full refresh.
`PT0S` is rejected. Manage the object using `ALTER DYNAMIC TABLE`, `DROP DYNAMIC TABLE`,
`DESCRIBE DYNAMIC TABLE` and `SHOW DYNAMIC TABLES`. Scheduling is interval-driven,
not watermark-driven; refreshed snapshots describe final state, not a CDC event log.
The CDC ingestion path does not infer a watermark from offsets, processing
time, or publication age. Event-time watermark scheduling is not enabled.
A private local qualification uses a complete source-incarnation inventory, explicit bounded lateness and
atomic committed offset/partition-time progress, but this does not establish a
public Kafka/Worker watermark contract. A successfully committed source range
alone never implies eligible event-time progress.


### CREATE DYNAMIC TABLE

`TARGET_LAG` is optional. On MetaServer, a positive lag alone leaves the
schedule suspended with no next due time. A successful
`ALTER DYNAMIC TABLE name SET TARGET_LAG = 'PT2M'` updates the objective
for the current object incarnation. The accepted lag must be a positive
whole number of milliseconds no greater than 365 days. The update preserves
the current generation and the suspended flag. It does not dispatch work.
The same limits apply to materialized views.

In the kernel scheduling contract,
omitting it creates a manual object: the kernel
persists a disabled schedule and only `REFRESH` (or
`ALTER ... REFRESH`) advances the published head. A positive lag such as
`'15 minutes'` creates a durable active schedule; `PT0S` is rejected because a
zero lag would mean "always running", which the scheduler does not offer.

`REFRESH_MODE` selects the refresh contract:

| Mode | Kernel mode | Behavior |
| --- | --- | --- |
| omitted, `SNAPSHOT`, or `FULL` | `FULL` | Every refresh recomputes the full definition. Creation bootstraps a full generation. |
| `AUTO` or `INCREMENTAL` | `INCREMENTAL` | Every refresh must apply a proven change set. The definition must be eligible and the source connector must prove a supported mode (append-only, partition replacement, or exact Iceberg aggregate affected-key / snapshot CDC). Creation bootstraps the base full generation. |
| `CDC` | `INCREMENTAL` | Pins the snapshot CDC strategy. Supported for the same qualifying single-source Iceberg grouping aggregate as `AFFECTED_KEY`; it is a snapshot change proof of final state, not an event stream. |

An incremental object never falls back to a full recomputation. If the
definition or connector cannot prove an incremental change set, creation and
refresh fail closed with `MATERIALIZATION_INCREMENTAL_UNSUPPORTED`; switch to
`REFRESH_MODE = FULL` to recompute fully.

A definition that reads another Dynamic Table or Materialized View is always
full-only. Each publication replaces the upstream physical table, so no change
proof can span the base generation and the newly pinned upstream table; such a
definition is rejected at creation when it requests `AUTO` or `INCREMENTAL`.

`INCREMENTAL_STRATEGY` pins how an incremental object applies changes:

| Value | Behavior |
| --- | --- |
| omitted or `AUTO` | The kernel selects the first registered strategy the planned definition supports, preferring partition replacement for partition-aligned sources, then append-only, affected-key and snapshot CDC. |
| `APPEND_ONLY` | Pins append-only merge. The definition must be a single-source projection/filter whose connector can prove an append-only change set. |
| `PARTITION_REPLACE` | Pins partition replacement. The source connector must expose identity partitions and the definition must project every partition column directly. A single-table grouping aggregate is accepted when every partition column is a grouping key. |
| `AFFECTED_KEY` | Pins affected-key recomputation. Requires a single-source directly grouped aggregate over an Iceberg table on an official JDBC catalog with local HadoopFileIO, required identifier fields declared by `PRIMARY KEY`, and bounded primitive source columns. The connector proves the exact changed key membership. |
| `CDC` | Pins snapshot CDC recomputation over the same qualified Iceberg grouping aggregate, comparing the exact retained snapshot interval and recomputing changed groups. `REFRESH_MODE = CDC` selects this strategy. |

`PARTITION_REPLACE` replaces only the partitions whose data or delete files
changed in the interval, including deletes and file rewrites that an append-only
proof cannot cover. It copies the unchanged base partitions and recomputes the
definition for changed partitions, so the definition must expose each
partition column as a directly derived output column. A partition column that
is projected through an expression, or an aggregate that does not group by a
partition column, makes the object ineligible at creation. When the column is
not exposed, pin `INCREMENTAL_STRATEGY = APPEND_ONLY` if the connector can
prove append-only intervals.

`INCREMENTAL_STRATEGY` is only valid with `REFRESH_MODE = AUTO` or
`INCREMENTAL`; a full-refresh object that carries a strategy is rejected at
planning time. A pinned strategy is never silently replaced by another one.

**With SNAPSHOT refresh mode (explicit full refresh):**

```sql
CREATE DYNAMIC TABLE prod.analytics.daily_revenue_summary
TARGET_LAG = 'PT15M'
REFRESH_MODE = SNAPSHOT
AS
SELECT
  CAST(order_date AS DATE) AS report_date,
  COUNT(*) AS order_count,
  SUM(amount) AS total_revenue,
  AVG(amount) AS avg_order_value
FROM prod.analytics.orders
WHERE status = 'completed'
GROUP BY CAST(order_date AS DATE);
```

**With AUTO refresh mode (append-only incremental):**

```sql
CREATE DYNAMIC TABLE prod.analytics.completed_orders
TARGET_LAG = 'PT10M'
REFRESH_MODE = AUTO
AS
SELECT order_id, user_id, amount
FROM prod.analytics.orders
WHERE status = 'completed';
```

**With a pinned incremental strategy:**

```sql
CREATE DYNAMIC TABLE prod.analytics.completed_orders
TARGET_LAG = 'PT10M'
REFRESH_MODE = INCREMENTAL
INCREMENTAL_STRATEGY = APPEND_ONLY
AS
SELECT order_id, user_id, amount
FROM prod.analytics.orders
WHERE status = 'completed';
```

`AUTO` proves append-only change sets for a single-source projection/filter
definition, partition replacement for a partition-aligned projection or
grouping aggregate, and affected-key or snapshot-CDC membership for a
single-source grouping aggregate over a qualified Iceberg table. Joins, unions,
windows, and connectors or source declarations without a matching proof are
rejected rather than silently recomputed.

**With snapshot CDC refresh mode:**

```sql
CREATE DYNAMIC TABLE prod.analytics.order_totals
TARGET_LAG = 'PT5M'
REFRESH_MODE = CDC
AS
SELECT customer_id, SUM(amount) AS total_amount
FROM prod.analytics.orders
GROUP BY customer_id;
```

`REFRESH_MODE = CDC` maps to `INCREMENTAL_CDC` and requires
`INCREMENTAL_STRATEGY = CDC` when a strategy is also written. The source table
must declare required identifier fields (for example
`PRIMARY KEY (order_id) NOT ENFORCED`), use supported primitive scalar
columns, and live on an official JDBC Iceberg catalog with local HadoopFileIO.
Each refresh compares the exact retained base and target snapshots, copies
unchanged groups from the base generation, and recomputes changed groups from
the target snapshot. The published table contains final-state aggregates, not
an ordered CDC event log.

### ALTER DYNAMIC TABLE

**SUSPEND:**

```sql
ALTER DYNAMIC TABLE prod.analytics.daily_revenue_summary SUSPEND;
```

**RESUME:**

```sql
ALTER DYNAMIC TABLE prod.analytics.daily_revenue_summary RESUME;
```

`SUSPEND` and `RESUME` operate on an active or suspended published
materialization. The object state, schedule, command receipt and change audit
commit atomically. Suspension revokes the schedule lease; an explicit
`REFRESH` is rejected until `RESUME` restores the `ACTIVE` state and the
schedule. The published generation stays readable while suspended. Replaying
an already completed command does not change a later pause or resumption.
A manual-only object has no active schedule to suspend and is left unchanged;
resuming it requires configuring a target lag. An unpublished or failed object
cannot be activated by these scheduling commands. Automatic schedule suspension
from refresh failures is separate from explicitly suspending the object.
The scheduler carries the original leased schedule, incarnation and head
revision to durable refresh reservation. A paused, superseded or expired
claim cannot start a new attempt, even after resumption. Completion only
updates the exact still-current lease; reclaiming the same due window
reuses its command identity. Each attempt durably records that original
command. Recovery publishes under it rather than issuing a new command;
an admitted command is not a completed result. Durable publication requires
the exact positive published attempt and generation receipt and uses the actual
publication instant rather than a later retry timestamp. The scheduler reports
refresh callback completion separately from durable settlement of the exact
claim. A `CLAIM_LOST` settlement is logged as a lost claim, not as schedule
success, failure backoff or deferral. In that case, inspect the published
receipt and current schedule record independently. This distinction is implemented;
independent distributed recovery qualification remains open.
Commands admitted to build a generation also retain the original requested
intent: canonical parsed definition and options, refresh trigger and exact
scheduled due, or requested refresh configuration. Reusing an admitted key
with a different intent is rejected without another build; a valid replay
does not rebind its request against the current source versions. A replacement
that specifies a target lag applies the schedule change in the same metadata
transaction as its original definition and admission, preserving suspension.
An unchanged refresh configuration or an existing `CREATE IF NOT EXISTS`
records a terminal no-work receipt for the exact existing generation. It does
not create an attempt or claim a new publication. Replaying that command
returns its original result even after a later head is published, without
reverting the current configuration. A mode change that requires rebuilding
publishes the new generation and the requested configuration in one fenced
head revision; recovery cannot leave a partially applied configuration.

**REFRESH (manual trigger):**

```sql
ALTER DYNAMIC TABLE prod.analytics.daily_revenue_summary REFRESH;
```

For a dynamic table pinned to `APPEND_ONLY` or `PARTITION_REPLACE`, a manual
refresh can return the existing generation without starting a new attempt.
This requires the current single source to match the published snapshot,
schema, and policy under the original definition and authorized context.
Retrying the same command returns its original generation. If exact
observation is unavailable or the source changed, the normal refresh path
runs. This shortcut does not apply to scheduled or full refreshes.

**SET TARGET_LAG:** A target is a positive ISO-8601 duration in whole milliseconds, up to 365 days.
Setting the same target leaves the deadline and current claim unchanged. Changing the target
invalidates a superseded scheduler claim, but does not publish a generation or resume a paused schedule.

```sql
ALTER DYNAMIC TABLE prod.analytics.daily_revenue_summary SET TARGET_LAG = 'PT30M';
```

**SET REFRESH_MODE (publishes the rebuild and new mode atomically):**

```sql
ALTER DYNAMIC TABLE prod.analytics.daily_revenue_summary SET REFRESH_MODE = INCREMENTAL;
```

Changing the mode rebuilds a full generation under the existing definition.
The new generation, mode, strategy and original command receipt become visible
in one fenced publication transaction. If the rebuild or publication fails, the
previous mode and published head remain in force. Recovery of the committed
attempt publishes both together, under the original command. A mode change
requires an active object; an unchanged configuration records a no-work
result for an existing readable publication.

**RENAME TO:**

```sql
ALTER DYNAMIC TABLE prod.analytics.daily_revenue_summary
RENAME TO prod.analytics.daily_revenue_summary_v2;
```

A rename moves the logical identity only: the incarnation, definition
revisions, published generations, dependencies, and durable schedule follow the
new name, and the published head stays readable throughout. Historical events
and command receipts keep the name they were recorded under. The rename is
rejected when the target name already exists, when the object is not active or
suspended, and while live materializations depend on it — their stored
definitions still spell the old name, so redefine or drop them first.

**REDEFINE AS (change underlying query):**

```sql
ALTER DYNAMIC TABLE prod.analytics.daily_revenue_summary REDEFINE AS
SELECT
  CAST(order_date AS DATE) AS report_date,
  status,
  COUNT(*) AS order_count,
  SUM(amount) AS total_revenue
FROM prod.analytics.orders
GROUP BY CAST(order_date AS DATE), status;
```

### DROP DYNAMIC TABLE

```sql
DROP DYNAMIC TABLE prod.analytics.daily_revenue_summary;
```

Without `CASCADE`, the statement fails while another live materialization
consumes the target. `DROP ... CASCADE` drops every transitive dependent first,
deepest dependent first, so no live definition ever references a dropped
object. Physical generations are retained until reader pins and GC allow
collection. Query scans hold reader leases until physical query drain. Incremental
refresh attempts independently pin their base generation. Renewal and release use
both the reader kind and its ID, even when a query and a refresh attempt share the
same UUID. GC checks unexpired query readers and every surviving refresh-attempt
reader before collecting a base generation. An expired refresh lease is not a
physical drain receipt. Ambiguous execution retains original source holds and
the base reader; ordinary automatic source-pin recovery does not release them
from elapsed time or logical terminal state. Unresolved crash leftovers may
therefore retain storage until the exact original acquisition/drain lifecycle
is qualified. Healthy synchronous release remains unchanged.

The dropped name keeps a durable tombstone, and creating the same
name again starts a new incarnation at definition revision 1 instead of
reusing the old identity; earlier generations stay collectable history.

### SHOW DYNAMIC TABLES

```sql
SHOW DYNAMIC TABLES;
```

### DESCRIBE DYNAMIC TABLE

```sql
DESCRIBE DYNAMIC TABLE prod.analytics.daily_revenue_summary;
```

---

## Materialized View

MetaServer records the tenant’s committed publication revision when it
grants a query execution. The revision is zero before the tenant’s first
publication. A retry of the same grant returns the original revision.
Materialization directory and history reads require an exact match and
current access to the requested objects. If a publication changes the
revision before a read, submit a new statement to obtain a fresh grant.
A missing revision cannot authorize a read.

On MetaServer, declaring a view records its protected definition. It does
not publish a generation or enable query rewrite. The dedicated manual
refresh path is described under [REFRESH MATERIALIZED VIEW](#refresh-materialized-view).
The lifecycle below describes the kernel contract. A materialized view is a kernel
object with the same durable guarantees as a dynamic table: reserved attempts,
immutable published generations, reader pins, and fenced GC. The difference is
the optimization contract, not the storage path: a published view is eligible
for transparent rewrite by the planner (see
[Query Optimization](../architecture/query-optimization.md)).

Names must be unquoted `catalog.schema.table` identifiers.

### CREATE MATERIALIZED VIEW

```sql
CREATE MATERIALIZED VIEW prod.analytics.daily_revenue_mv
TARGET_LAG = 'PT30M'
REFRESH_MODE = SNAPSHOT
AS
SELECT
  CAST(order_date AS DATE) AS report_date,
  COUNT(*) AS order_count,
  SUM(amount) AS total_revenue
FROM prod.analytics.orders
WHERE status = 'completed'
GROUP BY CAST(order_date AS DATE);
```

In the full refresh lifecycle, `CREATE` publishes the first generation; on
MetaServer it records the supported declaration only. `TARGET_LAG`, `REFRESH_MODE`, and
`INCREMENTAL_STRATEGY` follow the dynamic-table contract: omitting `TARGET_LAG`
means manual refresh, `SNAPSHOT`/`FULL` recomputes the full definition,
`AUTO`/`INCREMENTAL` requires a proven incremental change set and fails closed
otherwise, and `CDC` is rejected.

**Atomic replacement:**

```sql
CREATE OR REPLACE MATERIALIZED VIEW prod.analytics.daily_revenue_mv
AS SELECT ...;

CREATE MATERIALIZED VIEW IF NOT EXISTS prod.analytics.daily_revenue_mv
AS SELECT ...;
```

MetaServer rejects `OR REPLACE` with `MATERIALIZATION-0007`. In the full
replacement lifecycle, `OR REPLACE` stores a new definition revision and forces
a full refresh. The previous published generation stays readable until the replacement
publishes, so a failed replacement never exposes partial data; retrying the same
command resumes the pending publication. A replacement reserved while
the object is suspended keeps the new published generation suspended; only an
explicit `RESUME` changes the pause. Any intervening object revision change
invalidates that attempt's publication rather than rebasing it on a newer head.
Supplying `TARGET_LAG` also updates the schedule, while omitting it keeps the
existing schedule. `IF NOT EXISTS` returns
the existing published object unchanged. The two modifiers are mutually
exclusive, and `OR REPLACE` requires an existing active or suspended object of
the same kind.

### ALTER MATERIALIZED VIEW

```sql
ALTER MATERIALIZED VIEW prod.analytics.daily_revenue_mv SUSPEND;
ALTER MATERIALIZED VIEW prod.analytics.daily_revenue_mv RESUME;
ALTER MATERIALIZED VIEW prod.analytics.daily_revenue_mv REFRESH;
ALTER MATERIALIZED VIEW prod.analytics.daily_revenue_mv SET TARGET_LAG = 'PT10M';
ALTER MATERIALIZED VIEW prod.analytics.daily_revenue_mv SET REFRESH_MODE = INCREMENTAL;
ALTER MATERIALIZED VIEW prod.analytics.daily_revenue_mv
  RENAME TO prod.analytics.daily_revenue_mv_v2;
```

`SET REFRESH_MODE` and `RENAME TO` follow the dynamic-table semantics: the mode
change publishes a forced full generation before the new configuration is
committed, and a rename preserves definitions, generations, and the schedule
while rejecting live dependents. `SUSPEND` and `RESUME` also follow the
dynamic-table contract: a suspended view keeps serving its published head to
direct SQL readers but rejects explicit refreshes until resumed. A suspended
view is not eligible for transparent optimizer substitution.

Apart from `CREATE OR REPLACE`, `ALTER` manages scheduling and refresh only; it
never changes the stored definition. A definition change requires `CREATE OR
REPLACE`, which records a new revision and publishes it atomically.

### REFRESH MATERIALIZED VIEW

```sql
REFRESH MATERIALIZED VIEW prod.analytics.daily_revenue_mv;
```

On a MetaServer QUERY host with a managed writer, use either
`REFRESH MATERIALIZED VIEW name` or `ALTER MATERIALIZED VIEW name REFRESH`
for a manual full refresh. For a dynamic table use
`ALTER DYNAMIC TABLE name REFRESH`. Select full or snapshot refresh mode.
The declaration resolves unqualified source names using that session’s
catalog and schema. Later refreshes check the original fully qualified
name, catalog incarnation and table UUID even if the caller changes defaults.

The supported input is an unfiltered identity projection over one managed
Iceberg table in the same catalog, with a single eligible Parquet split.
Use the original authenticated SQL session owner and groups. The host
checks the source identity, permissions and current definition before
reserving private metadata for the Worker. A suspended view cannot refresh.

The reserved table is private to that execution. It cannot be listed or
queried directly. Only a successful native commit publishes the generation.
Check the generation and publication time with `SHOW MATERIALIZATIONS`.
A host without a managed writer returns `MATERIALIZATION-0007`.

### DROP MATERIALIZED VIEW

```sql
DROP MATERIALIZED VIEW prod.analytics.daily_revenue_mv;
DROP MATERIALIZED VIEW prod.analytics.daily_revenue_mv CASCADE;
DROP MATERIALIZED VIEW IF EXISTS prod.analytics.daily_revenue_mv;
```

`CASCADE` has the same dependency-aware semantics as for dynamic tables.
`IF EXISTS` makes a missing target a successful no-op.

### SHOW MATERIALIZED VIEWS

```sql
SHOW MATERIALIZED VIEWS;
SHOW MATERIALIZED VIEWS LIKE 'prod.analytics.daily_%';
```

`LIKE` matches the full object name with SQL wildcards: `%` matches any
sequence of characters and `_` matches exactly one character.

### DESCRIBE MATERIALIZED VIEW

```sql
DESCRIBE MATERIALIZED VIEW prod.analytics.daily_revenue_mv;
```

---

## Materialization Observability

Use `SHOW MATERIALIZATIONS` to inspect visible declarations. A row can exist
before the first publication; it does not establish that a refresh ran.
A successful empty status result is different from a failed history request.

Use `SHOW MATERIALIZATION REFRESH HISTORY` to inspect up to 1,000 visible
attempts in the current tenant. The optional `FOR` clause selects one current
declaration. Recreating an object with the same name gives it a separate
history. The result is ordered by creation time, newest first, then by attempt
ID in descending byte order.

A manual full refresh enters `BUILDING` when MetaServer records the candidate.
This status alone cannot establish that a Worker is still running. Once the
native commit publishes a generation, the same attempt becomes `PUBLISHED`
and its `attempt_id` identifies that generation. A newer publication preserves
earlier attempts. A declaration without attempts returns zero rows.

When a newer generation supersedes a published one, MetaServer records a
`DEFER` decision in state `PENDING` for the predecessor in the same commit.
`SHOW MATERIALIZATION GC HISTORY` lists up to 1,000 of these decisions, newest
first, for current visible declarations. Dropping the object archives its
final generation for retention review. A new declaration cannot read the
old decisions by reusing the name.

After at least 24 hours, the maintenance leader can request removal of
private Iceberg metadata on S3. MetaServer checks the original writer's
terminal record, reader and source holds, dependencies and exact object
versions. `COLLECT` with `PENDING` means that at least one removal still
needs confirmation. `COLLECT` with `APPLIED` confirms absence of both
metadata versions. Data files and shared artifacts remain retained.
Use `SHOW MATERIALIZATION DEPENDENCIES` to inspect the visible dependency
edges for the current declarations.

```sql
SHOW MATERIALIZATIONS;
SHOW MATERIALIZATION REFRESH HISTORY;
SHOW MATERIALIZATION REFRESH HISTORY FOR prod.analytics.daily_revenue_mv;
SHOW MATERIALIZATION DEPENDENCIES;
SHOW MATERIALIZATION DEPENDENCIES FOR prod.analytics.daily_revenue_mv;
SHOW MATERIALIZATION GC HISTORY;
SHOW MATERIALIZATION GC HISTORY FOR prod.analytics.daily_revenue_mv;
```

| Statement | Columns |
| --- | --- |
| `SHOW MATERIALIZATIONS` | Materialization status columns (below), with `name` |
| `SHOW MATERIALIZATION REFRESH HISTORY` | `attempt_id`, `object`, `refresh_kind`, `trigger`, `state`, `error_code`, `definition_revision`, `requesting`, `definer`, `created_at`, `updated_at` |
| `SHOW MATERIALIZATION DEPENDENCIES` | `downstream`, `downstream_definition_revision`, `upstream`, `kind` |
| `SHOW MATERIALIZATION GC HISTORY` | `object`, `generation`, `decision`, `state`, `evidence`, `created_at`, `updated_at` |

### Materialization status

`SHOW DYNAMIC TABLES`, `DESCRIBE DYNAMIC TABLE`, `SHOW MATERIALIZED VIEWS`,
`DESCRIBE MATERIALIZED VIEW`, and `SHOW MATERIALIZATIONS` share one status
projection from one fresh metadata snapshot. The logical name column is
`dt_name`, `mv_name`, or `name`, respectively. The kind-specific commands
show only readable publications; `SHOW MATERIALIZATIONS` also shows objects
without one. A suspended object remains readable when its previous publication
is valid. On MetaServer, an authenticated declaration can appear in
`SHOW MATERIALIZATIONS` before its first publication. A target lag without
an admitted schedule remains suspended and has no next due time. After
publication, the status shows the verified generation and the publication
time. A manual publication does not set the last scheduled success time.

| Group | Fields |
| --- | --- |
| Current definition | `tenant_id`, `kind`, `state`, `object_revision`, `definition_revision`, `definer`, `security_mode`, `created_at`, `updated_at` |
| Requested configuration | `requested_refresh_mode`, `requested_incremental_strategy` |
| Reserved execution | `active_attempt_id`, `active_attempt_state`, `active_attempt_trigger`, `effective_refresh_kind`, `active_attempt_definition_revision`, `active_attempt_base_object_revision`, `active_attempt_matches_current_revision` |
| Published generation | `published_generation`, `published_definition_revision`, `published_refresh_kind`, `published_table`, `published_at`, `published_readable` |
| Source observation | `source_freshness`, `source_observed_at` |
| Schedule | `schedule_state`, `schedule_version`, `target_lag`, `next_due_at`, `last_success_at`, `consecutive_failures` |

The requested mode is the canonical configured `FULL` or `INCREMENTAL`.
`AUTO` in the incremental strategy column means a strategy is not pinned;
for `FULL` that column is null. The effective refresh kind is the strategy
actually reserved by an unsettled attempt, not a prediction. A false
`active_attempt_matches_current_revision` means the reserved decision is
stale; it cannot publish against the newer object revision. When no unsettled
attempt exists, its fields are null. The published refresh kind and definition
revision describe only the committed generation currently referenced by the
head. The first or repair refresh can be `FULL` while the requested mode
is `INCREMENTAL`. The publication timestamp and schedule deadline do not
by themselves establish that source snapshots are current. Schedule
`last_success_at` records the last successfully settled scheduled publication;
`published_at` records the current generation's publication, which can also
come from creation or a manual refresh.

Listings do not open every source: they report `NOT_OBSERVED` with a null
observation time. MetaServer uses this same projection for `DESCRIBE`: it
does not sample the source. With source observation implemented, an explicit
`DESCRIBE DYNAMIC TABLE` or
`DESCRIBE MATERIALIZED VIEW` can report `CURRENT` (the original exact
published source is still the current selected source) or `CHANGED` (a
different exact current source was observed with the same definition, schema
and policy). The timestamp records the source observation, not publication
age. This is evidence at the observed instant, not a promise about a later
query or a measurement of event-time lag.

The observation is intentionally bounded to one complete current source with
connector-verified physical identity, the authenticated original definer,
current source metadata permission, and the same durable definition context.
The original publication must still be the head when the result is returned.
Readers of the output alone, numeric-only or historical selectors, empty or
multiple sources, an expired prior snapshot, missing source identity, or
changed schema/policy/context report `UNKNOWN`, not a guessed freshness
value. This status does not enable a new incremental execution strategy or
relax the existing Native execution gates.


The read-model contract requires materialization authorization. Listings show
objects the current principal can read. A dependency is visible only when the
principal can read both endpoints. A scoped request checks access to the named
object before reading its history. MetaServer selects attempts against the same
authorized declarations, catalog identities and source permissions used by
the directory read. An expired observation or authorization change fails
the request.

## Downstream Refresh

Dependencies are recorded from each definition. When a refresh publishes a new
generation, every dependent with an active, unleased schedule has its
`next_due_at` advanced to the publication instant inside the same metadata
transaction. The scheduler still claims that dependent under its own lease, so
downstream execution never happens inside the upstream transaction and a slow
dependent cannot extend the upstream commit. A manual dependent schedule is not
advanced; refresh it explicitly.
