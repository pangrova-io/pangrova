---
title: "Streaming & CDC"
description: "Current CDC wiring and incomplete streaming and refresh lifecycles"
sidebar_label: "Streaming & CDC"
---

# Streaming & CDC

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

> **Current CDC boundary.** The MetaServer QUERY path supports stream definitions
> and consumer leases. Maintenance can enroll a physical source and its initial
> positions. A guarded Iceberg proposal can record CDC progress in the same
> MetaServer commit as the catalog head and original write receipt. The
> maintenance scheduler dispatches one range at a time to a Worker for an
> append-only managed Iceberg table with a published snapshot. Automatic
> resolution of interrupted writes still requires production qualification.
> Sections 2.4–2.5 describe the execution and recovery paths. See
> [distributed writes](./distributed-writes.md#worker-cdc-publication-and-recovery)
> for the remaining process-level acceptance criteria.

> **Summary.** CDC ingestion, incremental queries, streaming writes, and watermark tracking.

> **Code ownership.** `pangrova-streaming` owns
> `api.{aggregation,cdc,checkpoint,commit,source,watermark}` and `core.*`
> (including `store/memory` and `coordinator`). CDC format and writer providers
> live under `org.pangrova.streaming.{format,writer}`.
> MetaServer owns stream definitions, consumer registrations, lease renewal,
> physical source enrollment, committed progress and per-checkpoint commit history.

A successful CDC publication assigns a strictly increasing ordinal within its
checkpoint. The same atomic operation writes the original CDC transcript, a
reverse lookup by execution ID and the updated partition vector. A read pins
the definition epoch, checkpoint and latest applied progress revision across
pages. Each page returns at most six receipts in descending order. The reader
reconstructs the requested closed interval in commit order and rejects gaps,
a changed source identity or more than 64 batches. A control-only commit
advances offsets while preserving the preceding event fingerprint. A reader
must verify trailing controls and the active table identity before returning
an event head. An Iceberg commit carries no event-table publication proof.
Enrollment by execution ID first authorizes the selected source projection.
An exact execution lookup then resolves the original checkpoint, checks its
active stream owner, tenant and current table identity, and returns only the
event receipt for that execution. Interval reads reuse the verified projections
from those pages within one authorized selection. Each selection discards the
previous receipts, including on failure.
An acknowledgement can arrive after another owner has advanced the stream.
MetaServer reads the original receipt under the current checkpoint and epoch.
The Coordinator checks contiguous ranges back from the selected progress revision.
A match returns the current offset vector without writing the older offsets.
An unknown fingerprint, changed target UUID or incomplete history stops the operation.

Each event batch binds its terminal digest to that Worker's seal, the exact
commit fingerprint and its stage receipts. Across pages the reader checks the
enrolled physical source, contiguous ranges, the previous data event and the
direction of base version changes. A retained v2 interval can precede a v3
interval. Reusing one batch's terminal digest for another batch is invalid.

Snapshot verification checks both directions of the execution index, every
predecessor and the current tip. A progress row alone cannot restore history.

Both Coordinator and Worker composition roots install the Kafka source and builtin
Canal, Debezium, and Maxwell JSON decoders as runtime SPI providers. When CDC is
configured for that role, startup discovers their factories through the same
streaming registries; role compilation
uses the streaming contracts and pipeline, not concrete source or format classes.
This packaging boundary does not add a format or qualify a new ingestion path.

A maintenance Coordinator with streaming enabled and protected source-frame
storage discovers running definitions through MetaServer. Each page visits
at most eight checkpoint IDs in its assigned source generation. A stream enters
or leaves the running index atomically with its DDL change. If a provider
uses up the page deadline, the next visit resumes after the last attempted
checkpoint. New leadership starts a fresh scan. The server checks
the elected process, original term, catalog visibility and creator's current
INSERT privilege. A discovery page grants no authority to execute a task.
Exact reads return the protected definition reference and the source selection
in the same read view. Listings omit partition details.

The provider must identify the physical source and all partitions. Each initial
position records its origin, observed bounds and next offset. The selection
supports up to 128 partitions and a 48 KiB encoded enrollment. A repeated source
observation cannot reset a partition or rebind its identity after topic
replacement. Missing history, invalid positions or a changed term prevent
enrollment. An explicit watermark policy requires an all-zero initial vector
and fixed membership. A committed offset and a watermark cannot be inferred
from discovery, an idle partition or a successful provider read.
The local watermark projection is scoped to the tenant, creator, stream
checkpoint and epoch, definition, policy and stable table UUID. Two
same-named tables cannot suppress each other's progress. A new maintenance
term discards the local projection and page cursor, then reads them from Meta.

For this path declare `cdc.write.privileges` as `INSERT`. The scheduler
rechecks the stream creator, tenant, catalog incarnation, Iceberg table UUID
and current head before requesting the execution. It selects the next pending
partition after the last published range, using the committed checkpoint
to recover the rotation. The selected Worker verifies the signed task and
obtains its own exact Iceberg metadata from MetaServer. Only the original
task may open the append sink. A fully traversed range with no data rows
requires a typed zero-row receipt. A range with data requires the exact
object version and one append receipt. An active, unmeasured quality rule
prevents publication.

Each scheduled window uses a tenant execution slot. Its identity binds the
checkpoint, stream epoch, partition and next offset. Choosing a different
upper bound or taking over leadership cannot create a second execution for
the same starting position. The signed CDC approval binds one Worker task
to that interval. MetaServer rechecks the current maintenance term, creator
permissions, definition digest and physical offset before granting access
and again at publication. Once a checkpoint records a table UUID, the
scheduler and Worker reject a different UUID even if the name matches.
After a lost terminal response the Coordinator reads back the original
event and receipt before it can release the execution slot.
If that lookup is also unavailable, each discovery cycle checks at most one
pending terminal against its original query, event ID, time, acceptance and
audit evidence. It checks the execution owner before and after the lookup.
Only the same grant or its renewal can be released. The execution store
resolves a lost release response. A new process relies on durable Meta
evidence and cannot infer successful completion from an advanced offset.

The write journal retains the joined Worker receipt together with its
original source transcript. If publication is uncertain, the Coordinator
must resolve that execution and commit fingerprint before acknowledging
progress. A later Worker must not publish an overlapping range.

A guarded Iceberg commit binds the original write fingerprint to the stream
epoch, current maintenance term, physical source, contiguous ranges and
per-range decoding evidence. The version 9 transcript is limited to 128 ranges
and 48 KiB. The state machine checks the original journal, table identity,
stream creator, checkpoint and current maintenance holder before it publishes
the catalog head, receipt and progress in one atomic batch. That same read
also checks the signed Iceberg parent, the complete column roster, masks,
row filters and current PII tags. Adding a PII tag after dispatch blocks
the append even if the table head and ACL revision stay unchanged. A gap,
overlap, changed identity or stale term rejects the publication. Reading
an accepted receipt again cannot advance offsets.

The exact stream read returns the enrollment and committed positions from one
read view. Discovery uses the committed position where present and the initial
position for a newly enrolled partition. It refuses to skip past a retention
gap. A watermark needs a maximum event time for every enrolled partition.
The frontier is the minimum of those maxima minus the configured bound.
Missing timestamps, evidence inconsistent with the enrolled policy or an
event earlier than the published frontier block further advancement. A
blocked record can retain a historical frontier. It cannot certify freshness.

Within one bounded read, Worker and coordinator ingestion accept sparse offsets
and interleaved partitions, not reordered deliveries within a partition.
A repeated or descending offset aborts staging without a successful range
receipt or source acknowledgement. A new attempt starts at its own exact seek.

Bounded range ingestion now decodes the complete source record, including every
row in a multi-row Canal message, before acknowledging that record's offset.
Canal and Maxwell UPDATE restore the full original row from the full after
image and explicit changed old fields. Missing or mismatched images, malformed
rows and unsupported schema controls fail the whole record. A keyed Debezium
null-value tombstone is an explicit zero-row control, not a DELETE row event.

A staged range records consumed source-record count, decoded data-row count,
explicit control count, missing event-time count and observed minimum/maximum
actual source timestamps. Debezium uses source event time, not the outer
connector processing timestamp; Canal uses binlog execution time rather than
message-build time; Maxwell uses its declared source event timestamp. Missing
or unsupported timestamps are absent, not synthesized from the epoch,
broker position, or processing clock. Snapshot data reads do not establish
historical change event time. A staging result is not an accepted commit.
The MAINTENANCE role binds its complete staged range evidence to the original
write intent. The same canonical connector identity carries the exact source
range membership, source format, cardinalities and event-time extrema through
publication and recovery. The journal and its compact receipt preserve this
evidence atomically, including after the redo files are retired.
Offset advancement requires an exact committed receipt, the current checkpoint
identity and a contiguous set of ranges starting at the stored next offsets.
Recovery must retain the complete vector. Replaying an old receipt cannot rewind
progress or skip a missing earlier interval. Dropping a definition removes its
running index and retires the definition. Recreating the name allocates a new
checkpoint ID. There is no standalone offset setter or reset operation.

Successful CDC Worker-JVM terminal receipts carry staged source observations
for the admitted ranges, as described below; absent or unqualified evidence
remains unknown. An accepted range alone is not a partition-complete watermark.
A private qualified policy enrolls a checkpoint with its complete original zero-position
vector, no prior admitted receipt, and an explicit finite lateness bound. Its
provider-attested physical source incarnation and complete partition membership
must match the original checkpoint. The original typed policy
observation is retained with the write receipt only after matching source
re-observation around staging. Exact accepted offsets and per-partition
event-time progress must advance atomically. The
exclusive frontier is the minimum of every partition's observed maximum
source time minus the configured bound. A partition without any known data
time cannot be inferred idle for this purpose. Missing time, late data,
unqualified Worker receipts, changed same-source membership or unproved
coverage block policy eligibility without discarding valid accepted data or
rewinding offsets. A changed physical incarnation rejects a new data admission
and cannot acknowledge that source through the original checkpoint. A blocked policy preserves its historical frontier
but does not publish it as new eligible progress. Public enrollment and watermark scheduling remain unavailable.

The ordinary Kafka reader observes the configured cluster ID and nonzero
topic UUID with the actual data consumer and Admin. The consumer's official
cluster metadata callback must agree with Admin around the observation, and
complete partition membership and beginning/end offsets must be observed.
The current checkpoint freezes this identity and the original complete
initial positions in one MetaServer enrollment command. Historical unknown
progress cannot be reassociated, even when numeric offsets coincide.
A changed or unavailable physical identity fails new admission. The Worker
receives the original typed source identity and verifies it with its own actual
data reader before and after staging; the Coordinator reobserves the original
source and admitted bounds before journaling. Journal and compact receipt
preserve the actual identity, and acknowledgement checks the exact original
checkpoint. Same-source partition growth may leave the original bounded
admission valid while withholding complete watermark evidence.

A successful CDC Worker-JVM terminal report carries the actual fully staged
source observations for every originally issued range: the observed provider
and physical incarnation, actual converter format, consumed/control/decoded
and missing-time counts, and exact source-time extrema if present. The
Coordinator validates the complete canonical receipt against the original
issued task (including its physical Worker attempt) before journaling the
existing event-time evidence and reobserved source bounds. Inconsistent or
missing evidence cannot publish a new batch. Actual missing event time is
represented explicitly, not substituted by processing or broker time. Control-
only ranges retain their positive typed empty connector fragments; the original
compact execution-drain receipt retains exit evidence only. The existing
private watermark policy can consume these observations in the same accepted
offset transaction. This does not register a public policy or schedule
materialization using its frontier. The independent process qualification
for Worker execution, external publication and lost acknowledgement recovery
remains open on the MetaServer path. A positive identity observation brackets
a bounded operation. It does not provide atomicity between Kafka and object
storage.

For retained Lance event history, the MetaServer reader requires an event head
at the current table name, UUID and catalog revision. An initialized event base
(version 2) contains a prepared manifest and its original transaction with zero
rows. A merged S3 base (version 3) also requires one exact data object. A blob
extent pack or an imported table alone cannot establish an event base. These
read constraints do not enable live event initialization or publication.

A realtime fragment requires its original sealed CDC task, open external-write
window, current Worker and matching maintenance term. The private file exchange
reserves distinct fragments under each seal and charges their aggregate size
against the original Worker grant. Only the direct response to a newly committed
START can authorize a PUT. After a lost response the caller can resolve the
original receipt and inspect the slot, but cannot send another PUT. The original
actor can retain an exact, late provider ACK after execution expiry. An ACK
does not establish independent readback, a terminal event or offset progress.

## 0. Product Positioning

The Pangrova streaming module is a **declarative incremental data transformation** engine.
Stream task registration depends on the streaming role. Incremental continuous-query
refresh and watermark-gated materialization remain open.
Dynamic-table, continuous-query, and materialized-view DDL, refresh, scheduling,
recovery, and GC are served by the unified materialization kernel when durable
metadata publication is configured: refreshes claim a durable lease, execute Native
CTAS, and publish an immutable generation through CAS; a restart reconciles reserved
attempts from the write-commit journal, and GC is fenced by reader pins.
`CREATE CONTINUOUS QUERY ... REFRESH EVERY <interval>` creates a dynamic table whose
target lag is the declared interval; refresh is interval-driven and full, not
watermark-gated. That lifecycle does not establish exactly-once CDC output or
incremental continuous-query materialization.

**Reading scope:** the diagrams, SQL/API examples, SPI sketches, and connector writer
sketches below describe design or component contracts unless explicitly identified
as current bootstrap behavior. They do not establish a working distributed ingestion,
refresh, maintenance, or recovery lifecycle.

**It is NOT a general-purpose stream processing engine.**

Pangrova does not compete with Apache Flink, Spark Structured Streaming, or Kafka Streams.
Those systems provide arbitrary stateful stream processing with complex event processing,
windowed joins, and user-defined operators. Pangrova's streaming module has a narrower,
more focused scope: keeping lake tables fresh via incremental data ingestion.

### Scope Definition

#### What Pangrova Streaming IS

| Capability | Description |
|---|---|
| CDC Ingestion | The maintenance leader selects a bounded Kafka range. A Worker appends it to managed Iceberg. MetaServer publishes the catalog head and stream offsets together. |
| Incremental ETL | Component/design scope; arbitrary transformation execution is not established |
| Materialized View Refresh | Served by the unified materialization kernel alongside dynamic tables: durable schedule, reserved attempts, Native execution, immutable publication |
| Table Maintenance | Leader-gated maintenance and standalone SQL use the configured maintenance services. See [maintenance SQL](../sql-reference/maintenance.md) |
| Watermark Tracking | Tracking components; does not establish a functioning refresh lifecycle |

#### What Pangrova Streaming is NOT

| Anti-Pattern | Use Instead |
|---|---|
| Arbitrary stateful stream processing | Apache Flink |
| Complex event processing (CEP) | Apache Flink CEP |
| Windowed stream joins | Apache Flink / Spark Structured Streaming |
| User-defined stream operators | Apache Flink / Kafka Streams |
| Exactly-once barrier-based checkpointing | Apache Flink (Chandy-Lamport) |
| Backpressure-driven DAG execution | Apache Flink / Akka Streams |
| Stream-table duality with changelog topics | Kafka Streams / ksqlDB |

### Architecture Principles

1. **Declarative Over Imperative** — Users declare WHAT they want (a table that stays fresh from a CDC source), not HOW to process streams.
2. **Table-Centric, Not Stream-Centric** — The primary abstraction is the table, not the stream. Streams are an implementation detail for keeping tables fresh.
3. **At-Least-Once with Idempotent Writes** — Duplicates eliminated through primary key deduplication at the storage layer (Iceberg equality deletes, Paimon LSM merge).
4. **Batch-Oriented Internals** — CDC processing uses mini-batch semantics (poll N records, write batch, commit offsets).

### Comparison with Stream Processing Engines

| Dimension | Pangrova Streaming | Apache Flink | Spark Structured Streaming |
|---|---|---|---|
| Primary abstraction | Table (kept fresh) | DataStream / Table | DataFrame (micro-batch) |
| Processing model | Mini-batch CDC ingest | Record-at-a-time | Micro-batch |
| State management | Offset + watermark only | Arbitrary keyed state | Arbitrary state |
| Delivery guarantee | No qualified exactly-once/effectively-once guarantee | Depends on source/sink and checkpoint configuration | Depends on source/sink and checkpoint configuration |
| Windowing | Refresh interval only | TUMBLE/HOP/SESSION/CUMULATE | Window operations |
| Joins | Not supported in stream | Stream-stream, stream-table | Stream-stream, stream-static |
| User operators | No (declarative only) | Yes (ProcessFunction) | Yes (mapGroupsWithState) |
| Deployment | Embedded in coordinator | Standalone cluster | Spark cluster |

### Migration Notes (v0.2.0)

| Old Name | New Name | Rationale |
|---|---|---|
| Former `StreamSourceReader` | `CdcSourceReader` | Clarifies this reads CDC events, not arbitrary streams |
| StreamWriteSink (old name) | `CdcWriteSink` | Clarifies this writes CDC data, not arbitrary stream output |
| StreamWriteResult (old name) | `CdcWriteResult` | Consistent with CdcWriteSink |
| Former `StreamingWriter` | Former `IncrementalWriter` (both retired) | Clarifies incremental batch buffering, not stream processing |
| Former `StreamingWriterConfig` | Former `IncrementalWriterConfig` (both retired) | Consistent with IncrementalWriter |

Removed APIs: CheckpointCoordinator and the streaming-local CheckpointStore —
Flink-style barrier checkpointing is not needed for CDC offset-based recovery.

## 1. Unified Batch-Streaming Architecture Overview

![Streaming and CDC pipeline with COMBINED Worker staging and MAINTENANCE local staging](../../website/static/img/diagrams/streaming-pipeline.svg)

---

## 2. CDC Data Ingestion

### Stream definitions in MetaServer

The QUERY Coordinator registers stream DDL when streaming is enabled. The SQL
session supplies the authenticated tenant, principal and original execution.
The server checks current target INSERT access, name ownership, checkpoint
identity and the previous epoch in the same applied view. A fresh creation
derives its checkpoint identity from the accepted query. Suspension and
resumption advance the epoch without rewriting the definition. A drop retires
the exact previous reference and removes its current name in one transaction.

Creating or changing a definition requires an enrolled definition provider,
a protected source frame route and policy purpose bit 128. Purpose bit 16 alone
does not admit stream definitions. The provider writes at most 1 MiB under
`streams/definitions/` after the original START receipt. Only the exact verified
object version can become current. A missing version fails the read. MetaServer
stores the identity, state, epoch and reference. Each tenant has at most 64
current names. A listing reads one bounded tenant prefix and returns only
definitions still visible to their creators.

A managed Lance table declared with `'cdc.target.kind'='EVENT_TABLE'` requires
the ordered columns and nullability in `RealtimeCdcEventSchema` and
`PRIMARY KEY (event_id)`. The Coordinator checks CREATE permission on the
schema and reserves the table identity in MetaServer. An enrolled Worker
prepares the empty Lance transaction (v1). A different Worker opens the exact
v1 receipts to initialize MemWAL (v2). Each version writes the transaction
before its manifest using conditional creation in the qualified S3 warehouse.
MetaServer records each permission before the write and checks the exact
provider version and digest. An observer independent of the v2 producer must
reopen both objects before MetaServer can publish the event head. An unknown
response requires resolution by original operation ID. Replaying an issued
permission cannot authorize a second write.

Retained event history requires a streaming query role, a dataset service
and the original commit journal. The caller must own the
stream and retain INSERT on its target. The Coordinator reads the protected
definition by name and verifies its exact version and digest. Only an
`EVENT_TABLE` stream can supply this history. The history reader also checks
SELECT and unrestricted metadata access on the destination before and after
reading the original committed interval. A changed authorization revision,
stream epoch, checkpoint, target or definition prevents disclosure. Offset
progress alone cannot establish an event batch.

For a multi-fragment commit, each history page verifies the complete
publication digest in template order. The read cursor names a stage digest
from that commit. Results follow ascending stage digest order, excluding the
cursor. A missing cursor member or duplicate stage digest fails the read.
The merge command checks the full original commit even when a read returned
just one fragment.

A retained Dataset compiles against the Lance declaration at its pinned
version. A new enrollment selects the current initialized v2 or merged v3
head. A v3 selection requires the adopted merge receipt and its exact data,
transaction and manifest versions. The declared snapshot must match this
selection. An existing v2 hold continues to select the original initialization
after a merge.
The Coordinator verifies the admitted query, source, permission revision
and exact manifest before and after compilation. The declaration has no
physical scan owner, estimated event count or invented field IDs. Only the
original query can use it, and the column set comes from the authorized
declaration. An ordinary SELECT cannot consume this approval. Execution
still needs the separately frozen event stage and its retained membership.

The first retained-base merge on S3 accepts an empty v2 base and one
nonempty committed fragment. It binds the original dataset pin, checkpoint,
commit ordinal and fingerprint to the same table UUID. The caller needs the
published dataset manifest and ALTER on the source in addition to the
history permissions. A newer nonempty commit or a different physical
source prevents the merge from advancing.

MetaServer records separate permissions and receipts for preparation,
the data object, the transaction and the manifest. A second Worker must
observe the exact objects before the producer retires its preparation.
MetaServer publishes v3 and its terminal receipt in one Raft transition.
A lost response permits lookup of the original step only. A retained v2
reader still opens v2. Reading a later stage against v3 requires its own
matching pin and a commit staged against that version.

Before observing the first fragment, the registered Worker confirms the SHA-256
of its complete observation command over the private mTLS endpoint
`POST /v1/task/realtime-history/proof`. The Coordinator matches the certificate
to the selected Worker and process incarnation, then rechecks the live execution,
source pin, manifest, page and deadline. A digest can be confirmed once during
that dispatch. Only a matching reply allows the Worker to observe the control
epoch. Task admission and publication still require their own proofs.

The [CDC consumer endpoints](../getting-started/clients/rest-api.md) resolve
the current QUERY Coordinator and active tenant for each request. MetaServer
checks the enrolled Coordinator, its Ready lease and tenant membership in the
same state transition that records the stream and its receipt. Renewal
requires the original tenant, principal and stream ID. A different Ready
Coordinator can renew the same stream after a restart before the lease
expires. A heartbeat cannot revive an expired lease. Registration and renewal
neither advance a source offset nor acknowledge an ingested range.

The HTTP operation ID binds the tenant, principal and request UUID. Registration
also derives the stream UUID from that identity. A repeated request reads
the original receipt under the current Coordinator's authority and matches
the recorded consumer, limits, action and stream. A later heartbeat cannot
replace the original observation. An archived receipt requires a verified
path under the selected root. An absent hot receipt alone cannot prove
absence when that archive is nonempty. Only confirmed absence permits the
first submission, which still goes through normal atomic admission.

The range ingestion components use `CdcRangeIngestor` to stage admitted
source ranges. The diagram illustrates Worker and local staging. These
execution components still need production dispatch and recovery integration.
Each publication cycle admits up to 1,000 offsets per partition. The journal
records only those ranges, and acknowledgement leaves later offsets for
subsequent cycles.

The source SPI receives an explicit logical byte budget as well as a record
count. Production Worker and local ingestion derive the buffer components from
the admitted JVM grant (one eighth of the grant, capped at 16 MiB per
component). Source delivery counts both key and value bytes. Kafka clamps its
configured fetch windows and retains unread positions when a poll is split
into additional complete-record pages. Its fetch limits are advisory for the
first broker batch; the delivery check is authoritative for the records handed
to ingestion. Ordered connector mutations continue to stage a complete admitted
range within the payload budget; append ingestion can stage multiple pages.
Retained connector commit fragments also have bounded total bytes and count.
These are logical buffer controls, not a claim that decoder objects, SDK
buffers or total resident JVM memory equal the raw payload size.

### 2.4 CDC vs SQL Write: Transaction Orchestration Comparison

The production relational DML path uses Native Workers to produce fragments for
one Coordinator-owned, fenced catalog publication. It does not use a Coordinator
row writer for `INSERT VALUES` or other relational DML.

SQL publishes a protected definition with a stable checkpoint ID. The
maintenance role uses the current process fence and elected term to discover
running streams and enroll the observed Kafka source. The query role does not
derive maintenance dispatch capacity from its own Worker list.

```text
SQL DDL → MetaStreamDefinitions → StreamDefinitionClient → MetaServer
Maintenance → MetaStreamDiscovery → ReadRunningStreams
            → exact definition → Kafka inventory → StreamCheckpoint
```

The provider observation is bounded by the page deadline. The elected
Coordinator schedules the next scan ten seconds after completion. A scan
never consumes a Kafka record and never acknowledges a source offset.
The registry checks the creator's current access before returning a stream.
A committed enrollment retains the first selected position for every known
partition. Suspension invalidates the prior epoch and removes its running
index entry. Resuming the same stream preserves its checkpoint. Dropping and
recreating the name selects a fresh checkpoint.

The execution components have a separate admission boundary. A batch binds
its exact ranges, original execution and publication authority. Worker
selection must check the registered incarnation, tenant placement, CDC
capability and resources. Its range proof includes every admitted interval
once, even if the physical log contains sparse records. Missing execution
authorization prevents dispatch. A verified publication requires an original
journal entry, a matching protected proposal and the current owner. An
unresolved publication requires an exact receipt lookup before any new
attempt can be considered. See
[distributed writes](distributed-writes.md#worker-cdc-publication-and-recovery).

### 2.5 CDC Write Semantics

**Current status: correctness and recovery qualification remain open.**
The guarded Iceberg catalog head and source progress share one MetaServer
commit. Staging object bytes and external acknowledgements remain separate.
Replay, partial publication, delete/insert phases and ambiguous outcomes
still require independent end-to-end tests for each format.

The journal records tenant, source ranges, table identity, base snapshot, attempt
and ownership fence before publishing a snapshot. Paimon stages UPDATE before
and after images as native row kinds in one ordered range and SDK MERGE
fragment. Its SDK assigns row sequences within each writer; independent
writers opened from the same snapshot do not impose a shared key-event order.
The Paimon output handle therefore requires the existing bounded single-range
contract for MERGE, including across multiple source polls. Cross-partition
mutation ordering is not qualified; INSERT-only staging remains independent.
Iceberg stages one ordered
range against the allocated snapshot. It resolves each full before-image to a
live position or an earlier staged row, then emits one fragment containing
position delete files and surviving after-images. The Coordinator publishes
one fenced RowDelta. Recovery uses the original fingerprint and rejects a
legacy mutation fragment without typed CDC evidence.
Paimon CDC append and merge retain the exact positive SDK completion, including
zero-message completions for an observed empty range. With Paimon 2.1.1, the
original fragment includes the SDK serializer version 14. Readers require the
current SDK version before interpreting any message count; an unqualified older
or unknown fragment cannot be reinterpreted as an empty successful commit,
relabeled, or used to acknowledge source offsets. This does not qualify physical
upgrade of an unresolved write intent or change the outer Pangrova fragment.
Position delete files contain the file path and physical row number. Native
scans with positional deletes apply them before predicate and runtime filters
can change row positions.
See [Worker CDC publication and recovery](distributed-writes.md#worker-cdc-publication-and-recovery).

### 2.6 Distributed Stream Recovery

The legacy caller-driven stream-recovery loop prototype was never installed in a
production scheduler and has been retired.
The execution components `CdcStreamExecution` and `CdcWriteCommitCoordinator`
require durable source cursors, fenced publication and the original ACK order.
Their autonomous production recovery path remains unqualified. See
[Worker CDC publication and recovery](distributed-writes.md#worker-cdc-publication-and-recovery).

The materialization kernel provides a complementary `MaterializationRecoveryScheduler`
that wraps the `MaterializationReconciler` in a recovery-pass entry point. The
same repository observation identifies BUILDING attempts whose execution anchor
is no longer live and supplies reconciliation. Production role installation is
a separate qualification step. See
[materialization recovery](#26-distributed-stream-recovery) below.

### 2.9 TableMaintenance

Table owns this internal synchronous, execution-owner interface in `org.pangrova.table.api.maintenance`
and the periodic scheduler in `org.pangrova.table.maintenance`. Coordinator composition
supplies `CoordinatorTableMaintenance` through the existing controlled-table policy
and lease path; catalog-qualified `CALL` maintenance uses the same authority. The
current startup flag and leader-gated scheduling behavior remain unchanged. Streaming
does not depend on Table: Coordinator-managed CDC publication records its own
fenced write commit journal and source checkpoint rather than a durable table
maintenance receipt. See [Maintenance SQL](../sql-reference/maintenance.md).

A unified table maintenance interface supporting compaction, orphan cleanup, and snapshot expiration.

The private Lance OSS ordinary rewrite ABI is separate from the S3 entry.
It opens the exact original V2 manifest and complete immutable receipt inventory
under the same catalog revision and a bounded Worker-owned lease. Its SDK
output is local staging only; it grants neither OSS object writes nor catalogue
publication. A cross-provider receipt is not a fallback. Worker selection,
durable output verification and publication must be qualified in the original
maintenance lifecycle before this route is available in production.

A separately configured `lance-ordinary` Worker stage can borrow the existing
authenticated maintenance channel when the trusted deployment installs the
matching Coordinator endpoint. For its current S3 cohort, every operation
reopens the exact issued task for the registered Worker, and the remote source
is rebound to that attempt, table, manifest and complete receipt digest. The
connector receives a bounded stage callback, not a mutable catalog. Discovery
does not activate the role, and this control transport excludes OSS stages.

```java
/**
 * Table Maintenance SPI — the caller owns the actual execution until return.
 * requireActive checks the admitted scheduler deadline/stop request before
 * starting new physical work. It does not establish physical drain.
 */
public interface TableMaintenance {
    CompactionResult compact(String tableName, Runnable requireActive);
    OrphanCleanupResult cleanOrphans(String tableName, Duration olderThan, Runnable requireActive);
    SnapshotExpirationResult expireSnapshots(String tableName, Duration olderThan, Runnable requireActive);
    MaintenanceStatus getMaintenanceStatus(String tableName);
    ScheduledMaintenanceOutcome runScheduledMaintenance(String tableName, Runnable requireActive);
}

public record MaintenanceStatus(
    String tableName,
    OptionalLong smallFilesCount,
    OptionalLong totalFilesCount,
    OptionalLong totalSizeBytes,
    OptionalLong snapshotCount,
    OptionalLong equalityDeleteFiles,
    OptionalLong equalityDeleteBytes,
    OptionalLong orphanFilesEstimate,
    Instant lastCompactionAttemptTime,
    Instant lastOrphanCleanupAttemptTime,
    Instant lastSnapshotExpireAttemptTime
) {}
```

A missing observation is not zero. Counts and byte sizes use optional non-negative
integral metrics; the reported table data size may be a connector estimate.
Connector scan work-unit estimates are not physical file counts. Each procedure reports whether it completed or was skipped; a completed
procedure may have no reported work counters (for example, a connector compact
procedure that reports only its duration). A skipped operation has no work metrics.
Terminal attempt times describe history, not proof of physical compaction.
The scheduled cycle distinguishes compaction completion, other completed
operations, and no invocation. Only completed compaction advances the local
compaction cooldown. A failed or uncertain issued operation remains a failure;
it is not reported as a successful or skipped zero. These are reporting
contracts, not claims of independently qualified reclamation or asynchronous
physical cancellation.

### 2.10 Maintenance Scheduler (Unified Maintenance Scheduling)

**Design principle**:
- Unify the three trigger mechanisms into a single priority model to eliminate ambiguity
- Clarify trigger priority: threshold trigger > interval trigger > scheduled scan trigger
- Global concurrency control + queue + backpressure to ensure maintenance load is predictable

### Unified Trigger Model

The three trigger mechanisms are ranked by priority from high to low. When multiple conditions are met simultaneously, the higher-priority trigger executes first and lower-priority triggers are suppressed (only one maintenance task is produced for the same table at the same time).

| Priority | Trigger Type | Source | Condition | Behavior |
|---|---|---|---|---|
| **1 (Highest)** | Threshold Trigger | Scan-discovered | Known `equalityDeleteFiles >= maxEqualityDeleteFiles` | Trigger immediately, bypass interval check |
| **2** | Interval Trigger | Write signal | Time since last completed compaction `>= compactionInterval` | Trigger on next write completion |
| **3 (Lowest)** | Scheduled Scan Trigger | Periodic scan | Known `smallFilesCount >= minFilesToCompact` and compaction scan cooldown elapsed, or a policy operation is due | Trigger during periodic scan cycle |

**Precedence Rules**:
- **Threshold > Interval**: Threshold trigger fires immediately regardless of interval timer. If a threshold trigger and an interval trigger both qualify for the same table, only the threshold-triggered task executes (higher priority subsumes lower).
- **Interval > Scan**: If an interval trigger already fired for a table within the current scan cycle, the scan trigger skips that table.
- **Deduplication**: Each table maintains an `inFlightTask` flag. If a maintenance task is already running or queued for a table, new triggers for the same table are dropped.

### Automatic Cycles for Controlled Tables

Production scheduling is registry-driven. `ControlledTableSource` lists only
ACTIVE LINKED/MANAGED records whose policy enables an operation; OBSERVED tables
are absent because they have no persisted record. `CoordinatorTableMaintenance`
reports due-ness from the last terminal run per operation and executes
`COMPACT`, `EXPIRE_SNAPSHOTS`, and `REMOVE_ORPHAN_FILES` through the same
ownership/policy/lease/version checks as a manual statement.

The periodic scan is leader-gated: `ModuleIntegrationBootstrap` starts it in
`onLeaderElected()` and stops it in `onLeadershipLost()`. Non-leader coordinators
therefore never run the policy cycle. A write-triggered task remains a
compaction of the data just written; only `SCHEDULED_SCAN` tasks run the full
retention cycle. Every automatic run persists `mode = AUTOMATIC` and actor
`system:maintenance`; an active external writer aborts the run as `SKIPPED`, and
other failures surface to the scheduler instead of being reported as success.
Format-specific `expire_snapshots` arguments are selected from the control
record's format.

The maintenance history records a RUNNING admission before procedure execution.
Its terminal receipt is an exact, single compare-and-set transition; a matching
replay preserves the original completion instant and admission evidence, and a
conflicting terminal result is rejected. A successful terminal receipt is not
reversed by an audit, version-observation or lease-release failure. If persistence
acknowledgement is uncertain, the coordinator does not write an opposite
terminal result or rerun the physical procedure. This history contract does not
by itself establish provider-level physical completion, recovery of an
unsettled run, or safe reclamation of external files.

### Concurrency Control and Backpressure

| Parameter | Default | Description |
|---|---|---|
| `maxConcurrentTasks` | 4 | Global max concurrent maintenance tasks across all tables |
| `taskQueueCapacity` | 16 | Max queued tasks waiting for execution |
| `taskTimeout` | 30m | Max duration per maintenance task before forced cancellation |

**Backpressure Behavior**:
1. **Running tasks < maxConcurrentTasks**: New task executes immediately.
2. **Running tasks = maxConcurrentTasks, queue not full**: New task enters the priority queue (ordered by trigger priority, then by wait time).
3. **Running tasks = maxConcurrentTasks, queue full**: Drop the lowest priority task in the queue. If the new task has higher priority than the dropped task, enqueue the new task; otherwise, drop the new task itself.
4. **All slots busy + queue full + new task is lowest priority**: Log warning and discard the new task. Metric `maintenance.tasks.dropped` incremented.

![/**](../../website/static/img/diagrams/generated/streaming-10-1d154be9af.svg)

---

## 3. Incremental Query

### 3.1 Incremental Query Architecture

![Incremental Query Architecture](../../website/static/img/diagrams/generated/streaming-11-87b42b7b70.svg)

### 3.2 Incremental Query SQL

For a retained eligible append-only source, the current SQL uses:

```sql
SELECT * FROM iceberg.db.orders
CHANGES BETWEEN SNAPSHOT 100 AND 105;
```

Replace sample numbers with actual retained snapshots. Iceberg and Paimon
have distinct eligible commit/ancestry constraints; this is not arbitrary
change-log or continuous-read SQL. See [Versioning](../sql-reference/versioning.md).
The following incremental planning sketches do not expand the public contract.

### 3.3 Incremental Query Implementation

```java
/**
 * Incremental scan planner
 */
public class IncrementalScanPlanner {

    /**
     * Generate the incremental scan plan
     */
    public IncrementalScanPlan plan(IncrementalScanRequest request) {
        Table table = catalog.loadTable(request.getTableIdentifier());

        // Get the start and end snapshots
        Snapshot fromSnapshot = table.snapshot(request.getFromSnapshotId());
        Snapshot toSnapshot = request.getToSnapshotId() != null
            ? table.snapshot(request.getToSnapshotId())
            : table.currentSnapshot();

        // Collect incremental files
        Set<DataFile> addedFiles = new HashSet<>();
        Set<DeleteFile> addedDeletes = new HashSet<>();

        // Traverse the snapshot chain
        Snapshot current = toSnapshot;
        while (current != null && current.snapshotId() != fromSnapshot.snapshotId()) {
            for (DataFile file : current.addedDataFiles(table.io())) {
                addedFiles.add(file);
            }
            for (DeleteFile file : current.addedDeleteFiles(table.io())) {
                addedDeletes.add(file);
            }
            current = table.snapshot(current.parentId());
        }

        return IncrementalScanPlan.builder()
            .dataFiles(addedFiles)
            .deleteFiles(addedDeletes)
            .fromSnapshot(fromSnapshot)
            .toSnapshot(toSnapshot)
            .build();
    }
}

/**
 * Changelog reader
 */
public class ChangelogReader {

    /**
     * Read the Changelog (returns records with operation type)
     */
    public Iterator<ChangelogRecord> readChangelog(Table table, long fromSnapshot) {
        IncrementalScanPlan plan = planner.plan(
            IncrementalScanRequest.builder()
                .tableIdentifier(table.name())
                .fromSnapshotId(fromSnapshot)
                .build());

        return new ChangelogIterator(plan);
    }

    /**
     * Changelog record
     */
    public static class ChangelogRecord {
        private final ChangeType changeType;  // INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE
        private final GenericRecord record;
        private final long snapshotId;
        private final Instant commitTime;
    }
}
```

---

## 4. Streaming Ingestion

Use stream DDL for Kafka ingestion. Use relational SQL DML to append query results
or values through the Worker connector write path. See [Streaming SQL](../sql-reference/streaming.md)
and [DML](../sql-reference/dml.md).

## 5. Watermark Management

### 5.1 Watermark Concept

![Watermark Management](../../website/static/img/diagrams/generated/streaming-16-46c1b624f0.svg)

### 5.2 Table-Level Watermark (design only)

The following remains illustrative. Private accepted-range policy progress
does not establish public watermark scheduling. Kafka source incarnation and
complete extents are checked for admission, but Worker event-time receipts
still require their own qualified evidence. The CDC pipeline does not advance table watermarks from a
batch maximum. Existing persisted watermark state is restored but not guessed or advanced by that pipeline.

```sql
-- Set the table's Watermark column
ALTER TABLE iceberg.db.events
SET TBLPROPERTIES ('watermark.column' = 'event_time', 'watermark.delay' = '5 minutes');

-- Query the current Watermark
SELECT watermark FROM system.table_watermarks WHERE table_name = 'iceberg.db.events';

-- Watermark-based window query
SELECT
    TUMBLE_START(event_time, INTERVAL '1' HOUR) as window_start,
    COUNT(*) as event_count
FROM iceberg.db.events
WHERE event_time <= CURRENT_WATERMARK('iceberg.db.events')
GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR);
```

### 5.3 Watermark Store

The embedded Java watermark API is independent of the committed CDC frontier.
Only the guarded MetaServer publication can advance committed stream progress.
The embedded in-memory store illustrates a local watermark:

```java
WatermarkStore store = new InMemoryWatermarkStore();
Instant recorded = store.advance("orders", proposed); // atomically keeps the later position
Optional<Instant> watermark = store.load("orders");    // empty until a position exists
```

`WatermarkStore.advance` never regresses a source and returns the stored position.
`CdcWatermarkState` separately reports the eligibility and progress of the durable
CDC watermark policy.

---

## 6. Upsert Support

### 6.1 Upsert Modes

![Upsert Modes](../../website/static/img/diagrams/generated/streaming-19-fa582e3445.svg)

### 6.2 Upsert SQL

```sql
-- Create a table that supports Upsert
CREATE TABLE iceberg.db.users (
    user_id BIGINT,
    name STRING,
    email STRING,
    updated_at TIMESTAMP
) USING ICEBERG
TBLPROPERTIES (
    'write.upsert.enabled' = 'true',
    'write.delete.mode' = 'merge-on-read'
);

-- Upsert operation (MERGE INTO)
MERGE INTO iceberg.db.users t
USING (SELECT * FROM staging.users) s
ON t.user_id = s.user_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Simplified Upsert syntax
UPSERT INTO iceberg.db.users
SELECT * FROM staging.users;

-- Paimon table (native primary key update support)
CREATE TABLE paimon.db.users (
    user_id BIGINT PRIMARY KEY,
    name STRING,
    email STRING,
    updated_at TIMESTAMP
);

-- A plain INSERT is enough to perform an Upsert
INSERT INTO paimon.db.users VALUES (1, 'Alice', 'alice@example.com', NOW());
INSERT INTO paimon.db.users VALUES (1, 'Alice Updated', 'alice2@example.com', NOW());
-- The second row updates the first
```

### 6.3 Upsert Implementation

```java
/**
 * Upsert writer
 */
public class UpsertWriter {

    /**
     * Perform the Upsert
     */
    public void upsert(Table table, List<Record> records, List<String> primaryKeys) {
        String deleteMode = table.properties().getOrDefault(
            "write.delete.mode", "merge-on-read");

        if ("copy-on-write".equals(deleteMode)) {
            upsertCOW(table, records, primaryKeys);
        } else {
            upsertMOR(table, records, primaryKeys);
        }
    }

    /**
     * COW-mode Upsert
     */
    private void upsertCOW(Table table, List<Record> records, List<String> primaryKeys) {
        // 1. Find the affected files
        Set<DataFile> affectedFiles = findAffectedFiles(table, records, primaryKeys);

        // 2. Read data from the affected files
        Map<Object, Record> existingData = readExistingData(affectedFiles, primaryKeys);

        // 3. Merge old and new data
        for (Record record : records) {
            Object key = extractKey(record, primaryKeys);
            existingData.put(key, record);  // Overwrite or add
        }

        // 4. Rewrite the files
        RewriteFiles rewrite = table.newRewrite();
        for (DataFile oldFile : affectedFiles) {
            rewrite.deleteFile(oldFile);
        }
        DataFile newFile = writeDataFile(existingData.values());
        rewrite.addFile(newFile);
        rewrite.commit();
    }

    /**
     * MOR-mode Upsert
     */
    private void upsertMOR(Table table, List<Record> records, List<String> primaryKeys) {
        // 1. Write the new data file
        DataFile dataFile = writeDataFile(records);

        // 2. Write the Equality Delete file (delete the old version)
        DeleteFile deleteFile = writeEqualityDeleteFile(table, records, primaryKeys);

        // 3. Commit
        RowDelta rowDelta = table.newRowDelta();
        rowDelta.addRows(dataFile);
        rowDelta.addDeletes(deleteFile);
        rowDelta.commit();
    }
}
```

---

## 7. Configuration Summary

```yaml
# streaming-config.yaml
streaming:
  # CDC configuration
  cdc:
    enabled: true
    deployment-mode: embedded  # embedded | standalone
    consumer:
      bootstrap-servers: kafka:9092
      group-id: pangrova-cdc-consumer
      auto-offset-reset: earliest
    debezium:
      format: json
      include-schema: false

  # Unified write configuration (shared by CDC and client writes)
  writer:
    batch-size: 1000
    delete-strategy: hybrid  # position-first for same-batch, equality for cross-batch

  # Asynchronous maintenance scheduling configuration (unified priority model)
  maintenance:
    # Interval triggers (Priority 2: write-triggered)
    compaction-interval: 60m       # Trigger compaction every 60 minutes
    orphan-cleanup-interval: 360m  # Trigger orphan cleanup every 6 hours
    snapshot-expiration-interval: 720m  # Trigger snapshot expiration every 12 hours

    # Scan intervals (Priority 3: periodic scan)
    compaction-scan-interval: 60m
    orphan-cleanup-scan-interval: 24h

    # Thresholds (Priority 1: immediate trigger)
    max-equality-delete-files: 10  # equality delete files >= 10 → immediate compaction
    min-files-to-compact: 5        # small files >= 5 → scan-triggered compaction

    # Retention
    orphan-file-age: 3d            # Clean up orphan files older than 3 days
    snapshot-retention: 7d         # Retain snapshots within the last 7 days

    # Concurrency and backpressure
    threads: 4                         # task execution threads (executor = threads+1 to avoid deadlock)
    max-concurrent-tasks: 4        # Global max concurrent maintenance tasks (must be <= threads)
    task-queue-capacity: 16        # Wait queue capacity; backpressure triggered when full
    task-timeout: 30m              # Single-task timeout

  # Streaming ingestion configuration
  ingestion:
    buffer:
      max-bytes: 128MB
      max-rows: 1000000
      max-time: 1m
    commit:
      interval: 1m
      retry-times: 3

  # Incremental query configuration
  incremental:
    default-lookback: 24h
    max-snapshots-per-query: 100

  # Watermark configuration
  watermark:
    default-delay: 5m
    update-interval: 10s

  # Upsert configuration
  upsert:
    default-mode: merge-on-read  # copy-on-write, merge-on-read
    equality-delete-enabled: true
```

---



## 8. Observability Integration

This section defines the metrics and tracing integration points for the streaming and CDC layer. For the full observability design, see [observability.md](./observability.md).

### 8.1 Metrics

The journal runtime logs stream failures and restored checkpoints with stream identity.
Maintenance publishes its own task metrics.

| Metric | Source component | Measurement |
|--------|------------------|-------------|
| `pangrova.maintenance.tasks.submitted` | MaintenanceScheduler | Maintenance tasks submitted |
| `pangrova.maintenance.tasks.completed` | MaintenanceScheduler | Maintenance tasks completed |
| `pangrova.maintenance.compaction.bytes` | CompactionTask | Bytes compacted |

### 8.2 Tracing Spans

- `maintenance.compact` — Compaction task (SERVER span)
- `maintenance.expire_snapshots` — Snapshot expiration (SERVER span)

### 8.3 Log Events

- CDC consumer start/stop events (INFO)
- Write batch completion with record count and latency (INFO)
- Maintenance task lifecycle events (INFO)
- Deduplication events for at-least-once delivery (DEBUG)

See [14 §7](./observability.md) for structured logging format.



> **CDC execution boundary.** A maintenance leader discovers an enrolled stream
> and binds one partition range to its creator, target UUID and execution grant.
> A Worker stages the range. MetaServer publishes the table and checkpoint
> together. A failed receipt lookup permits another read of the same evidence
> only. See [CDC publication and recovery](distributed-writes.md#worker-cdc-publication-and-recovery).


> **TableMaintenance authoritative definition:** Table's internal `org.pangrova.table.api.maintenance.TableMaintenance` is a caller-owned synchronous execution contract. [Query execution §13.2](./query-execution.md) describes the same contract. A scheduler deadline requests cooperative stop and interrupts the original local owner, but keeps its slot until that actual call exits; it does not prove independent Worker drain or format publication.


> **Watermark State Machine (§5, design only)**:
>
> | State | Trigger | Next State | Action |
> |-------|---------|------------|--------|
> | INITIALIZING | First event received | ACTIVE | Set initial watermark from event timestamp |
> | ACTIVE | Event within allowed lateness | ACTIVE | Advance watermark |
> | ACTIVE | No events for `idle-timeout` | IDLE | Emit idle watermark, pause advancement |
> | IDLE | New event received | ACTIVE | Resume watermark advancement |
> | ACTIVE | Watermark regression detected | STALE | Log warning, hold current watermark |
> | STALE | Newer event received | ACTIVE | Resume normal advancement |
> | ANY | Unrecoverable error | FAILED | Emit error metric, stop tracker |
