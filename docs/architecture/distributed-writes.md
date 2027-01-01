---
title: "Distributed Write"
description: "Distributed write publication, recovery ambiguity, and current CDC gaps"
sidebar_label: "Distributed Write"
---

# Distributed Write

When speculative attempts finish together, only the elected attempt's
fragments enter the commit. The Coordinator can acknowledge a late report
from an already drained attempt against its retained exact attempt identity,
so query cleanup can release the admission even after the logical loser
state is retired.

## Authenticated planning scope

Catalog/schema discovery, table binding and statistics use an immutable query-local
`ConnectorSession`, captured from the authenticated coordinator session. The production
SQL compiler creates its planner through `forSession`; a process-level compiler cannot
compile table plans before binding. The same scoped compiler remains attached through
SQL/AST compilation, CTAS, Substrait serialization retry and adaptive reoptimization.
Planner depends on the session SPI and an injected factory, not Metadata implementations.

Catalog and schema names are discovered dynamically. Table-name caches belong to that
query's schema instance, so a newly created schema is visible without rebuilding a global
schema tree and one tenant cannot reuse another tenant's table metadata. Backend/authority
failures propagate instead of being represented as a successful empty catalog. A missing
tenant is rejected; connectors receive only the authoritative `tenant_id`, never an alias
or a client property substituted for authenticated tenancy.

`MetadataService` resolution caching separates tenant, user and the SHA-256 digest of
security context plus canonical connector properties. Secrets are not retained in cache
keys. Table/catalog DDL invalidates all affected authenticated scopes; ALTER validation
and readback use the connector rather than the unscoped tiered inventory cache.
The result-cache invalidation resource is process-owned and shared independently of
query planners; coordinator shutdown closes its external store. This does not enable
Coordinator result-row caching or execution.

User metadata operations retain that same authenticated coordinator session through
DDL, CTAS, view lookup, time-travel resolution, connector query lifecycle and split
enumeration. Short table names resolve against the query's catalog/schema; a fully
qualified target rebinds only catalog/schema, preserving authenticated principal and
tenant. Rename targets resolve relative to the source and cannot cross catalogs.
CREATE TABLE/CTAS, CREATE SCHEMA, catalog mutations and rename use their exact
authorization action and resolved target, rather than an ALTER or SELECT substitute.

Index connector accessor resources are process-owned but cannot perform metadata
lookups until bound with `forSession`. Their bound scopes are immutable and reject
catalog/schema drift; they never construct a system session. User index validation,
build submission and query-time pruning bind the authenticated operation scope.
CREATE INDEX and ALTER INDEX REBUILD require current SELECT on the connector-resolved
indexed source columns as well as target ALTER; raw builds reject active source row
filters and indexed-column masks before reading source files or submitting a build.
Background index maintenance is **not yet authorization-complete**: bootstrap pin
and listener acquisition, commit-triggered refresh, consistency checks and garbage
collection still require a trusted service/descriptor authority from the security
assembly. An unbound accessor explicitly rejects these operations. Scheduled Native
generation/rebuild entry points also reject missing current authorization; persisted
DDL-era groups, bearer tokens or synthetic system principals are not a substitute.
Snapshot pinning failure blocks READY publication. The Native and scalar index paths have durable reservation, PINNED state, references and claimed release through their owner ledgers. This is distinct from query-local pins; provider retention authority and physical release still require qualification.
Commit-triggered file statistics now propagate authorization denial so the durable
commit-log entry remains pending instead of being acknowledged without statistics.
When a table has no READY index, the index processor does not read connector
statistics and lets unrelated durable commit processors advance the event.
The remaining design must persist the maintenance subject and exact table/column
scope, recheck current grants and row/column policy before connector access, then
bind the resulting session to the accessor. Administrative and table operations
need explicit authorization at the relevant scope, consistent with
[Trino's access-control model](https://trino.io/docs/current/security/file-system-access-control.html)
and its [current-policy authorization requests](https://trino.io/docs/current/security/opa-access-control.html).

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

## 1. Current State

Write allocation has one owner: query scheduling after authenticated compilation.
The statement factory performs declaration validation and routes the original AST;
it does not call `beginInsert` or `beginOverwrite`. The dispatched DML plan and its
row-filter/column-mask observations come from the same compilation. Current authority
is checked before allocation and persisted unchanged in the write journal. SQL action
permissions follow the original UPDATE/DELETE/INSERT or MERGE clauses, independently
of the connector's physical append/overwrite mode. Reusing a query write context must
match the admitted receipt, principal and tenant. This path remains under full-chain
verification; the design statement is not evidence of a completed production gate.

Policy-bound query compilation follows bind/validate → authorize and apply policies →
relational optimization. It must not derive expression facts before column masks can
replace them. Mutation plans remain validated `TableModify` input until policies and
copy-on-write conversion establish the complete replacement relation: a predicate that
selects matching rows cannot justify substituting an untouched physical column, or
discarding a nonmatching survivor. Protected read optimization also cannot substitute
an MV source that has not passed the original query's authorization.

Distributed write is partially implemented. All relational DML uses the protected Native task path and reports commit metadata back to the coordinator; DDL remains a Java metadata operation.

Implemented chain:

```
SQL → Parser/Planner → Stage/Task dispatch → Worker NativeWriteExecutor
    → binary TaskStatusDelivery write evidence → TaskStatusReceiver
    → NativeTaskWriteCompletion → MetaWriteJournal → format-specific publication
    → MetaServer source receipt
```

The resultless DML dispatch can acknowledge Worker readiness before execution
finishes. Its scheduling continuation waits for the query's logical terminal
state, which is published after the fenced connector commit or failure. A
speculative winner may replace the original physical task and retire that
task's execution evidence before this continuation resumes; waiting on the
original task ID would incorrectly fail a committed write.

The Worker stages the original opaque write fragment under the canonical task ID.
The actual Native join and connector resource release transfer that fragment to
the task's retained completion record, not to the status poller. A failed release
or transfer is retryable without repeating the writer's finish. Successful terminal
delivery retries reuse the retained exact fragment; unsuccessful logical terminal
outcomes discard their transient JVM fragment, including cancellation after a
successful physical write. This does not release or delete any durable issued
object, establish catalog publication, or prove physical garbage collection.

Current implementation anchors:

| Area | Status | Code anchor |
|------|--------|-------------|
| Worker write executor | Implemented | `NativeWriteExecutor` owns per-task sink sessions and commit metadata isolation |
| Coordinator commit aggregation | Managed SQL writes | `NativeWriteCommitTracker` retains the write context and fragments. `NativeTaskWriteCompletion` enforces write quality and records the selected intent before publication. |
| Managed write journal | Per accepted query | `MetaWriteJournal` uses `MetaQueryJournalPublisher` for the exact redo and source proposal. A successful task report alone cannot confirm publication. |
| Connector atomic commit | Implemented for Iceberg and Paimon | `IcebergMetadata.finishDistributedWrite()`, `PaimonMetadata.finishDistributedWrite()` |
| Protected DELETE routing | Implemented; full-chain verification pending | `PlanExecutionFactory` passes the original DELETE to the Native compiler. No-WHERE DELETE retains policy-hidden rows, or emits no survivors when unrestricted; it cannot bypass authenticated admission and the journal |
| Copy-on-write mutation policies | Planner and single-worker Iceberg/Paimon E2E passed; distributed verification pending | Target policies restrict UPDATE/DELETE/MERGE matches, while original physical survivor values remain intact. Predicate/assignment masks never become replacement values for untouched target columns. A conditional matched-only MERGE adds the action predicate to target matching; conditional matched+insert, conditional insert, and repeated actions of one kind fail before lowering because their full clause semantics are not implemented. |
| Full relational distributed UPDATE/DELETE/MERGE execution | In progress | Multi-worker row preservation, failure recovery and final-source release gates remain required |
| CDC ingestion | Scheduled publication under the maintenance term | MetaServer records the admitted source range, commit receipt, progress and table publication in one apply operation |

Routing rule: relational writes, including DELETE ALL and VALUES, use Native tasks. DDL metadata operations and the final fenced catalog commit remain coordinator-owned through the connector SPI.

---


### Ordinary Iceberg grants

An operator can authorize the first append with
`SourceBootstrapCodec.aclOrdinaryFirstWrite` (ACL tag 13). Reading a later
native snapshot requires an independent grant. To authorize such reads for the
first table created at a name, sign an `aclOrdinaryRead` row (tag 18) with the
catalog incarnation and revision, exact principal, authorization revision,
direct roles and complete ordered list of field IDs and names. Supply each
required row explicitly in the signed bootstrap roster. The rows have separate
keys. A bootstrap row may never specify a preclaimed UUID.

CREATE binds each applicable grant to the first table UUID. A drop and
same-name recreation cannot transfer that grant. At read time MetaServer
checks current SELECT, identity, policy, schema and column tags, and verifies
the accepted head against the native publication history and object membership.
A grant carries no file list and confers no authority to publish. A missing
archive, conflicting policy, required filter or mask, or revoked privilege
prevents unrestricted access. Deployment of signed native origins and the
independent proof reader remains necessary for operations that use them.

### TaskWindow recovery and UNKNOWN external writes

The Rust MetaServer TaskWindow runtime records bounded execution-window roots,
slot states, a 64-bit roster coverage bitmap and the contiguous confirmed
frontier rather than per-task or per-receipt payloads. A completion may arrive
out of order or cover only part of the expected roster; overlapping or repeated
coverage from a new operation is rejected as a conflict. The window closes only
when the whole expected roster is confirmed, and a gap blocks convergence.

Any dispatched external write or DML attempt whose outcome is unknown remains
UNKNOWN. It is never replayed, completed, cancelled or counted as coverage, and
it blocks resource release until resolved by the owning authority. Replacement
with a new attempt id and explicit supersession is allowed only for a
never-dispatched attempt or for a task whose declared sink contract proves it
pure/idempotent. Never blindly retry a DML or unknown external write on
coordinator or leader change. Execution budget credits and slots are released
only on proven worker drain or terminal custody, never by expiry, TTL,
maximum-slot limits or process restart; a durable restart preserves the exact
window root, coverage and operation receipts.

## 2. Write Transaction Atomicity

For managed SQL writes, `WriteCommitComponentFactory` binds the accepted Meta
query journal and an execution-anchor fencer. `MetaWriteJournal.recordIntent`
requires the pending entry, original owner ID, incarnation, execution fence and
authorization from `MetaWriteQualityGate`. It rejects a COPY file or an
already supplied publication. COPY needs its own file admission and proof.

`MetaWriteJournal.Selected` binds the exact approval to one publication.
For Paimon, `MetaPaimonInsert.Readback` checks the issued fragments against
the original allocation. `MetaPaimonPublication` adopts the elected object
receipts and checks the parent and prepared proposal. The publication client
records the candidate before requesting the source commit. Only a confirmed
result satisfies the journal. A missing result leaves the outcome unresolved
and grants no authority to repeat the physical write or delete its objects.

The private authoritative Paimon SDK append session owns the one original
catalog transport outside the SDK's writer/commit lifetime. The SDK receives a
borrowed snapshot callback. The original Paimon 1.4.1 qualification observed
the SDK closing that callback during `FileStoreCommitImpl.close`. The current
Paimon 2.1.1 implementation retains this ownership separation: borrowed close
does not close the actual catalog transport or swallow its failure. Entered prepare/commit and sealed-wire
replay complete under the host owner; once host close starts, no new callback,
commit or replay is admitted. Host close joins entered work once and preserves
its failure for repeated close. Reconciliation uses a newly authorized owner and
the exact durable sealed request, not a reopened SDK callback or new physical
write. This lifecycle proof alone does not qualify Native or real object-cloud
publication.

A Paimon physical submission is distinct from its logical snapshot outcome.
Reservation and first-submit authorization still require the unsealed pending
append under the original current parent. A genuine provider acknowledgement
may arrive after its preparation seals or a competing publication advances the
head. The original receipt can still be retained, observed and independently
verified under the same authoritative journal operation, currently fenced and
authorized execution, exact table deployment/root and locked reservation. This
records only the original immutable version and digest; it does not change the
sealed membership, publish or rebase the logical snapshot, issue another PUT,
or grant physical cleanup. An unknown started submission without the original
acknowledgement remains held. A moved deployment, revoked authorization or
untrusted owner still cannot establish a receipt.

The private issued Paimon Worker path additionally qualifies one
unpartitioned, append-only Parquet file per nonempty winning attempt. Its exact
NETWORK task, authorized table root, parent revision and schema seed come from
the original coordinator plan, and the immutable task issuance precedes any
provider PUT. The official Paimon SDK writes a bounded, process-owned local
draft; its `DataFileMeta.rename` changes only the logical filename to the
pre-issued object. The opposite rename must reproduce the original SDK message
bytes exactly. The Worker submits the unchanged draft once through the shared
filesystem SPI and returns the original immutable provider version, content
digest and canonical SDK commit message. An empty, cancelled, over-budget or
unacknowledged attempt cannot create a winning receipt.

The Coordinator accepts only the elected journal fragments bound to the
original owner. It verifies the exact acknowledged object revision and digest
before adopting it into the publication. The manifest must cover the selected
members. The bounded SDK path does not establish production cloud, Native
writer or maintenance qualification.

For a Native physical Paimon append, the Coordinator resolves the table and
durable binding once. Only a proven undispatched attempt is eligible for
replacement on this external-write path. Before replacement the Coordinator
checks the original principal and tenant, and binds the admitted allocation to
the original attempt to verify its issued file names and snapshot. It then
uses the admitted allocation with the new attempt and Worker identity, giving
the replacement its own sealed output path. Physical receipt validation and
publication share the same observed snapshot marker. Verified closed-file receipts become Paimon
SDK commit messages directly. The existing Worker SDK fragment format is
decoded at its original boundary.

For a managed physical attempt, consult the original task issuance, its
admission seal and the matching MetaServer TaskWindow. Check the exact
Worker, attempt and request checksum against the retained roster. Use the
format owner's object receipts and committed head to verify publication.
An allocation alone proves neither a provider write nor a published file.
A complete operator inventory across retired attempts remains a gap.
Missing evidence cannot authorize deletion.

Paimon output handle version 6 binds a distinct SDK staging allocation. The
handle preserves the catalog's data and changelog filename prefixes with an
allocation-specific suffix. Each INSERT, OVERWRITE, DELETE, and CDC SDK
sink uses those exact names from its dispatched handle. The versioned fragment
header carries the allocation UUID and table name, which the coordinator
validates before decoding the SDK messages. The fragment also records the URI
and byte length of each reported allocated file that the SDK resolved under
the original table root. Recovery can validate the recorded objects against
the allocation and SDK messages without opening the table. Physical deletion
still requires a durable absence decision, writer exit evidence, and
authority to delete the exact object set. On Linux, SDK fragment version 4
records the containing directory identity and the closed file fingerprint from
the same open directory. Recovery defers when a table or bucket directory has
moved or been replaced. A missing filename can settle its receipt in the
verified original directory. Recovery checks all SDK publication filenames against the
observation inventory across the fragment set before deleting the first file.
An incomplete inventory keeps the cleanup pending. Fragment versions 2 through 4
record identities for data and changelog files. If an SDK message also publishes a
separate index or a data-file sidecar, recovery retains the entire set, including the
observed data files. Version 3 can verify and remove a present matching file and
defers for an absent file.

The authoritative Paimon object-store append binds the schema seed,
table scope, parent revision and exact parent snapshot. The original
Worker allocation and acknowledged versions must match this selection.
A newer head cannot supply a missing parent. Logical completion alone
does not prove physical Worker exit or permit object cleanup.

A dedicated Meta QUERY Coordinator exposes the internal catalog deployment
endpoint to authenticated Workers. The Worker
requests the exact catalog name, incarnation and revision carried by the split.
For managed Iceberg on S3, the Coordinator serves the verified deployment with
unresolved credential references. The Worker checks its tenant and configuration
fingerprint and resolves those references locally. A different revision cannot
stand in for a missing deployment. This lookup grants no public catalog routes.

For the explicitly qualified in-process SDK Worker, the existing catalog
deployment client authenticates to the existing catalog-deployment endpoint.
The same tenant, unresolved fingerprint, locally resolved credential route and
counted Worker catalog lease are used for ordinary and private resources.
Only the private host installs the Paimon task read authority. It restores the
original issuance and exact positive parent before admitting the task, and
checks that authority again before opening the one-use SDK sink. Bounded member
pages are borrowed from that same task root; the ordinary mutable catalog is
not opened. The actual Worker Arrow write and resource release still produce
the original receipt, not a Native drain receipt. The default Worker bootstrap
does not install this authority and the object-store route remains unavailable
to it. Cross-process task admission, Native execution and real-cloud acceptance
remain separate gates.

### Problem Statement

There is an inherently ambiguous boundary between an external catalog commit and the coordinator
confirming publication in the accepted query journal. A coordinator crash or timeout in that interval cannot prove
from the RPC result alone whether publication happened. Recovery therefore needs both a durable
redo record and an externally visible idempotency marker.

`MetaWriteFrame` encodes the accepted write event and the exact redo bytes.
MetaServer retains references to the immutable records and associates the
source operation with the accepted execution. For a managed write, use the
original operation and its publication receipt to resolve an uncertain result.
A write fingerprint alone cannot establish who won the source commit.

### Failure Scenarios

| Scenario | Data State | Coordinator State | User Impact |
|----------|-----------|-------------------|-------------|
| Worker exits before reporting a commit fragment | Files may already exist | Original issuance remains unresolved | Inspect the exact Worker attempt and its object receipts. Do not issue a replacement for an unknown external effect. |
| Coordinator exits with a durable redo | Source submission may be in flight | Inspect original custody and proposal | A successor claim alone does not permit another submission. |
| Coordinator exits after publication | The head may already have advanced | Read the original publication proof | Match the accepted execution, redo and exact proposal. A later head cannot replace this evidence. |
| Catalog commit timeout | Outcome unknown | Retain original evidence | Resolve the operation through its owner. Preserve staged objects until the outcome is known. |
| Concurrent table change | The selected parent may be stale | Enforce the format-specific parent and identity checks | A conflict does not authorize rebasing an uncertain write. |

A confirmed receipt proves the result only for its original operation. A
definitive rejection applies to the rejected request. An unchanged snapshot
after a timeout, an unavailable status read or a missing receipt leaves the
effect unknown. For external connectors, use the connector's own durable
marker and lineage checks. An unrelated descendant of the same base is
insufficient proof.

### Two-Phase Write Commit Protocol

Workers write data files and produce commit metadata fragments. The
Coordinator prepares the managed intent, invokes the selected publication
owner and requires confirmation before completing the write. Object-store
writes occur outside MetaServer's atomic apply operation.

SPI change on `ConnectorPageSink`:

```java
default byte[] finishWithMetadata() {
    return new byte[0];
}
```

The distributed path requires a replay-safe metadata fragment and a connector implementation of
the context-bearing final commit. It must not fall back to a context-free or single-phase commit.

---

## 3. Distributed DML Architecture

Distributed DML follows the same planner→stage→task chain as SELECT when the operation needs worker-side data processing:

```
SQL → Parser → Planner (TableModify) → StageFragmenter → TaskDispatch → Workers
```

### TableModify Relational Operator

Wraps Calcite's `LogicalTableModify`. Captures: target table handle (serializable via `ConnectorOutputTableHandle`), operation type (INSERT/UPDATE/DELETE/MERGE), column assignments, filter predicate, source/target matching expressions. Converts to Substrait `WriteRel` with `ExtensionSingleRel`.

### Stage Fragmentation for Writes

```
Stage 0 (leaf):   TableScan → Filter/Project (read source data)
Stage 1 (middle): Transform (apply UPDATE assignments / MERGE logic)
Stage 2 (root):   Write (via ConnectorPageSink on each worker)
```

### Worker-Side Write Execution

1. Deserialize `WriteRel` from the task request proto
2. Instantiate local `ConnectorPageSink` from serialized output handle
3. Write transformed pages via `appendPage()`
4. Call `sink.finishWithMetadata()` or the connector-specific write executor path to produce commit metadata without final catalog commit
5. Report commit metadata to coordinator via task status

---

## 4. SPI Extensions

```java
// ConnectorPageSink — materialize without commit
default byte[] finishWithMetadata() { return new byte[0]; }

// ConnectorMetadata — single atomic commit from fragments
void finishDistributedWrite(ConnectorSession session,
                            ConnectorOutputTableHandle outputHandle,
                            List<byte[]> fragments,
                            DistributedWriteCommitContext context);

// ConnectorOutputTableHandle — snapshot fixed when begin* creates the handle
OptionalLong writeBaseSnapshotId();

// Connector-owned output-handle codec — same exact bytes for Worker and redo replay
byte[] serialize(ConnectorOutputTableHandle handle);
ConnectorOutputTableHandle deserialize(int codecVersion, byte[] payload);
```

---

## 5. Failure Handling and Recovery

### Orphaned File Cleanup

A failed or ambiguous write may leave staged data objects. Keep the original
receipts while publication is uncertain. Age and a path listing cannot establish
safe reclamation: the exact object revision, complete retained reachability,
current authority and physical reader/writer drain must be proven before a
production collector may release bytes. The current Iceberg and Paimon local
cleanup paths do not establish that full contract. Iceberg snapshot expiration
is metadata-only and is not authorization to delete referenced files. See
[maintenance](../sql-reference/maintenance.md) for the current limits.

### Write Transaction Journal

<!-- behaviour: write.commit-journal-idempotency -->

`NativeTaskWriteCompletion` records the managed intent before the catalog
commit and rechecks execution ownership before entering the selected writer.
`MetaWriteFrame` binds the exact event, tenant, table, write mode, base
snapshot, output binding, owner incarnation and fence. It preserves the
ordered fragment bytes and their boundaries. The Coordinator requires
`Selected.requireCommitted()` before removing the managed write context.

For the ordinary Iceberg and private refresh Native routes,
`MetaQueryJournalPublisher.nativeReplay` checks the accepted actor, original
owner and acceptance digest. `NO_MANAGED_INTENT` allows the normal admission
checks to continue. `REDO_CUSTODY_COMMITTED` requires the exact original redo,
including its byte length and SHA-256. `SOURCE_COMMITTED` requires the original
redo, proposal and confirmed source receipt before returning a historical
result. An in-flight or unresolved phase blocks another submission.
These checks do not grant a successor permission to dispatch the original task.

<!-- behaviour: write.table-identity-fence -->

The following connector checks apply when the connector owns the catalog
commit. Its identity must match the durable binding, including the catalog
incarnation, revision, provider, configuration fingerprint, codec, payload
checksum, table, mode and base snapshot. A caller cannot use a generic
connector replay to bypass a managed source receipt.

On Paimon the journaled output binding is authoritative: replay decodes that handle and refuses a
caller handle for a different schema/table. The live table is then fenced against the journaled
`uuid`, `location` and schema fingerprint, so a drop/recreate of the same `schema.table` fails
instead of appending to the replacement table.

For Iceberg, every published snapshot carries the fingerprint, execution ID, tenant and base
snapshot in its summary. Before every initial/retry/recovery publication, Pangrova refreshes the
table and searches all retained snapshots, not only `currentSnapshot()`. A matching fingerprint
with different metadata is corruption and fails closed. A matching marker proves the physical
catalog commit; it does not skip the index-event notification. This also applies to empty
OVERWRITE, which is a real truncate operation rather than an empty-fragment no-op. Paimon uses
the fingerprint as the durable snapshot user marker and resolves the exact committed snapshot
on replay, rather than substituting the current/latest snapshot.

Each Iceberg commit attempt uses the same fresh metadata for fingerprint lookup and validation
of the retained ancestry. The old secondary commit token is retired. SDK metadata checks for
the atomic commit and the final publication observation still run at their respective boundaries.

Iceberg resolves the write target once and checks its UUID against the durable handle. After a
commit, the listener and exact publication receipt use the same observation of the catalog and
its marker-bearing snapshot. The receipt hashes that snapshot's manifest list. A required empty
INSERT uses the original fragment classification, commits a marker-bearing snapshot, and shares
its post-commit observation with the listener and receipt as well. After timeout reconciliation,
the receipt uses a separate catalog observation because the cancelled commit task may still be
using the original SDK table.

The Iceberg fragment collector parses each Worker UTF-8 payload once per collection. It reads
the operation and file lists from the same JSON tree and appends the file descriptors directly
to the write's collection. The journal fingerprint still covers the original fragment bytes.

If an Iceberg fingerprint is absent, the connector checks that every retained snapshot on the
current parent chain back to the bound base snapshot is available. A gap caused by snapshot
expiration fails closed instead of re-appending. This check cannot prove an outcome when the
table was rolled back to the original base after publishing and expiring the marker: the visible
state then looks like a never-committed write. Strict exactly-once therefore still requires a
non-expiring external per-write marker or a durable catalog-generation/history proof, in addition
to retention monitoring. The current marker/lineage check must not be treated as that proof.
If the marker is retained but outside the current snapshot ancestry, reconciliation fails closed;
an orphaned snapshot does not prove that its write remains published. The Iceberg output handle
also binds the table UUID, so a stale write or Worker sink cannot target a dropped-and-recreated
table with the same name. The connector handle codec is version 5 and rejects older payloads;
pending intents written with an earlier codec must be reconciled before deployment because
their payloads do not carry a table UUID or overwrite scope.

Catalog commit and journal ACK are not atomically fenced by a shared transaction. In particular,
an old timed-out commit can overlap a recovery attempt after both have checked for the same
fingerprint; Iceberg's generic append API may rebase both commits. Empty overwrites also cannot
use data-file conflict checks to guarantee a single winner. These races remain unresolved P1
until the catalog enforces a durable per-write claim/fence in the same atomic commit boundary,
or recovery quarantines every ambiguous attempt instead of republishing it. A process-local lock
and snapshot-marker lookup alone are insufficient.

For SQL writes, a successor execution grant alone cannot settle a pending
publication. `MetaLancePublication` checks the original permit, uses
`MetaLanceWinners` to verify the elected fragments and binds preparation to
one issued invocation under the execution deadline. A Worker membership
change cannot establish a publication result or elect a new set of winners.

Index-event delivery across an external catalog commit remains a separate
recovery requirement. An external snapshot marker does not prove that an
index consumer durably accepted the event. End-to-end deduplication and
recovery of that notification still need qualification against the actual
consumer.

For generated writes, `MetaWriteJournal` rejects a mismatch between the
authorization receipt's generated-column declaration and the selected
authorization. Generated work has its own execution and publication checks.
A source receipt alone does not prove delivery of every deferred job or
authorize collection of its original inputs. End-to-end recovery of all
deferred work after a lost acknowledgement remains a gap.

Execution renewal cannot extend an already issued Native task credential.
Retain the exact attempt and staged files until the owning authority can
prove the publication outcome. A timeout, missing target or failed lookup
grants no cleanup permission. General automatic reconciliation and durable
quarantine across all connector and mutation paths remain unqualified.

<span id="cdc-repair-contract-identity-implemented-execution-pending" />

### Worker CDC Publication and Recovery

<!-- behaviour: streaming.cdc-offset-acknowledgement -->

When streaming and source frames are configured on a maintenance-capable
Coordinator, the current maintenance leader discovers enrolled definitions
through MetaServer. Each scheduled occurrence binds one partition range,
the original creator and tenant, the stream epoch and definition, the stable
target UUID, and the execution grant. `MetaCdcSink` selects the managed
Iceberg append path or the event-table path. The target must independently
authorize the operation. Other formats and mutation modes supported by
individual connectors do not automatically qualify for scheduled dispatch.

The Worker must return the original task result and drain proof. Publication
advances the table and checkpoint together. The Coordinator matches the
committed source range, query ID, fingerprint and target against the original
history before submitting the terminal. A later checkpoint cannot substitute
for the selected receipt. If the proof read fails, discovery can re-read it
under the same grant. If the same process is re-elected, the new discovery
scan checks its own term around the read and still requires the original
process fence, stream identity, execution grant and write receipt. The scan
cannot dispatch or publish under the old term. If the terminal response is
lost, only the original terminal is looked up. Neither path resubmits the task or publication.

A succeeding maintenance term may close a verified, unaccepted initial
reservation after expiry. For a successful write, it requires the original
commit, positive drain, Coordinator exit, and a verified or already committed
terminal. It releases the matching tenant slot and expiry index in the same
MetaServer operation and preserves the historical fence. Missing evidence
leaves the execution unresolved. A committed pre-dispatch failure can release
its slot only without a write, reserved write frames or even a released task
window. External acknowledgements are separate.

#### Connector and task capabilities

A reusable Worker
range ingestor seeks each admitted partition start, filters records to the exact intervals,
decodes and stages each batch, and returns commit fragments without publishing the catalog
or acknowledging source offsets. Empty polls probe exact source end offsets and only complete
an interval when the log proves no record remains; sources without exact ends stay fail-closed
on the idle deadline. The admission allocator splits partition intervals into deterministic
bounded ranges and groups them into Worker tasks without dropping gaps; one task may carry
multiple disjoint intervals from the same partition. The protocol exposes one canonical successful Worker-executed receipt
builder, and the Coordinator report validator recognizes the CDC task type with complete
1-of-1 task coverage. The Worker composition root can install a JVM CDC backend that binds the
task's catalog resources, opens the Kafka source from deployment configuration, and stages
delete/insert fragments through the exact task-bound output handle without publishing.
Every staged fragment travels in the Worker write-result envelope and is collected by the
Coordinator's write tracker. Coordinator now has a canonical CDC task-request factory and a
journal-ordered publication coordinator: intent, connector publication, COMMITTED marker,
then source acknowledgement. CDC write authority is explicit: a stream must declare
`cdc.write.privileges`, and allocation reuses the existing write-authority resolver and
connector output-handle allocation before the source identity enters the journal. A canonical
binding factory now binds the authorized allocation, exact ranges, target table UUID, base
snapshot, and source epoch into the dispatched task; its pre-commit identity remains distinct
from the final fragment-bearing journal fingerprint. Kafka exposes its exact partition
inventory, and the task planner derives bounded ranges from committed offsets plus current log
ends while retaining the end offsets that may be acknowledged only after publication. A
dedicated CDC terminal-report registry updates task state without entering SQL/DML completion,
and the intent factory binds collected fragments plus the CDC source into the PENDING journal
record. Paimon preserves `UPDATE_BEFORE`/`UPDATE_AFTER` row kinds in one ordered
source range and one SDK MERGE fragment. It requires a single source partition
for mutation ordering; multiple polls of the range use one writer because
separate writers based on the same snapshot cannot establish repeated-key
order. Multi-partition MERGE remains unqualified. Iceberg stages CDC mutations for bounded unpartitioned or
stable identity-partitioned v2 Parquet tables, including exact fixed-scale decimal, microsecond temporal
and byte images. FIXED data columns remain distinct from the unqualified FIXED partition manifests in the
pinned SDK. The ordered range sink resolves visible row positions against
the exact base, folds changes to earlier rows from the range, and returns one
typed fragment. The Coordinator atomically publishes the position deletes and
after-images under the existing catalog CAS and source-fingerprint fences.
Connector-level staging capabilities do not establish scheduled recovery.
The scheduled path needs the exact original range, fragment digest, target
and commit proof before offset acknowledgement. An ambiguous result requires
lookup of the original operation. Preserve its files, fingerprint and task
identity while the outcome is unknown.

An UPDATE batch must publish its delete and insert fragments in **one** target-table
snapshot/commit operation (Iceberg's
[row-delta API](https://iceberg.apache.org/javadoc/1.11.0/org/apache/iceberg/RowDelta.html)
can add rows and delete files to one snapshot; Paimon supports source
[row kinds](https://paimon.apache.org/docs/master/primary-key-table/sequence-rowkind/)
that are committed together).
Catalog commit fencing and table UUID rules are the same as for SQL DML;
without the catalog-owned atomic fence specified below, overlapping old and recovered
owners remain an explicit P1. Acceptance requires real Kafka plus two Worker processes,
Iceberg and Paimon target tables, exact row/value and offset assertions, and injected
crashes before staging, after staging, during catalog commit, after publication before
notification, and before offset acknowledgement. Every recovery must show either one
visible catalog commit and one advancing source offset or a quarantined PENDING intent;
`SKIPPED`, component fakes, and a merely correct final row count do not qualify.

Iceberg snapshot expiration must retain commit-marker snapshots beyond the
maximum write-recovery interval. Missing history leaves the outcome unknown.

---

## 6. Atomicity by Table Format

**COW Tables (Iceberg)**: Workers serialize `DataFile` descriptors as commit metadata. The
coordinator builds one snapshot update, attaches the durable fingerprint marker and commits one
atomic metadata swap. APPEND, OVERWRITE, DELETE and MERGE share the same recovery identity.

An Iceberg OVERWRITE must declare its scope in the output handle: `WHOLE_TABLE` replaces every
row and validates that the commit still starts from the bound base snapshot, `STATIC_PARTITION`
replaces only partitions captured at allocation, and `DYNAMIC_PARTITION` is rejected until the
planner can supply the exact affected partitions. An OVERWRITE handle without a scope is
rejected, and recovery refuses to reconstruct an OVERWRITE handle from a bare write mode, so a
missing or altered scope cannot silently widen a scoped write into a whole-table replace. The
declared scope is part of the serialized handle and the durable binding.

**MOR Tables (Paimon)**: Workers call `tableWrite.prepareCommit()` to get `List<CommitMessage>` (native two-phase support). Coordinator collects all fragments and triggers single compaction commit.

Paimon writes are bound to a table identity of `uuid + location + schema fingerprint`. The
identity is captured when the handle is planned, persisted in the output handle and journaled
write binding, and rechecked when a page sink is created, when the distributed commit runs, and
when a replay decodes the journaled binding. Paimon's `uuid()` can be synthesized from the table
name and the earliest schema, so location and schema fingerprint are part of the identity rather
than optional corroboration. A mismatch fails the write; it never re-targets the current table.

Paimon reuses the decoded output binding for file receipts and validates the
physical allocation against the table observation already used to check
publication. An exact snapshot found during replay is passed directly to
the commit notifier. A write with a bound base validates that snapshot
directly. Initial writes still inspect the earliest retained snapshot.
The Paimon SDK owns snapshot conflict retries. If the SDK returns an ambiguous error, journal
recovery checks retained snapshot history for the original fingerprint. The connector SPI requires
the durable intent identity for abort. Without a confirmed abort,
retain the original intent and its staged files. CDC stages ordered mutations
through the bound connector sink and uses the same journaled publication path. The Native physical-file adapter validates
allocations and builds commit metadata. Physical cleanup of a journaled intent requires an
irrevocable non-publication decision and separately fenced object deletion.

---

## 7. Risks and Mitigations

| Risk | Mitigation |
|------|-----------|
| Partial commit on worker failure | Resolve issued attempts and retain their objects until publication and exit are proven |
| Connector sink not serializable | `serializeOutputHandle()` SPI; fallback to single-phase for non-implementing connectors |
| Memory pressure on write workers | Account write buffers through the existing worker memory-arbitration path |
| Atomicity for COW tables | Single coordinator-side commit after all workers report success |
| Coordinator crash before commit | Use the original execution, redo and source proof. A successor fence alone grants no resubmission authority. |
| Duplicate commit on ambiguous recovery | Check the original Meta publication receipt or the external connector’s exact marker and lineage. Independent event delivery still requires proof. |
| Tenant drift during recovery | Tenant is persisted in the redo record and rebuilt into the connector session |
| Catalog or base snapshot drift during recovery | The exact Worker-dispatched binding and original base are persisted; first commit and replay refuse a changed catalog and never substitute the live snapshot |
| Drop/recreate of the target table between planning and commit | Paimon fences `uuid + location + schema fingerprint` at sink creation, commit and replay; a replacement table is rejected instead of written |
| Cleanup after ambiguous publication | Staged files are retained until external publication is proven |

---

## 8. Required Iceberg Catalog Commit Fence (Proposed)

The existing Iceberg Table/SnapshotUpdate API does not expose an atomic condition saying
“publish this snapshot only if this write fingerprint has never published and this owner fence is
still current.” Its catalog metadata compare-and-swap may retry and rebase a valid append. The
snapshot-summary marker, local mutexes, and data-file OCC are therefore insufficient for the
old-timeout-versus-new-owner race, especially for an empty overwrite. This section is a required
future catalog capability, not implemented behavior. Iceberg's [concurrent-write model](https://iceberg.apache.org/docs/1.9.0/reliability/)
and [REST catalog commit requirements](https://iceberg.apache.org/docs/nightly/rest-protocol/)
provide the underlying metadata-swap model, but do not by themselves supply a Pangrova
per-fingerprint owner fence.

The connector needs a catalog-owned fenced snapshot-commit capability backed by a linearizable
transaction over both the table metadata pointer and a durable write-claim record. The claim key
is the table UUID plus the journal's unique query/write ID; its immutable payload binds the
commit fingerprint, tenant, canonical v2 output-binding digest, write mode, original base snapshot
and fragment digest. It also holds
the current owner fence, state (`PENDING` or `PUBLISHED`) and, when published, the exact snapshot
ID and metadata generation. The Coordinator must first persist the existing PENDING write journal,
then present its authenticated execution fence with the connector commit request. A catalog
adapter unable to enforce this contract must reject journaled distributed commits, not fall back
to unfenced `Table.newAppend()` or an in-process lock.

Claim acquisition or takeover atomically advances the fence only for the same immutable payload.
The catalog's snapshot-publication transaction rechecks that fence and the table UUID, verifies
the claim is not already `PUBLISHED`, performs the Iceberg metadata-pointer compare-and-swap,
and records the `PUBLISHED` snapshot proof in that same transaction. A stale owner cannot publish
after a newer fence is installed. A lost commit ACK is reconciled by reading the durable claim:
matching `PUBLISHED` proof returns the exact snapshot; `PENDING` under an expired owner can be
fenced and retried; a different payload, missing table UUID, non-current published snapshot, or
uncertain catalog result fails closed. The claim/tombstone cannot be garbage-collected while any
PENDING journal or old owner request can still reappear. After catalog proof, the index consumer
must independently deduplicate the exact event and confirm its durable acceptance.

This requires a catalog implementation that owns the atomic metadata-pointer update, such as a
certified REST catalog service or a transactional catalog store. It cannot be implemented safely
by adding a second control database beside an arbitrary Iceberg catalog: a fence check in one
store and a metadata swap in another would recreate the same race. The current context supports a local publication claim, not the catalog-owned atomic fence described above. The missing cross-authority fence remains a separate qualification and design item.

Acceptance requires real catalog-backed, two-process fault-injection tests (no mock or skipped
commit path):

1. Hold owner A after it enters catalog publication, expire its lease, give owner B a higher
   fence, then release A. Exactly one snapshot and one durable claim may publish for the same
   fingerprint; the stale owner must be rejected, including nonempty APPEND, DELETE/MERGE and
   empty OVERWRITE.
2. Reverse the race so A publishes before B's takeover. B must observe the exact published
   snapshot and emit no second physical commit. Repeat with the catalog ACK dropped after the
   atomic swap.
3. Replay the same fingerprint with changed binding, fragments, tenant, or base snapshot; reject
   it. Drop and recreate the same table name, then replay an old intent; reject the old table UUID.
4. Expire or roll back the published snapshot while the journal remains PENDING. The durable claim
   must expose the prior publication, and recovery must quarantine the non-current/missing proof
   without writing another snapshot.
5. Repeat with two catalog service instances and concurrent clients against the production
   backend. Verify a single winner and durable recovery after process restart; no test may count
   an unavailable backend or `assumeTrue` branch as PASS.

## Native dataset metadata commands

### Execution-anchor renewal

Query admission and task stamping use a local control-only ownership cache;
side-effecting commits still validate the durable backend fence. Renewal returns
the exact immutable anchors committed by one backend batch, including execution
ID, owner/incarnation, token and backend-clock expiry. A scalar count cannot
establish ownership under concurrent acquisition or completion.

`MetaExecutionAnchorStore.renewOwned` reconciles outstanding operations
under the registered Coordinator identity before issuing `ExecutionRenewOwned`.
The response must contain the exact renewed roster for the same process.
An owned-lease capacity response supplies no usable grants. A delayed receipt
cannot extend a lease beyond its recorded expiry. The Coordinator checks
registration and the remaining call budget again before exposing the result.

Existing work can renew while draining. An unresolved mutation is looked up
by its original operation. Neither a missing roster entry nor lease expiry
proves physical task exit. Retirement still requires the applicable drain and
terminal evidence.

The canonical runtime exposes `DATASET_SCHEMA_FINGERPRINT` and
`FINALIZE_DISTRIBUTED_WRITE`. Neither command carries data rows. Schema
fingerprinting reuses execution's Substrait `NamedStruct` conversion (including
depth-first nested field names), exports an empty Native vector to Arrow, and
uses the Lance FFI's physical schema fingerprint. Top-level logical column
contracts retain FLOAT32/FLOAT64 VECTOR dimension and element constraints.

Finalization receives the original connector allocation and exact winning
attempt metadata. Native validates the catalog/output-handle checksum, tenant,
generation, operation, original base, schema fence, complete attempt evidence,
and each transaction key under the allocation-derived attempt prefix. Requests
are bounded to 4,096 fragments and 16 MiB total metadata, with an explicit
deadline and execution owner/control fence. CREATE, APPEND and OVERWRITE all
publish only the exact original base plus one; APPEND does not automatically
rebase onto another writer's version.

The current publication authority and the original durable intent owner are
distinct fields. Winners remain bound to the single original intent owner;
their positive control terms may precede the current term but cannot exceed
it. The current authority must have a fence at least as new as the intent;
equal fences require identical owner/incarnation identities. Recovery never
rewrites winner evidence or skips its cohort validation.

The current Lance ABI returns the SHA-256 of actual persisted manifest bytes
alongside the committed version. Only successful publication with consistent
evidence returns COMMITTED. An FFI failure, expired publication, or inconsistent
recovery proof returns UNKNOWN without a version/digest; Native never guesses
NOT_COMMITTED from an error message. A known recovery hint requires the exact
version and manifest SHA-256. History recovery is lazy and deadline-bounded,
but a durable resumable recovery cursor remains additional production work;
this is not an unbounded-scale recovery guarantee.

## 9. Remaining Work

| Area | Remaining work |
|------|----------------|
| Planner coverage | Complete full relational distributed planning for every UPDATE/DELETE/MERGE shape |
| Fault cleanup | Expand orphan-file cleanup and abort handling across all write failure cases |
| Marker retention | Enforce/monitor that Iceberg and Paimon snapshot expiration remain longer than the maximum recovery SLA |
| Iceberg marker loss after rollback | Add a non-expiring per-write marker or durable catalog-generation/history proof; current-to-base lineage checks catch expiration gaps but cannot distinguish rollback to the original base from no commit |
| Table incarnation | Test concurrent drop/recreate against each production catalog with the immutable table UUID from the dispatched binding. |
| Commit concurrency | Add catalog-level durable per-write claim/fence that atomically prevents both an old timed-out commit and recovery from publishing, including empty overwrites; until then, do not claim exactly-once for ambiguous concurrent recovery |
| Event delivery | Add failure-injection coverage across catalog commit, index-event persistence, journal ACK and recovery; the external catalog and metadata database do not share an atomic transaction |
| Performance policy | Add threshold-based routing and benchmarks for coordinator-local vs distributed write choices |
| Connector coverage | Iceberg/Paimon and bounded managed Lance append/overwrite have distinct publication paths; qualify each format/operation through its actual connector commit contract |
