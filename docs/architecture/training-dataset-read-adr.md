---
title: "Dataset version and read strategy ADR"
description: "Proposed logical dataset versions, reproducible streaming reads, and optional shared materialization"
---

# ADR: Logical Dataset Versions and Explicit Read Strategies

Status: architectural direction and draft implementation, not production
qualification. The current draft separates explicit materialized reads from
ordinary reference snapshot SQL reads for retained Iceberg or accepted managed Lance.
Neither an external Lance registration nor Paimon currently qualifies. The reproducible
within-split streaming cursor below remains a target, not an enabled contract.
This decision supersedes the requirement that every Dataset publication copy
its projected rows into Arrow IPC.

Snapshot reads pin the physical source incarnation and exact version. Managed Lance
binds the accepted membership and manifest digest; compilation and split enumeration
must agree. A same-name replacement cannot satisfy the original read. Retiring the
original Dataset can release only that incarnation’s hold, after its retention and
reader-drain barriers. Session/clock-dependent SQL does not qualify for replay.

## What a retained source receipt proves

The logical catalog records the version selectors. A separate physical receipt binds each
source's qualified name, format, table incarnation, schema, deployment, selected read
identity and connector owner. The two source sets must match exactly. They are not a
promise of ordered output or permission to bypass current source policies.

Public version metadata projects only the canonical qualified source IDs,
format names and exact snapshot tokens after every enrolled source's current
SELECT and the Dataset target's ALTER checks succeed. Physical locations,
incarnations, deployment digests, connector retention owners and execution
receipts stay internal. The logical version set is explicit lineage, not one
atomic cross-provider transaction or evidence of an available read route.

| Enrollment | Lifecycle in this revision | Public read contract |
|---|---|---|
| Existing scalar version | Preserve its previous proof; never synthesize historical manifest evidence. | Unchanged. |
| One qualified source | Record and reconfirm the exact selection; retirement releases only its own hold. | Existing single-source strategies only. |
| Two to sixteen sources | Atomically reserve all authorized intents; confirm and retire individual owners. A lost acknowledgement stays unresolved unless the connector can terminally fence that owner. | No publication, export or read. Independent split/replay and multi-source SQL still require separate qualification. |

The Coordinator's internal qualification entry enrolls an explicitly declared set
of two to sixteen exact snapshot selectors. It uses the same protected query
compiler and durable source-member transaction as single-source enrollment, checks
every source's current SELECT policy, and captures each catalog deployment and
selected schema before verifying the exact physical selection. It rejects omitted,
extra, repeated or substituted scans; each stage independently validates its subset
against that plan. The canonical source order does not depend on caller JSON member
order. Replaying the exact definition after an independent source commit retains
its original version vector; substituting a different version is rejected. This
is metadata enrollment and read-safety qualification, not public multi-source SQL
admission, publication, execution, a read lease, or proof of deterministic row order.

Internal publication qualification now uses the ordinary publication service's
canonical compile and complete per-member authority, then reserves the durable
intent and confirms each exact connector owner. No separate caller-authored
compiler plan or retention authority is admitted. The private receipt records
source-qualified coverage only. Its PREPARING metadata lease reopens under the
actual query owner, checks all current SELECT/ALTER obligations and exact retained
members, and permits bounded resume by the same coverage and lease identity.
It has no ACTIVE route or data ticket. A partial member failure leaves its durable
intent unresolved; retirement releases only the exact owners after real query drain.

A failed connector operation never certifies the other sources. Cleanup waits for retention
and read drain; an unavailable catalog does not prevent independent eligible owners from
being released. The version cannot complete retirement until every owner is proved clear.

### Catalog-managed Paimon qualification boundary

A retained Paimon selector derives from the V178 **accepted** catalog publication and
its permanent write receipt, immutable SDK request bytes, sealed membership digest
and accepted reference revision. V180 atomically admits a tenant-scoped retention
owner for that exact physical root. Revocation persists a tombstone even when the
original acquire never acknowledged; a delayed acquire is rejected. Historical
revocation remains exact after a catalog name is reused. Revoking one logical owner
does not delete publication objects or release a permanent SDK tag.

The V215 authoritative Paimon host uses the same admitted immutable SDK input for
retained row reads and for private selected-schema/file inspection. Every SDK
file candidate is joined to its exact persisted membership ordinal and current
catalog declaration under the same V180 owner. An interrupted inspection may
have observed metadata but cannot return a complete coverage result, read lease,
or dispatch grant; the host revalidates the owner and deployment before return.
A historical Dataset owner can therefore reopen the same selected schema and
candidate file versions after later appends. Ordinary connector/Native dispatch
still rejects this retained private selection; public Dataset Paimon enrollment
and data execution require separate protected compiler and runtime qualification.

An internal metadata-only exact selection can also be observed before any Dataset
owner is reserved. The V215 head locates the exclusive physical root within its
current catalog incarnation and tenant; the accepted publication lookup requires
exactly one requested numeric snapshot and its original reference revision. The
actual immutable initial SDK schema bytes must match that accepted membership.
The common selected declaration derives its SDK-synthesized path only from the
accepted physical root, before as well as after opening. The SDK decodes this
declaration without opening a provider, or observing a file,
row, or new retention owner. Physical work estimates remain unknown until owned
inspection. Public Paimon discovery, protected Dataset compiler integration and
Native execution are still separate qualification boundaries.

The private format adapter can validate the exact typed SDK request and attach a
permanent tag to an already exclusively owned physical main-branch table. Its
reserved tag namespace is not available to ordinary Pangrova create/drop-tag SQL or create/delete-tag and rollback procedures.
This revision does **not** register that adapter as a public Dataset source. S3/OSS
provider-qualified exact-object reads, catalog-exclusive physical DROP/expiry and
independently fenced Native reads still need acceptance. Existing append-only
publication roots remain permanent, and no owner tombstone grants physical GC.

For append-only Paimon Parquet without merges, delete vectors, external files,
sidecars or schema evolution, the private SDK file scan can prepare the existing
typed Native file split directly from the complete accepted membership and SDK
file selection. Each descriptor carries the exact original object revision,
physical rows, schema ID and canonical text partition values. The same
catalog deployment and full physical declaration enter its immutable identity.
The descriptor is not a publication receipt: the caller still owns the
accepted V178/V180 reference and physical drain. The original table-root
storage scope is preserved rather than changed to an ordinary warehouse route.
The sole canonical `paimon-retained-source-v1` table-root profile is required
for retained append and SDK reads before any owner or storage operation. The
accepted SDK selection can carry its canonical membership ordinal to the PostgreSQL retention authority.
That authority confirms the exact immutable row and current catalog declaration
under the original owner lock. The private Worker range adapter reconstructs
the original table-root route from that proof and its own admitted local
deployment, checks the scope before provider I/O, and reads bounded exact-version
ranges. Unqualified profiles are rejected; no alternate prototype read path
is installed. The caller still retains the original owner
until read drain; the proof is not execution admission.
The internal Dataset membership receipt now retains the selected accepted reference
revision and publication fingerprint in its existing read identity. Reopening a
confirmed V177 source member uses the exact tenant-visible catalog deployment,
immutable table UUID, root, schema and snapshot to restore the V178 publication
under its existing V180 owner. It reads the full authority record instead of
reconstructing a mutable table handle or taking a new tag. The persisted source
hold is still distinct from authorization, execution admission and drain. Local
PostgreSQL and the official Paimon SDK verify the historical data and the
persisted, restarted owner across three independent accepted publications. A
revoked owner or a replacement same-name catalog cannot reopen that reference.
This is private Dataset qualification only and does not activate a public
Paimon Dataset reader, authorize physical expiry, or assert cross-provider
transactional order.

The same private retained SDK scan can expose its exact selected schema as the
existing immutable connector read selection, preserving SDK field IDs and options
from the accepted schema object while using the V178 physical root UUID and
publication identity, rather than a synthesized SDK handle UUID. The retained
selector has no mutable re-selection, incremental or ordinary connector dispatch
capability. Selected metadata is borrowed only while the original V180 owner
remains current. Existing V193 per-member planning now checks the compiled
selected physical identity as well as the source token and canonical descriptor
metadata. Neither a compiled declaration nor a split descriptor replaces the
format's exact membership and owner proof. This remains private metadata
qualification; the ordinary accepted-publication Paimon planner/runtime and
mixed-format SQL execution are not public capabilities.

The ordinary Native task gate still rejects every exact revision descriptor.
The local SDK/PG and separate actual provider-wire qualifications are not
Native/Flight or cloud provider qualification.

Every Dataset version enrolls at least one exact, canonical source member in the
same transaction as its immutable definition. A single source uses the same
member acquisition and owner validation as a multi-source candidate. No scalar
prototype row without enrolled evidence can be opened, published, or retired by
the ordinary lifecycle; its physical claims are preserved, never guessed or
released. The same member-owned durable release claim now covers single- and
multi-source retirement. After exact public/qualification query drain, materialized
read drain, terminal export execution and immutable manifest retirement, each member
receives a stable claim identity and one action: confirmed unpin or terminal
revocation of an uncertain acquisition. Connector operations run outside the
PostgreSQL lifecycle lock; retries reuse the exact action and identity. Only a
positive completed connector operation is acknowledged, and all member ACKs are
required before the parent release aggregate and artifact reclaim become eligible.
An unattempted definition retires without manufacturing a physical release receipt.
A receipt-less historical release remains held. Iceberg uncertain acquisition stays
held without terminal revocation proof; Lance can persist the existing exact owner
tombstone, including on late acquisition. This is not public multi-source qualification.

Multi-member retention preparation uses the exact persisted catalog/source map,
each independently derived owner, every current source SELECT obligation, and
the protected compilation's exact per-source identities and policy. The
coordinator can assemble an internal candidate read fence only after all
members are durably confirmed and their exact connector owner is verified
again after the protected compilation. A stale SQL confirmation is not
proof that an external snapshot pin is still present. An incomplete,
ambiguous, or physically unpinned member set cannot fall back to the primary
source. This does not grant multi-source publication,
SQL execution, or public read admission; the existing lifecycle barrier remains
closed until that execution cohort is independently qualified.

The version set is explicit and per-source. For example, selecting
`A@old` and `B@new` is valid retained-source preparation even if A's head
changed before B's selected version existed. Independent later commits and
moving an ordinary mutable tag must not replace either retained numeric
snapshot or its physical read identity. This is not a globally simultaneous
snapshot, distributed transaction, or atomic cut across tables or providers.
Applications that require cross-source transactional consistency must supply
an already established consistent version set; Dataset retention does not
create one.

### Stable physical locator page qualification

Whole-file Iceberg Parquet is the first narrow internal planning cohort. It
requires a provider-acknowledged exact object version for the entire file, the
same authorized storage root/bucket, a current retained source selection and
a deterministic single-source projection/filter. Byte ranges, deletes lacking
their own immutable version receipts, Paimon and unresolved Lance object
memberships are rejected. A physical cursor never treats an Iceberg path,
Lance manifest counter or estimated row count as a provider version.

The complete candidate split plan is content-addressed from the immutable
Dataset manifest/schema/protected plan, selected catalog/source, exact object
versions and full deterministic typed split bytes. The coordinator embeds the
accepted revision in the shared exact-source descriptor before committing the
plan. Its version-scoped split identity cannot be restored as a path-only
descriptor or change to another revision. Candidate plan commitments created
before this typed identity are not reusable checkpoints. It reuses ordinary guarded
whole-object enumeration; list order cannot change identity, while a changed
version, schema mapping, split descriptor or source selection changes it. It
has explicit descriptor, member count and metadata byte budgets. Preparation
visits admitted connector splits in bounded batches, qualifying and charging each
exact receipt before retaining it. The plan is sealed only after enumeration
and connector close succeed; exceeding the budget cannot trigger resolution of
the remaining source receipts or publish a partial plan.

Within one exact admitted object, the private plan prepends the Native physical
locator, applies an exclusive keyset predicate, and requests an ascending
bounded TopN page (no global ordinal or OFFSET). This first strategy may reread the
file on resume; neither random-access efficiency nor provider performance is implied.
A short or empty successful page proves
member exhaustion; a full page must be probed again. The application-owned
checkpoint persists that terminal marker using the same canonical versioned
opaque token in the Coordinator and Python client. Restoration validates the
complete plan and member before resuming. Only a confirmed exhausted member
advances to the next canonical plan member; an empty plan or the final
exhausted member has no further read. The token is not a server receipt,
authorization or global row order. Physical gaps due to protection or
filtering are valid. The client verifies exact Arrow schema, strict locator
progress and the complete bounded page, including clean EOF and terminal success,
before returning a candidate checkpoint (memory is at most one bounded page
plus a bounded incoming Flight batch); the application still owns committing
that checkpoint. A crash before consumer commit safely replays the page.

This is not yet a public Dataset stable-split route. Normal Native data and
manifest readers must enforce the exact object revisions, provide unique
locator scope and qualify the ordered execution before enabling admission.
The existing Dataset query/lease and physical drain authority will own it.

## Decision

A dataset version is an immutable **logical** definition: authenticated source
query, exact source incarnation/snapshot, canonical output schema, effective
compiled plan and policy identity, lineage, retention deadline, and read-order
contract. A version has an explicitly selected realization strategy:

- **Snapshot read** (preferred where proven): retain the source's selected
  snapshot and read through the existing connector, Native query execution
  and Arrow Flight. A reproducible relational result does not require a
  globally ordered training stream. Stable split cursors are an additional
  capability, separately qualified; never claim them from a snapshot alone. Do not create a copy of the rows or require a separate artifact
  warehouse merely to define or publish the logical version.
- **Selection references** (later cohort): freeze exact version-bound row or
  file membership. Reuse source objects; apply the same retention and access
  authority. Do not require copied media or data rows.
- **Materialized read**: the caller explicitly chooses to produce a reusable
  immutable tabular realization when its computation, ordering, repeat-read
  cost, or source guarantees justify one. Reuse the existing generic generation
  job, manifest, exact output receipts and verified tabular range reader. It
  is a strategy, not a second execution engine.

No implicit fallback changes a version from snapshot to materialized. An
unsupported direct read is rejected with an exact reason; a caller may choose
materialization explicitly. A strategy change creates a new immutable version
or explicitly named realization, never silently changes an existing cursor.

## Existing extension points and actual limits

| Existing code | Reuse | What it does not yet prove |
|---|---|---|
| `ConnectorReadSelection`, `SplitFetcher`, `NativeSplitAuthorizer` | Exact snapshot, connector schema, deployment and ordinary split dispatch | Stable logical row order inside a split across independent reads |
| `SnapshotGenerationSplitPlanner`, `DataSplitProtoCodec` | Canonical split bytes and immutable split identity | Exhaustive ordered live-row ordinals after filtering/deletes; generic split ID alone omits some file/manifest detail |
| `LanceSnapshotResolver`, accepted source membership, connector `SnapshotPinProvider` | Managed Lance manifest/schema/version proof; Iceberg physical tags | External Lance retention, an accepted source's physical row count equalling visible projected rows |
| `PhysicalRowLocatorPlanAugmenter` and the Native physical row locator | A proven connector-specific physical locator for eligible plans | A dense cross-file ordinal or deterministic output from a general relational plan |
| `TrainingDatasetReadService`, `TaskRequestFactory`, query execution journal, Flight | Existing admission, owner fencing, bounded transport, close/cancel intent and actual drain | The current specialized one-task read lease does not describe arbitrary multi-stage direct executions |
| `GenerationJob`, `GenerationManifest`, `TabularOutputCohortContract`, `VerifiedTabularRangeReader` | Durable generic tabular publication, physical schema proof, bounded materialized reads | A general source snapshot reader; its Arrow object offsets must not be applied to source files |
| Python client range reader | Authenticated Arrow streams, exact close intent, version/range and consumer acknowledgement | Current range contract uses dense global ranges; it cannot be relabelled as an ordered split cursor. External loaders own topology and checkpoints |

A pinned snapshot is necessary but insufficient for reproducible training. A
normal distributed SQL query can interleave outputs, apply row deletion masks,
filter or reorder rows, and produce different task/batch boundaries. A source
fragment's physical row count is not its logical delivered count. Do not
invent global ordinals from such statistics or use an unqualified `OFFSET`
query.

## Snapshot streaming contract (proposed v1)

The Coordinator publishes a canonical split-plan identity, derived from
authenticated connector enumeration after the source pin is confirmed:

1. Bind tenant, catalog deployment and exact snapshot membership, source
   incarnation, canonical schema, effective plan and policy fingerprint.
2. Freeze all immutable canonical split descriptors, deterministically ordered
   by the versioned connector split-order contract. Commit their full canonical
   bytes/digests, not merely `split_id` or a mutable path. Public metadata uses
   opaque split identities; a client never supplies a URI or connector token.
3. Expose opaque, independent split identities and the order/cursor contract
   to external loaders. They assign splits to rank/worker topology, epochs and
   shuffle policies, own their assignment digest and avoid duplicate coverage.
   Pangrova does not manage training topology or model checkpoints.
4. Open only an admitted split and resume cursor for that version, with a
   projection and bounded resource/transport parameters. Use the ordinary
   connector + Native read + Flight path. Read/validate a deterministic
   within-split order; a supported physical locator or equivalent connector
   proof can establish this. Replaying a within-split prefix is valid if the
   exact order is proven; it is not a claim of efficient random access.
5. Advance the delivered cursor only after checked Arrow schema and batch
   boundaries; complete a split only on clean exact EOF and terminal success,
   not on cancellation, timeout or an incomplete stream. Transport batch
   boundaries are not durable positions. Physical execution drain is an
   independent lifetime obligation.

An external loader can record the following in its own checkpoint:

```text
dataset version + read-manifest digest + source-plan digest + schema digest
+ order/cursor contract versions + projection identity
+ external assignment/epoch/topology metadata, if required by the loader
+ per split: opaque identity and next confirmed within-split position
```

It does not contain a Flight ticket, credentials, query ID or a permanent open
server cursor. The consumer acknowledges only the next contiguous delivered
position; observing/prefetching a batch does not acknowledge it. Persist model
and checkpoint atomically; transport replay is at-least-once until consumer
commit. Global row count may be unknown. Do not infer it from source statistics;
if exact count is advertised, prove it separately. The loader, not Pangrova,
owns epoch, sampling and elastic topology semantics.

Initial versioned query eligibility should be a single retained managed source
and deterministic relational content. Resumable split eligibility additionally
requires connector/Native semantics that prove within-split logical order. Arbitrary filtering, join/aggregate/global ordering,
volatile expressions, unproven deletion semantics, ambiguous source membership
and changing policy results are not automatically eligible. A deterministic
filtered plan may later stream without a global count only once the
post-selection order and replay cursor are proven; a metadata-only locator
index is an optional optimization, not a reason to copy the dataset.

Materialized mode retains dense immutable row ranges and the current
manifest-index paging algorithm. It can also expose split streaming using
verified immutable tabular objects, but does not redefine a v1 checkpoint.

## Lifetime and authorization ownership

- The logical dataset version owns one durable source retention root, through
  the connector's exact `SnapshotPinProvider`. Retention is separate from
  temporary execution ownership. A pin is established before publishing the
  read plan; ambiguous external effects retain their intent for reconciliation.
- Every read independently reauthorizes the current actor, source and version,
  compares the frozen policy/plan identity, and binds the exact query execution
  owner. If policy changes can alter the projected rows or ordering, reject
  replay, even if the actor remains authorized; create a new version with new
  policy identity. A revocation always denies new reads.
- Join source reads to the proposed V170 generic accepted-source execution
  admission/retirement root before dispatch. Keep it until all issued
  participants' real Native drain or exact retired-incarnation evidence is
  durable. Neither a client close/expiry, query terminal state, nor a failed
  submission proves physical drain. Dataset state must not release a source
  merely because a local read row disappeared.
- For materialized reads, use generic artifact-generation consumer roots and
  exact backend-version reclaim receipts. Multiple logical consumers can retain
  a realization; retire only when every consumer and execution has drained.
  A derived read index is never a GC authority. Do not reuse index path-only
  cleanup as if it proved object version deletion.
- Dataset retirement immediately fences new reads; retention deadlines,
  source pins and accepted execution roots remain binding until their own
  conditions converge. Snapshot mode has no output objects to reclaim.

### Recovery of public snapshot read receipts

A Coordinator's local read map is a cancellation aid, not the durable read
authority. V198 indexes outstanding public snapshot receipts and lets the
existing read maintenance loop recover a bounded batch after Coordinator loss,
independently of Dataset version retirement. Candidate discovery does not lock
read rows ahead of their parent version. Each transition locks the version and
the exact receipt again and requires the ordinary query's execution anchor and
execution-bound tenant reservation to be absent. An expired deadline, a close
intent, a terminal result or the loss of only one of those durable records is
not sufficient evidence of drain. Concurrent Coordinators may discover the
same receipt; identical reconciliation is idempotent.

Marking that receipt DRAINED does not retire a published Dataset, release a
source pin, delete data or authorize a new read. Materialized reads still need
their exact physical task-drain proof, and private qualification receipts retain
their separate lifecycle. The public close operation continues to acknowledge
only intent; callers do not receive a premature physical-drain guarantee.

## Phased migration and acceptance

1. **Logical separation:** keep the existing definition/catalog owner. Add an
   explicit strategy and canonical logical read-manifest identity to the
   existing dataset lifecycle; preserve historical materialized rows as
   MATERIALIZED and their actual artifact manifest identity separately. Remove
   the artifact-root requirement from snapshot definition/publish. Permit a
   snapshot-published version without export job/generation/storage/object
   counts; retain current materialized shape checks. No fake empty artifact
   placeholder. Logical version publication requires verified source retention
   and a real authorized read route, not a fake export. Snapshot query and
   ordered resumable split capabilities are separately admitted.
2. **One proven direct cohort:** first verify the exact retained source and
   ordinary authorized Native/Flight query. Then freeze a canonical split plan
   and demonstrate ordered within-split replay before enabling that capability. Introduce a versioned split cursor on the existing
   SDK, not a second transport/runtime. Bind V170 generic read admission before
   dispatch. If stable order is unproven, do not advertise resumable splits;
   ordinary version-bound relational reads may still be available when proven.
3. **Shared realization retirement:** move current Training-specific cleanup
   markers (`artifact_build_outputs.training_reclaimed_at` and
   `JdbcTrainingArtifactRetirement`) into generic generation consumer/reclaim
   authority. Existing materialized rows/receipts migrate without weakening
   exact backend-version proof; unresolved legacy receipts remain held.
   Reuse ordinary query journal participant drain rather than duplicating
   worker-specific leases; keep a thin dataset-version admission link so
   retirement and read admission serialize atomically.
4. **Qualification:** require actual independent Coordinator/Workers, real
   retained source, process restart/replay, fixed multi-rank/worker coverage,
   unknown-count streaming EOF, empty/deleted/filtered cases, policy change,
   source head advance/drop/recreate, overlapping cancel/expiry/retirement,
   stale owner and exact GC proof. Compare scan-only vs materialized bytes,
   startup latency and replay cost; no performance or release claims without
   measurements and full hosted CI.

The minimum coherent implementation is a real versioned query for a retained
source, with explicit materialized support. Add resumable splits only with
separate execution evidence; neither an enum alone nor a renamed Arrow export
is a functional direct snapshot read. A normal snapshot SQL stream is useful without a resumable-split
contract; it must not advertise a training order or checkpoint guarantee.


### Protected physical source compilation

Private retained-source qualification uses the query pipeline's single protected
compiler with an immutable vector of server-observed `ConnectorReadSelection`
values. The selected source names, explicit snapshots and SDK schema evidence
must cover exactly the requested physical vector; ordinary discovery, named
reference overrides, metadata relations and materialization substitution are
not part of that scope. The normal policy and optimizer passes still apply.
The current query owner, current catalog deployment identity, table ownership
when applicable, and table access checks continue to fence the compilation.
The compiled scans must retain the original selections, not a later current
version. An authoritative format observer must still verify its selected
publication and retained owner before split or row access; compilation is not
a publication or a pin. A selected vector is not a cross-provider atomic
transaction cut, and this private compiler does not enable Native dispatch,
public Paimon OSS discovery, or Flight result delivery.

### Private authoritative Paimon enrollment

A new private authoritative V215 table is registered from the original admitted
foreground CREATE TABLE statement, not a separate caller declaration or tenant
string. The live Coordinator statement reservation and its immutable SQL,
principal and tenant are rechecked on the same PostgreSQL transaction as the
current catalog and CREATE privilege. The original SDK seed, exclusive root,
stable MANAGED TableControl record, name reservation and normal invalidation
commit together or not at all. Existing names are never replaced by this port;
unqualified SQL clauses and historical roots without a stable registration are
not inferred or backfilled. This private create operation does not expose a
public DDL or ordinary serving catalog.

The private multi-source qualification service opens its real query-operation
permit before observing any source. It uses V215's exact accepted Paimon
metadata observation with the current tenant-visible durable catalog
deployment, without requiring or inventing an ordinary OSS/S3 Paimon
connector handle. Ordinary retained formats still use their current
connector-owned selected read resolution. Exact source declarations and
physical identity, current authorization and the protected compiled source
set are required before the existing V177 logical definition and canonical
member holds are atomically enrolled. The Paimon observation is checked
again before that enrollment; it does not add a pin or read any object bytes.

A Paimon-containing candidate initially records a private DEFINED metadata
version with ABSENT holds. The separate internal qualification uses the same
authenticated protected compile and V177 reservation and confirmation
transaction for the canonical members. The original V180 owner retains the
accepted Paimon publication; the existing V193 receipt covers the immutable
per-source file selections. A PREPARING metadata lease reopens the same
coverage under its real query owner and the common stage planning budget.
It has no ACTIVE admission, public publication, data ticket, or Native
dispatch. Uncertain acquisition and retirement use the existing V208 member
claims and require a positive terminal owner result after real query drain;
an unattempted version does not manufacture a release acknowledgment.

Foreground policy capture also uses the ordinary PostgreSQL authorization
pass. Only the authenticated selected compiler supplies the exact V215
deployment, tenant, and physical source identity. The policy snapshot and the
same joined TableControl owner must agree; a mismatched or unbound policy
fails closed before the definition or any pin is created. Ordinary serving
catalog and metadata relation checks remain unchanged. A historical Lance
selection can use its
positive immutable physical table identity and exact typed declaration
without claiming format field IDs that the connector has not established.
The protected schema verification is unchanged.

V227 makes the private retained-metadata declaration explicit in the current
catalog descriptor and immutable V35 history. All prior declarations remain
SERVING, including an ordinary Paimon descriptor that cannot load a serving
object-storage connector. Only an explicitly private declaration is verified
by the installed authoritative host during metadata startup and reconciliation;
its revision identity is never a serving handle or ordinary catalog listing.
A changed current revision must be reverified before a protected exact selection.
Ordinary invalid startup still fails; private mode never enables public catalog
admission or the complete Native/Flight data-read path.

A new private singleton Paimon Dataset can use this same internal
qualification without enrolling an unrelated second source. V231 requires an
explicit immutable private singleton definition, derived only from the
verified V227 Paimon deployment and exact protected SDK selection. The
original accepted V221 inventory, V215 schema, V35 deployment revision and
V180 owner independently fence the same V177 member and V193 receipt. The
singleton uses separate manifest and coverage digest domains but existing
multi-member receipt bytes are unchanged. Its only read handoff remains the
private PREPARING metadata lease and existing whole-query retirement; public
publication, public read activation, Native task dispatch and Flight delivery
remain gated. Ordinary single-source Iceberg and Lance qualification and
historical lifecycle evidence are not reclassified.
