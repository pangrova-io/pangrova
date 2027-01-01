---
title: "Dataset version and read strategy ADR"
description: "Logical dataset versions, qualified streaming reads, and optional shared materialization"
---

# ADR: Logical Dataset Versions and Explicit Read Strategies

Status: architectural direction and draft implementation, not production
qualification. The current draft separates explicit materialized reads from
ordinary reference snapshot SQL reads for retained Iceberg, accepted managed Lance,
or accepted Paimon snapshots in a serving Pangrova catalog on versioned S3.
A read-only Dataset source query can combine authorized scans with a top-level
`UNION ALL`. Publication compiles every branch under the query owner and checks
the resulting scans against the declared source snapshots.

### Pinned managed Iceberg reads

For an ordinary Dataset read the Coordinator requests the retained table UUID
and exact positive snapshot under the original Dataset version, source hold,
read lease, manifest, execution and acceptance. MetaServer verifies the
current subject and grants before returning the historical object inventory.
The client checks the complete echoed selection, native membership digest,
original provider versions, complete readable columns and absence of filters
or masks. Missing evidence or a changed lease prevents dispatch. The Worker
must validate the same original task. A fresh table lookup or an ordinary
append grant cannot replace the retained inventory.

### MetaServer version ownership

The deployed catalog uses one Dataset owner for SQL, read admission and maintenance.
The primary key contains the authenticated tenant, catalog, schema, Dataset name and
positive version. Its value binds the original definition and normalized plan, ordered
source holds, publication intent and execution records. MetaServer also indexes a
generation job by tenant and a data read by its global execution ID. A mutation checks
the previous revision and installs all affected records in one Raft apply. A snapshot
must contain the corresponding version for each index and all indexes for each version.

An external pin starts only after MetaServer admits its original intent. If its outcome
is unknown, a repeated request cannot issue another pin. The catalog can publish a
snapshot only after every source acknowledges the retained identity. A materialized
export binds its Generation job, dispatch specification and initial pages in the same
commit. A report must belong to the winning page before it contributes to the ordered
manifest or to an empty-result Arrow schema. Workers and object stores retain the data.

Snapshot operations can run independently of materialized export scheduling. Generated
inputs require the original generated-value publication owner. The current bounded
version record allows up to 16 sources and 64 read identities, with a combined 56 KiB
encoded limit. A request exceeding these limits cannot change a partial record. Larger
media rosters, retained managed-copy ancestry and derived media releases still require
independent qualification. A Stage object alone cannot prove a managed copy.

### Source ownership

Paimon protected file inspection seals the canonical receipt pages from the
catalog during the same pass that builds the bounded SDK lookup. It reuses the
COMPACT membership verification, without re-sorting the inventory. Inspection
still reconciles the complete SDK-selected snapshot and enforces its aggregate
inventory limits; it does not stream an unbounded SDK plan.

The Paimon multi-source path now requires exact accepted publication and retained
owner evidence for each member. The independent mixed-format Flight test remains
a qualification gate. External Lance registration remains unqualified. The reproducible
within-split streaming cursor below remains a target, not an enabled contract.
This decision supersedes the requirement that every Dataset publication copy
its projected rows into Arrow IPC.

For a receipt-backed Iceberg table, retention records the Dataset owner against the accepted
publication. The connector verifies the exact snapshot, table identity, and catalog session before
pinning or releasing it. The Dataset lifecycle selects the Dataset source-hold provider after
checking enrollment. General snapshot pins retain their separate contract. For Paimon, both the independently inspected and planned selections must
identify the same physical owner, schema and snapshot, including when planning wraps a read handle.

Snapshot reads pin the physical source incarnation and exact version. Managed Lance
binds the accepted membership and manifest digest; compilation and split enumeration
must agree. A same-name replacement cannot satisfy the original read. Retiring the
original Dataset can release only that incarnation’s hold, after its retention and
reader-drain barriers. Session/clock-dependent SQL does not qualify for replay.

The internal ordinary Lance OSS partition candidate keeps enrollment separate from
physical verification. Enrollment records one exact catalog-declared publication
in the existing immutable Dataset definition; it neither holds nor reads data.
Publication uses the existing Dataset hold owner and checks the accepted ordinary
Lance write seal and exact OSS route. It must reopen the same manifest through a
separately qualified Native Worker, even when resuming an already acknowledged
hold. A positive version with no partitions is valid only when that Native
observation confirms the accepted zero-row manifest. The candidate has no
ordinary SQL or public Dataset description, publication or read route.
A successful local component check is not proof that OSS publication and
Flight checkpoint recovery work end to end.

A materialized Dataset has an order only for the rows of its published export.
The durable export must match the complete enrolled source-version map, every
confirmed retention owner, the protected dispatch, and the exact output schema.
Range reads resume within the immutable output objects. The Coordinator
rechecks every retained input and its current authorization before binding
the protected export, at scheduler restart and during publication recovery.
A single-source export binds its destination through the deployment retained
with that source. Physical manifest discovery and split planning check each
source against the tenant-visible MetaServer catalog projection, the active
connector handle and the original deployment fingerprint. A stale handle
cannot keep a replaced catalog eligible for a read. Authority failures
propagate to the caller.

For a materialized vector of two to sixteen sources, the connector must
authorize the selected snapshot for `MATERIALIZATION_INPUT`. An ordinary
managed Lance table on versioned S3 can declare this use only for the exact
historical table, manifest membership and storage revision scope. An empty
table definition, unscoped membership, realtime table, managed Blob table
or OSS selection cannot supply this declaration. A single-source export
cannot dispatch a retained partition because only the vector scheduler
prepares the original source receipts. The Paimon path checks its retained
publication and enumerates the accepted files under their original owner.

For a grouped export, the planner can place a hash exchange directly above
a protected `UNION ALL`. The allocator checks that each branch reads a
distinct retained source and assigns each split once. Every producer executes
the original union and exchange with the compiler's partition count and keys.
The consumer groups rows from the resulting partitions. This allocation
does not qualify the producer for single-branch physical reads.

Private qualification and public service have separate admission rules.
Public materialization requires an exact S3 destination, an independently
[signed deployment](../configuration/coordinator.md#signed-dataset-deployment)
for terminal export, intermediate compute and public range reads for the
same format set, and a live Worker matching each role. A plan with local
compute reads also requires a positive
`coordinator.training-dataset.source-read.max-bytes-per-task`. The
Coordinator checks the release, destination and compute budget before
acquiring durable source holds. Worker selection is checked at dispatch. A private publication cannot be reopened through the ordinary API.

The completed candidate's ordered output can now enter the same Native
materialized range reader through an internal, process-selected admission
mode. Page planning reopens the exact generation manifest, validates the
complete retained input vector, current storage authority and bounded object
ranges, then builds the normal TrainingReadDetail leaf. The private qualification role identifies materialized reads separately. It reuses
the ordinary data-reader state transitions, Worker resource grant, result
acknowledgement and physical drain lifecycle; public multi-source leases and
metadata-only qualification leases remain distinct and unchanged. SQL/REST/Python public routes cannot select that internal mode.
The Coordinator qualification launcher inspects retained holds and terminal read
receipts through the original statement service. Independent Native execution and
Flight delivery require separate evidence.

The independent Native CI qualification now selects
`IndependentMaterializedDatasetE2ETest`. It uses the verified packaged role
classpath and a test-only Coordinator launcher, real Iceberg snapshots, the
ordinary generation workflow, two independent Native Worker processes and the
real Flight client. It compares the complete result against a retained four-row
input vector, reopens a bounded ordinal range from the same output digest, and
observes physical DRAINED receipts including an unconsumed stream close. The
ordinary public route remains unavailable for the private vector. This is an
acceptance scenario, not a claim of a successful run on every provider or a
public materialized-vector capability.

An independent reconciliation sweep handles expired data readers. A new
Coordinator does not require the original process's in-memory reader map:
it discovers due PREPARING/ACTIVE data leases by immutable deadline and
read identity, checks the exact version and read owner, and persists
CLOSING before requesting ordinary cancellation where no local registration
is available. Public and private materialized data readers share this normal
lifecycle; metadata-only qualification remains separate. Expiry is not a
physical drain receipt and cannot release a retained source or generation.

The reconciliation sweep reopens a lease by its execution ID and checks tenant,
source privileges, Worker identity where applicable, expiry and the execution anchor
under one MetaServer read view. The original deferred scope records the column and
row policies used to compile the publication. A definitive denial records CLOSING before issuing cancellation.
A policy denial is not a physical drain receipt, and a process restart can
replay the recorded close. This is periodic revocation observation, not
retroactive revocation of bytes delivered before cancellation.

The export planner reads the current
storage profile from the same registry as SQL and the Files API. Each
external Stage media check uses the selected FILE authority for tenant
membership and permissions, the original Stage identifier and revision,
and the original profile incarnation and revision. A recreated name does
not restore the old identity. Missing access or an unavailable authority
stops the check before it can issue a new Worker grant. Generation publication
requires the separate fenced Generation service.

For external Stage media, the internal FILE retention proof binds the
authenticated original Stage and profile revisions, exact S3 object version,
extent, content SHA-256, and fixed retain-until horizon in one signed
operation. The Worker verifies provider-enforced compliance retention and
streams the bounded exact revision to verify its bytes. The response contains
metadata only. Ordinary FILE grant endpoints cannot issue this operation.
With the independently qualified Coordinator setting
`pangrova.dataset.external-stage-media-qualification` enabled, a single-source
SNAPSHOT definition can declare up to eight `external_media.members` within
the bounded inline proof work budget. Every member records its original Stage
and profile revisions, exact object version, whole-object SHA-256, and half-open
interval. The original Dataset publication stores a checksummed proof root
in the same transaction as its `PUBLISHED` decision. Exact replay reopens the
original root and does not refresh its object version. Provider proof by
itself does not grant consumer access or allow the engine to delete an
external object. The separately admitted REST window (at most 64 KiB) checks
the original Dataset manifest, media root and member interval. It evaluates
current Dataset and Stage permissions again after exact-version Worker I/O
and before delivery. Nonempty row filters or column masks prevent raw media
delivery. The Python `pangrova.dataset_external_media` entry points verify
the server's exact window digest and do not fall back to a current version.
These checks cannot revoke previously delivered bytes. Large paged manifests,
native external-media Flight delivery and managed-copy retirement remain
separate capabilities.

An ordinary public multi-source SNAPSHOT may additionally declare the exact
`external_media_sources` JSON object: each inline media member ID maps to one
original qualified source ID present in `source_snapshots`. All declared
members must appear exactly once; no extra or foreign source is allowed.
The existing `source_consistency` version-vector evidence remains mandatory.
Publication uses the original Dataset transaction and all exact source holds
and Stage version/retention proofs. Every source, even a label-only source
without media, must have current independent untransformed SELECT authority.
Metadata exposes the mapped `sourceId` per member for this multi-source
contract, and the SDK rejects missing or foreign IDs. The association is
producer-declared, not independent physical row provenance, global atomicity,
or a substitute for per-source retention or Stage authorization. Managed-copy
and derived media still require their original narrower contracts: an inline
multi-source cohort cannot be used as a derivation ancestor.
The original singleton wire and historical definition identity are unchanged.

For the ordinary paged multi-source SNAPSHOT variant, the same immutable
`external_media` header commits the original ordered Merkle declaration.
Instead of a large inline `external_media_sources` map, each declaration
page includes `sourceAssociations` (one exact qualified source ID for every
member on that page). The original leaf digest includes this map; changing
the source assignment, replaying a different version, or omitting one
mapped member cannot preserve that leaf. Both admission and the original
database membership/proof owner check the exact frozen source vector.
The server reopens only the original retained page, revalidates all source
holds and independent current permissions, and returns each member's
`sourceId` on discovery. The existing bounded SDK page/window API applies.
The optional field is absent from the legacy singleton wire, preserving
its original byte-level commitments. Managed-copy declarations are excluded
from this multi-source cohort. A raw paged multi-source original may be a
data ancestor of an independently retained singleton Iceberg paged derived
output only under the current complete authority contract below.

For an existing qualified publisher session and a nonempty member, the
SDK reads the first bounded interval without receiving a storage locator:

```python
from pangrova.dataset_client import get_snapshot_dataset_manifest
from pangrova.dataset_external_media import discover_external_media, read_external_media_window

dataset = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
retained = discover_external_media(client, dataset)
member = next(item for item in retained.members if item.length)
data = read_external_media_window(
    client, retained, member.member_id, offset=member.offset, length=min(member.length, 64 * 1024)
)
```

For multiple intervals of the **same** retained member, issue one bounded
request instead of multiple round trips. Results follow request order, and no
partial response is returned if an interval, original receipt, or current
authorization fails. Only overlapping or consecutive intervals are combined;
a batch never reads an unrequested gap, crosses a member, or changes original
storage identity.

```python
from pangrova.dataset_external_media import ExternalMediaWindowRequest, read_external_media_windows

member = next(item for item in retained.members if item.length >= 2)
left, right = read_external_media_windows(
    client, retained, member.member_id,
    (ExternalMediaWindowRequest("left", member.offset, 1),
     ExternalMediaWindowRequest("right", member.offset + 1, 1)),
)
```

The API permits at most 32 intervals, 64 KiB per interval or coalesced Worker
read, and 256 KiB of returned bytes (overlapping requests count separately).
The single and batched HTTP routes share per-Coordinator in-flight response
limits: 2 MiB per authenticated tenant and 16 MiB total, charging requested
payload bytes plus 1 KiB per interval. Admission counts pending Worker
operations and bodies still being delivered, independent of the media cache.
Requests over budget receive HTTP 429 with `Retry-After: 1`. A charge is
released only after the read has settled and HTTP delivery has completed or
disconnected. Once the HTTP layer observes a disconnect, the read starts no
new Worker windows and does not deliver the reply or cache a window returning
after that signal. An already issued, bounded Worker window stays charged
until it returns or reaches its existing deadline.
These are logical response-byte limits, not JVM heap estimates.
For up to 32 intervals across independently authorized members of this same
frozen Dataset root, pass ordered `(member_id, ExternalMediaWindowRequest)`
pairs to `read_external_media_members`. Request IDs are unique across the
whole batch. The Coordinator verifies every requested member, range and Stage
before opening any Worker stream, rechecks current authorization before
delivery, and never merges requests across members. Neither API exposes
provider paths or speculatively prefetches across members. The batch
response is `application/vnd.pangrova.dataset-media-windows`: the eight
ASCII version bytes `PGMW0001`, a four-byte unsigned big-endian metadata
length, UTF-8 JSON receipts (at most 40 KiB), and raw slices in receipt order.
Each receipt has its member ID, request ID, absolute byte offset, length, SHA-256 and
completion status. The SDK exposes no partial results if a header, byte
extent, checksum or terminal receipt differs.

Repeated explicit reads may reuse an exact original Worker window for up to
30 seconds. Cache keys bind tenant, authenticated principal, frozen Dataset
manifest and media root, Stage and storage profile revision, immutable
object receipt, member, and exact interval. Every hit still obtains the
original signed authorization and rechecks the current Stage and Dataset
owner before delivery. The Coordinator limits charged payload and entry costs
to 512 KiB per tenant and 4 MiB total; this is an accounting budget, not an
assertion about total JVM allocations. A different root, subject, version,
or interval misses. The cache does not discover or prefetch additional data.
For a managed Stage copy, discovery and delivery also rejoin the original exact
Stage winner to this Dataset version's still-held accepted source pin. A pin
held only by another Dataset version cannot keep the first version readable.
Releasing one version has no effect on a separate current pin. The read guard
does not authorize object deletion or treat a released Dataset pin as evidence
that older ordinary table snapshots no longer refer to the winner.

A retained external-media Dataset can add an immutable
`external_media_quality` policy to its definition. The policy must name every
original member exactly once, with an explicit business group and split:

```json
{
  "revision": "episode-split-v1",
  "allowedUses": ["TRAINING", "EVALUATION"],
  "minimumCounts": {"TRAIN": 1, "TEST": 1},
  "assignments": [
    {"memberId": "camera-train", "groupId": "journey-1", "split": "TRAIN"},
    {"memberId": "camera-test", "groupId": "journey-2", "split": "TEST"}
  ]
}
```

Before the original SNAPSHOT publication is committed, Governance evaluates
the **Worker-proved** roster. Duplicate exact content/range, a business group
shared between splits, overlapping intervals of the same proved content across
splits, empty media, and missing minimum split coverage all reject publication.
Changing the assignment changes the frozen definition; it does not amend a
published version. New quality-enabled publications also compare the digest of
each member's exact selected bytes, including clips copied into different
outer objects. Whole-object members reuse their original proved content digest.
Partial members reopen only the admitted retained ranges through the existing
Stage authority in ordered 64 KiB windows and stream SHA-256 over the actual
bytes. The sum of partial-range verification bytes is capped at 64 MiB per
quality publication; over-budget verification fails before any of these range
requests. This bound is additional to the original whole-object proof work
bound and does not restrict ordinary large-object Dataset reads. The quality
decision seals the resulting ordered member digest roster against the original
media root as `sliceDigestsSha256`. Historical decisions without this evidence
are not upgraded; replay retains their original meaning and receipt. The original proof-root transaction stores passing
metadata with the immutable definition, proof and policy digests, the
declared usage and measured split counts. An absent or mismatched decision
cannot publish a quality-enabled version, and retries cannot replace
an accepted decision. Old non-quality roots remain read-only and no approval
is synthesized for them. Allowed-use entries are policy metadata, not a substitute for authorization.

A policy may also declare overlapping `cohorts` in addition to each member's
primary business group. Each cohort has an `id`, a `kind` (document, episode,
drive, or reviewed near-duplicate), an `evidenceSha256` covering the external
review, and the exact original `members`. Supply the reviewed candidate groups
from your independent workflow; this does not run a similarity model or replace
its quality evaluation. Every member of each cohort must belong to the same
split. The Coordinator and the proof-root authority
reject cross-split or foreign membership even when byte digests differ. Missing
cohorts leave previous canonical policy bytes unchanged.

An executable small-image qualification is available in
`examples/python/multimodal_near_duplicate_review.py`.
Run it with Pillow installed and a private, frozen input directory:

```bash
python examples/python/multimodal_near_duplicate_review.py \
  --source-dir ./frozen-images --review ./review.json --report ./report.json
```

The input declares `generation`, an integer Hamming `threshold`, `members`
(`id`, simple PNG/JPEG `name`, and the exact original `sha256`), and
independently annotated `reviews` (`members`: exactly two IDs; `duplicate`:
Boolean). Review a sample independently of the candidate output so the labels
include misses. The report records all candidate pairs, model and decoder
versions, metric, generation, and precision and recall measured only on the
labeled pairs. Unreviewed candidates do not become cohorts, and a human-confirmed
miss must still be grouped. After review, copy its `cohorts` and
`similarityEvidence` into the existing quality policy for the same original
roster. The source binding commits all selected-byte digests and the
model/report identity, and the Coordinator compares it against independently
verified retained byte evidence before publication. The original proof root
still owns source versions and coordinates. The digest is not a signature or
proof of an independently run model. Do not reuse the report after changing
the reviewed bytes.

This reference dHash is limited to small still images. Its re-encoding example
also intentionally demonstrates a collision and a transformation it misses.
Its measured precision and recall are neither vector-index recall nor a
production qualification of the model. Decoder quality and independent release
sign-off remain separate checks.

The existing authorized retained Dataset reader can retrieve the exact
metadata-only passing decision with
`get_external_media_quality(client, retained_media_manifest)`. It returns
the bound definition/root/policy digests, allowed usage and split counts.
This is not a byte grant or a general quality report for failed candidates.
A version without an original passing decision returns a missing response;
an inaccessible, expired, or changed original Dataset does not return metadata.

A successful ordinary external-media read records one source identity through
the existing query lineage owner: its logical Dataset name, exact Dataset
manifest, exact media root and a digest of the ordered proved slices. The
lineage contains no raw bytes, client correlation IDs, raw member names or
storage coordinates. It records what was actually read, not other declared
members or an uncompleted candidate.

An external-media version can attach an immutable
`external_media_derivation` recipe to its definition. It names a different
already published original input in the same authenticated tenant by
catalog/schema/Dataset, version, Dataset manifest SHA-256 and media root
SHA-256. The recipe also fixes the processing program version/digest,
parameter digest, optional model digest, output schema digest and the
complete map of original output member IDs to expected SHA-256. A new
derived release exposes each entire non-empty output object (offset 0 and
length equal to its original proved object size); an output digest cannot
qualify another slice of that object. The public CREATE and independent
Worker-proof publication checks enforce the same extent. Original input
members may still be bounded slices; existing historical definitions and
receipts retain their original canonical identity.

Before publication, Pangrova authorizes the original input independently,
rejects an output retention horizon beyond the input's, checks the original
root, and compares the observed output schema and Worker-proved digests with
the recipe. Inputs are checked again before the original publication commits.
This records which program/version and inputs the submitter declares; it does
not execute an external program or independently certify an external review.

For an already-published native ASYNC embedding column, a recipe can also
name its exact generated-value receipt with `nativeGeneratedValue`:
`artifactId`, `generation`, `sourceId`, `sourceSnapshot`,
`manifestSha256`, `targetColumn` and `modelSignatureSha256`.
The existing generated-value owner must resolve the single primary source
and its retained direct-projection VECTOR column, complete source split
coverage, original dispatch model deployment digest and signature, ordered
input columns and physical row-locator contract. Admission, fresh publication
and data delivery fail closed on a missing or unauthorized original receipt.
Recipes without this optional contract retain their earlier external
derivation semantics and are not upgraded to native model evidence.
The native-generated derivation form is denied by default. A valid original
generation is necessary but insufficient: only an explicitly enrolled,
independently signed private witness role can authorize the same original
fenced Worker read. The actual immutable per-row input witnesses must be
returned and reconciled with the independently observed Stage selected-byte
roster at creation, publication and data delivery. No provider call, ordinary
generated read role or submitter-provided digest substitutes for this proof.

The frozen deployment version and model signature authenticate Pangrova's
declared execution contract; the OpenAI-compatible HTTP provider does not
independently observe model weight bytes. In the hosted Ollama qualification
fixture, the separately prepared immutable image is verified against the
actual manifest and every referenced blob before the model is invoked.
That test-only evidence does not qualify third-party or mutable production
endpoints. A production deployment must supply its own independently trusted
provider artifact/serving identity before claiming exact model weights. Local
MinIO and OSS SDK wire fixtures exercise versioned paths; neither establishes
a production cloud deployment or a completed hosted acceptance by itself.
The existing annotation controls can restrict a derived release to specific
approved revisions. Subsequent withdrawal blocks further protected media
delivery along that data lineage without mutating or deleting its immutable receipts.

Set the recipe's `supersedes` to `null` for an initial derived version. For a
revision, set it to the same logical Dataset's earlier published version
and its exact manifest and media root. The original proof-root transaction
permits one initial derived revision and one direct successor per
predecessor. Concurrent successors cannot overwrite each other or replace
previous proofs. The recipe may still refer separately to a different
immutable Dataset as its input.

For a trusted local example with the already prepared derived definition and
exact predecessor receipt, the original SQL admission and publication are
used without any special write route:

```python
import json

version = 2
payload = json.dumps(derived_definition, ensure_ascii=False).replace("'", "''")
client.execute_update(f"CREATE TRAINING DATASET lake.training.labels VERSION {version} AS '{payload}'")
client.execute_update(f"PUBLISH TRAINING DATASET lake.training.labels VERSION {version}")
```

Use the authorized catalog, schema and original proof receipts in place of
the example names. A successful revision preserves older retained versions;
it does not independently approve labels or store their payload in the
Metastore.

For a bounded incremental example, use `examples/python/multimodal_derivation_plan.py`.
It uses one exact DAG for planning and execution. Each source supplies its
pinned Dataset manifest, calibration, annotation, purpose-policy identity and
the SHA-256 of its exact input bytes. `RetainedMediaInputs` uses the original
Python Dataset media endpoints and rechecks the authority before returning an
execution. Its application-owned policy check is additional, not a replacement
for Dataset and Stage permissions.

Run `execute` with previously verified immutable receipts to reuse only exact
transcripts, then run an independent full pass without prior receipts. The
example validates every retained input or reused output it actually reads,
compares the two complete results, and refuses mismatched candidate, transcript,
schema/recipe evidence, or output bytes. Supply an authorized registered
computation, not a caller-provided executable. The local regression changes
calibration and annotation separately, runs incremental SQL against a distinct
full recomputation, and checks that unaffected outputs stay reusable.

After staging outputs through the original authorized write workflow, use
`publish_verified_outputs` with the prepared Dataset definition. Set
`parametersSha256` to the execution's pinned candidate digest, which includes
the source and job identities. The recipe's original Dataset manifest must be
an actual input referenced by the verified computation, not an unrelated or
unused release. The helper checks the complete qualified output
roster, including its full object sizes and extents, before issuing the original
CREATE / PUBLISH SQL with stable request identities. A hash that matches the
object is insufficient if the member exposes only part of the verified output. The Coordinator still independently verifies source authority,
approved annotation receipts, output schema and Worker proofs. On an ambiguous
reply, inspect the same version before making a new submission. This example is
bounded to 64 MiB of measured work per run and is not a production-scale result.

Ordered output metadata also has an explicit typed-provider candidate
contract. An OSS candidate retains its original OSS route/key/version
receipt through the canonical ordered generation report and durable page
acceptance. It does not reuse the S3 version field. The Native ordered
writer projects the original scoped provider acknowledgement, and the
Training Read operator uses the same typed authority and existing scoped
artifact cache. A published empty materialization carries the same top-level field metadata as a Flight result,
including each projected column's zero-based `pangrova:result:ordinal`.
The cache binds the complete original receipt, generation
root and catalog scope before exact-version read or reuse. Typed OSS
artifacts use the existing bounded provider transfer rather than an
unversioned filesystem read. The private materialized-vector planner
binds output storage to the explicit Dataset destination catalog, independently
of the canonically ordered source vector. The target must have its own current
tenant-authorized serving deployment; its configured artifact root must be a
strict child of the target warehouse. Deferred authorization retains target
ALTER and each compiled source SELECT. The source vector, split enrollment and
snapshot pins remain bound to the independent source deployments. Existing
issued authorities can only reopen the exact recorded catalog, not adopt a
new destination. The ordinary public materialized path keeps its existing
source-warehouse contract; no new source or public capability is admitted.
For a local warehouse, the Worker resolves the original tenant and catalog revision for artifact output and direct range reads. It checks each generation root against that warehouse and each object against the generation root before JNI. Source scans and connector writes still acquire their own catalog binding.
Its durable report sink reopens the exact terminal binding before
projecting the original receipt; its range plan preserves the same typed
version through the direct-read carrier. The private Worker owner must be
installed explicitly in-process and leases only the declared artifact
route, never an ordinary OSS source or connector write. The ordinary
bootstrap and public Dataset path remain unchanged. Independent Native
SDK execution uses a separate Linux Release qualification build with the pinned
official OSS SDK linked. The isolated test Worker installs the existing private
artifact owner before startup, retaining ordinary source gates. It reads the
published version through actual Flight after an independently observed newer
object revision is written by the official Java SDK. The fixture verifies the
original Native output receipt, exact bounded historical GET and physical reader
drain. The test's ephemeral HTTPS CA is provided only through the Worker-process
deployment trust bundle, preserving mandatory peer/hostname verification.
The isolated classifier and its runtime manifest are not the production image
or its ordinary serving admission. Hosted execution must still pass. The typed artifact
retirement path joins the existing immutable output seal and retains the
provider's exact absence observation. It requires both source releases
and reader/execution drain after the retention deadline, uses bounded
provider digest verification and exact historical-version deletion, and
never synthesizes an OSS version into the S3 field. Unpublished successful
page receipts retain their original ordered report. Local official SDK/TLS
and PostgreSQL retirement qualification preserve a separately written
replacement version, but they do not prove the independent Native writer,
real cloud capacity or full Dataset serving path.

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
| Public SNAPSHOT, two to sixteen sources | Reserve the members together, confirm every connector owner, then commit the full physical vector and its manifest in one publication transaction. | The ordinary read reopens the same compiled selection after checking every member, current authorization and owner. |
| Private qualification, two to sixteen sources | Reserve all authorized intents and record each confirmed owner independently. | Only the private metadata qualification lease is available. |

For a public SNAPSHOT read, the Coordinator prepares the exact read lease before
dispatch. When ordinary SQL publishes its Flight endpoint, the Coordinator
activates that lease under the current execution fence before returning the endpoint.
Whole-query retirement supplies the physical drain proof after streaming.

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

A retained selector binds the V178 accepted catalog publication, permanent write
receipt, immutable SDK request, sealed membership and reference revision. V180
admits an exact tenant-scoped retention owner. Revocation tombstones that owner
even if acquire never acknowledged, including after a same-name catalog
replacement; it never deletes the permanent publication objects or SDK tag.
The private format adapter attaches a permanent tag only after validating the
exact SDK request on an already exclusively owned main-branch table. Reserved
physical tags cannot be altered through ordinary tag/rollback commands.

The V215 authoritative host reopens the original accepted schema and file
selection through its admitted immutable SDK input. Before an owner is reserved,
metadata-only observation selects exactly one requested snapshot and revision in
the current tenant-visible catalog incarnation; the SDK declaration is derived
only from the accepted physical root and immutable initial schema bytes. It
does not open a provider, observe data, reserve a hold or estimate physical work.
Owned inspection joins each SDK file candidate to its persisted membership
ordinal and current catalog declaration under V180. It reconfirms the owner
before returning; an interrupted inspection is not complete coverage.

The existing immutable connector read selection retains SDK schema IDs/options
and the accepted physical root UUID, publication identity, reference revision
and fingerprint in the V177 source-member receipt. Reopening does not discover
a current table handle, acquire a new tag, or select a different version. A
revoked owner or same-name replacement cannot reopen that reference. V193
per-member planning verifies this physical identity and the canonical descriptor,
not just the source token. Selected declarations and compiled scans are not
themselves source-retention or execution receipts.

The narrow ordinary-file planning cohort is append-only Paimon Parquet without
merges, delete vectors, external files, sidecars or schema evolution. It
prepares an immutable typed Native descriptor with exact object revision,
physical rows, schema ID and canonical partition values, deployment and
physical declaration. The sole `paimon-retained-source-v1` table-root profile
preserves the original storage scope. Under the original owner lock, the
retention authority admits only the exact membership row. The private Worker
range adapter reconstructs this route with its admitted local deployment and
checks the scope before bounded exact-version I/O; no alternate prototype
route is installed.

Actual local PostgreSQL and the official Paimon SDK verify retained historical
data, restarted owners and descriptors across three accepted publications,
including isolated S3 and OSS provider fixtures. For a public single-source
SNAPSHOT Dataset the serving S3 catalog verifies the tenant's active managed table
and pins the accepted publication while holding the table name and registry locks.
The public read recompiles the historical query, checks current source permission
and starts an ordinary Native query. Its Flight result uses the original S3 versions.
Retiring the Dataset releases its own publication owner after retention and reader drain.
The V242 source-vector path extends the same retained serving-S3 contract to each
Paimon member, without inferring ownership from the vector. Mixed-format Native/
Flight acceptance remains required; OSS and physical GC remain outside this
contract.

### Shared member lifecycle

Every version enrolls one or more exact canonical members in its definition
transaction; no scalar prototype without this evidence can be opened,
published or retired by ordinary lifecycle. Holds are never guessed. V208
uses a durable member-owned release claim for both singleton and multi-source
retirement. After exact public/qualification query drain, materialized read
drain, terminal export and immutable manifest retirement, each member receives
a stable claim for confirmed unpin or terminal revocation of uncertain acquire.
Connector operations run outside the MetaServer state transition. Recovery
matches each claim to the original Dataset key, member, owner and pin phase.
It rejects an acknowledgement for another member, a reused claim ID or a
change from uncertain revocation to confirmed unpin. Release and artifact
reclaim require acknowledgements from every original owner. A never-attempted definition retires
without inventing a physical receipt; missing ACK evidence remains held.
Iceberg uncertain acquisition needs terminal revocation proof; Lance uses
its exact owner tombstone, including late acquire.

An ordinary managed S3 Lance member requires the selected connector's stable
row identity, direct read and scoped materialization capabilities. MetaServer
checks the authorized original version, schema, membership and manifest and
installs its reverse hold in the same commit as the member pin. Only that
confirmed member skips the external unpin. Its reverse hold remains until the
final retirement transaction after all members and any export have drained.
For an S3 Lance intent that never entered, the committed RELEASING phase
fences future permits. That original INTENDED state alone proves that no
external pin could have started. An ENTERED member without an ACK still
requires terminal revocation from its original owner.
An earlier external pin attempt, managed Blob, event history and OSS each
keep their own admission and release rules.

Multi-member preparation validates the persisted catalog/source map, each
member's current SELECT policy, exact owner, compiled selection and coverage
after compilation. Public snapshot preparation recompiles the immutable
version and rechecks the published manifest and authorization before admitting
the ordinary read fence. V239 records an explicit public mode at definition
time. Publication stores a canonical array of all member receipts in ordinal
order and binds their identities, schemas, catalog deployments and retention
owners to the manifest. Existing scalar manifests and private candidates keep
their original identities. A stale SQL confirmation is not a
physical pin. Incomplete, ambiguous or unpinned membership cannot fall back to
the primary source. The private candidate read fence admits only its metadata qualification.
Ordered split reads require separate execution and replay evidence.

The version vector is explicit per-source, for example `A@old` and `B@new`.
Independent later commits and mutable tags cannot replace either retained
numeric snapshot or its physical identity. New public multi-source Dataset
definitions require a `source_consistency` object containing:

- `kind`: `PRODUCER_ATTESTED_VERSION_VECTOR_V1`.
- `source_vector_sha256`: SHA-256 of the canonical `source_snapshots` JSON
  object (sorted keys, compact JSON, UTF-8, snapshot tokens remain strings).
- `producer_evidence_sha256`: SHA-256 of the producer's external evidence
  artifact documenting why these particular versions belong together.

The server checks that the reference covers this exact vector and freezes
both digests into the same Dataset definition and publication identity. It
does not fetch or independently verify the artifact or establish a globally
simultaneous snapshot, distributed transaction or atomic cut. All original
per-source authorization, publication and retention checks still apply. A
previously published root without the new field remains readable without
being rewritten or acquiring a retroactive attestation.

### Stable physical locator page qualification

The private physical-locator candidate uses whole-file Iceberg snapshot
Parquet and authoritative append-only Paimon whole-file Parquet on S3.
It requires a provider-acknowledged exact object version for the entire file,
the same authorized storage root/bucket, a current retained source selection,
and a deterministic single-source projection/filter. Paimon must provide its
original accepted membership, exact selected schema and full physical row domain;
merge, deletion vectors, schema evolution and dependent sidecars are outside this
cohort. Byte ranges, unresolved Lance logical partition memberships and OSS
physical cursors remain outside it. This does not activate public resumable reads
or assert independently completed Native/Flight qualification. A physical
cursor never treats a file path, Lance manifest counter or estimated row count as
a provider version.

The complete candidate split plan is content-addressed from the immutable
Dataset manifest/schema/protected plan, selected catalog/source, exact object
versions and full deterministic typed split bytes. The retained connector
supplies the shared exact-source descriptor with its original publication
receipt and table root already attached. The coordinator
validates and preserves that descriptor against the immutable source table root
before committing the plan, including an empty enumeration. The protocol owns
the narrow physical-locator receipt cohort; the coordinator binds the same
non-secret filesystem scope and source selection without hardcoding a format.
The planner cannot mint a revision from a current object lookup. Its version-scoped split identity cannot be restored as a path-only
descriptor or change to another revision. Candidate plan commitments created
before this typed identity are not reusable checkpoints. It reuses guarded
whole-object enumeration and the authoritative retained Paimon visitor. Paimon
metadata coverage preserves the existing candidate transcript; physical
enrollment consumes the rooted submission descriptor from the accepted member.
List order cannot change identity, while a changed
version, schema mapping, split descriptor or source selection changes it. It
has explicit descriptor, member count and metadata byte budgets. Preparation
visits admitted connector splits in bounded batches, validating and charging each
exact receipt before retaining it. Internal metadata discovery pages expose at
most 256 opaque ordered member identities and an exact-plan continuation; these
are distinct from application-confirmed row checkpoints. The plan is sealed only
after enumeration and connector close succeed; exceeding the budget cannot
continue qualification of the remaining source receipts or publish a partial
plan.

The private descriptor manifest contract uses the same canonical GenerationSplit
bytes and member identities, not another export generation. Sealed plans emit
exact ordered pages of at most 256 members and 1 MiB of retained descriptor
metadata. Pages carry the plan digest, ordinal, previous member identity and a
content digest; reopening checks the entire sequence, exact member descriptors,
total count and original plan commitment under a previously admitted source.
The in-memory total planning budget remains 64 MiB.

V282 separates whole-object and accepted-manifest partition identities during
private descriptor staging and durable replay. Whole-object commitments and
bytes retain their original domain. A partition belongs instead to the selected
Lance publication, physical partition ID and recorded row extent; the complete
canonical descriptor binds the manifest, catalog deployment and physical
schema. Several partitions can share an underlying carrier without aliasing
their locator identities. The persisted descriptor is unhydrated: projection
specific SDK requirements and original retained receipt selection remain
runtime operations. Durable preparation alone grants neither an execution
lease nor public partition cursor admission. The current public/private
whole-object serving cohort is unchanged.

The private Coordinator partition plan now uses the original managed-source
filesystem namespace and the same guarded retained connector iterator. Its
durable lookup, page-chain verification and metadata cursor are shared with
the whole-object plan. Preparing one partition page uses the current protected
projection/filter/keyset plan with the physical row-position field and asks
the existing Native partition receipt port for exactly the format-derived
carrier set. The candidate charges the original manifest and selected object
versions independently of unselected carriers, while retaining the same
logical partition identity. It neither persists the projection-specific
carrier subset nor advances consumer checkpoints. The connector's retained-
publication SPI returns the original accepted managed manifest independently
of its partition enumeration. The Coordinator
rechecks its selected source, schema, immutable manifest identity and filesystem
scope under the same held owner. A zero-partition accepted publication may
therefore seal an empty inventory without deriving a provider route from
absence of descriptors or issuing a read task.

The internal partition read now uses the same normal admitted query owner,
durable PREPARING lease, Worker issuance journal and cancellation/retirement
owner as the whole-object read. The page resolves the already bound Native
receipt authority, qualifies the live grant against the selected manifest
and object bytes, submits a normal read-only direct-result task, and activates
the original lease only after its actual Flight endpoint acknowledgement.
Closing or losing the endpoint preserves the retained source until ordinary
query retirement proves drain. No application-consumed position is inferred
from issuance, acknowledgement or retirement. The existing explicitly enabled
deployment-qualification endpoints choose the physical locator domain from
the authenticated retained source, rather
than requiring a second public cursor API. Their configuration remains
disabled by default; ordinary Dataset capability metadata remains unchanged.

V253 binds descriptor pages and their immutable manifest header to the original
published scalar Dataset row, logical manifest and durable source owner.
Streamed discovery freezes verified members before committing bounded pages
under a private PREPARING header. Only the final SEALED transition makes the
pages readable. A reader without a checkpoint can resume an expired frozen
build for the same authorized publication and storage scope. The coordinator
recomputes the ordered digest, checks the prepared header and continues after
the last committed member without enumerating the source again. The lease
timestamp fences stale writes and cleanup even when the build ID is unchanged.

The writer lease lasts five minutes after renewal. Routine cleanup gives
expired intakes one additional minute before claiming them. A live writer,
an incomplete member inventory or cleanup already in progress blocks takeover.
After cleanup drains an abandoned build, discovery can start again. Requests
carrying a checkpoint always require the original SEALED root.
Reopened pages use the exact sealed plan digest and previous member identity
under the existing lifecycle lock and authorization. No provider HEAD,
secondary retention authority or new read lease is introduced. Metadata remains
until the original source release is acknowledged after its ordinary read/drain
proof. V193's qualification receipt is still a coverage commitment and artifact
generation pages still belong to export jobs.

The private coordinator helper can persist and restore this bounded plan from
durable pages. It is not a public dispatch route; restoration still materializes
the bounded plan, and distributed large-scale planning, stable physical row
locator execution, Native/Flight acceptance and public capability remain separate.

Within one exact admitted object, the private plan prepends the Native physical
locator, applies an exclusive keyset predicate, and requests an ascending
bounded TopN page (no global ordinal or OFFSET). This first strategy may reread the
file on resume; neither random-access efficiency nor provider performance is implied.
A short or empty successful page proves
member exhaustion; a full page must be probed again. The application-owned
checkpoint persists that terminal marker using the same canonical versioned
opaque token in the Coordinator and test-only Python qualification. Restoration validates the
complete plan and member before resuming. Only a confirmed exhausted member
advances to the next canonical plan member; an empty plan or the final
exhausted member has no further read. The token is not a server receipt,
authorization or global row order. Physical gaps due to protection or
filtering are valid. The test-only reader verifies exact Arrow schema, strict locator
progress and the complete bounded page, including clean EOF and terminal success,
before returning a candidate checkpoint (memory is at most one bounded page
plus a bounded incoming Flight batch); the application still owns committing
that checkpoint. A crash before consumer commit safely replays the page.

After the Coordinator validates the [signed Dataset deployment](../configuration/coordinator.md#signed-dataset-deployment)
and the current Worker inventory, an eligible published source vector can
advertise physical reads. The Python dispatcher uses
`iter_physical_dataset_members` and `consume_physical_dataset_member`. It
persists assigned member starts separately from row progress. Each read opens
a fresh authorized client. Only a verified Flight page enters the application
callback. Commit output and checkpoint atomically, including empty terminal
pages. A restarted consumer can continue without retaining an earlier batch
or client. An exhausted member requires no further network work. The private
qualification routes cannot confer a public grant.

The internal page planner consumes the original retained file descriptor. Its
in-process position is the split plan digest, a member index in the committed
order, and the last confirmed physical row position within that member. For
example, a full page ending at position 17 resumes on the same file with
`position > 17`; a successful short or empty page starts the next member.
Preparing a page does not dispatch it or persist progress. No public snapshot
checkpoint or row order is promised.

For ordinary scans in a Native stage with qualified table names, each incoming
split is assigned by its complete source ID. Two catalogs may both have an
`events` table without sharing their scans. Repeated ordinary reads of the same
source each get their own occurrence of its assigned splits; scan-specific
overrides keep their own assignments. This routing rule does not grant an
independent physical paging cursor for multi-source queries.

Ordinary retained Lance snapshot stages derive each selected partition's
physical projection from its own final named ReadRel, not the overall query
output schema. A bounded stage-local qualified-source map covers existing
relational joins, set operations, aggregates and typed Exchange input leaves.
Upstream exchange rows do not contribute provider read columns for a local
scan. The Coordinator validates all applicable source projections before
receipt hydration and the Worker reconstructs that same map once across
its admitted catalog deployments. Repeated source occurrences still need
their own explicit occurrence identity. A retained Dataset with an applicable
original-receipt scan cannot silently use an unhydrated path when its exact
planner or receipt authority is unavailable. Other ordinary query modes,
unsupported provider/shape qualifications and public capability admission
remain unchanged. Actual Calcite stage planning and the scoped Worker
receipt contract are component evidence; packaged Native/Flight still
requires end-to-end qualification.

The retained Iceberg connector converts official SDK file-plan batches on
demand, keeping the exact original file view alive until enumeration ends.
It does not prebuild every execution descriptor before serving the first
batch. PostgreSQL streams the original membership rows in canonical byte
order into the existing membership seal and inventory instead of buffering
a second complete receipt list. The accepted membership and the stable Dataset
plan still have independent inventory bounds; scalable durable inventory
paging is separate from the row cursor and must not be inferred from the
connector's bounded batch API.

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

Ordinary versioned SQL can select a retained source or a published source vector.
Resumable split eligibility additionally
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

- The logical dataset version owns a durable retention hold on each selected
  source through the connector's exact `SnapshotPinProvider`. Every hold must
  be confirmed before publication. An uncertain acquisition keeps its durable
  intent for reconciliation.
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

The Coordinator verifies each accepted Native report against its issued
attempt and the original output projection. A published export must match
the complete ordered manifest, including zero-row schema-bearing objects.
The MetaServer record binds the job, source version, output schema and
release state. Each version permits at most 16 source holds and 64 reads.
The declaration and control payloads each have a 48 KiB limit. The entire
encoded row must fit in 56 KiB, so the count limits alone do not guarantee
admission. An oversized update fails without truncation.

The Coordinator selects at most 32 due versions in key order and four
outstanding export receipts per version. After a full page with remaining work, the
next pass runs one second later. An idle queue is checked once a minute.
A blocked version has a durable 15-minute backoff. Restart preserves these
deadlines and all acknowledged receipts. Publication has its own one-minute
schedule, independent of an active reclaim backlog.
For each selected S3 or qualified OSS revision the poll enters the
`DATASET` domain of `UnifiedGcCoordinator`. Only the original lifecycle
store can authorize this work. The store requires a retiring version past
its retention deadline, every source release acknowledged, all readers
drained and the export execution retired. An index or maintenance lease
cannot authorize it. Snapshot-only Datasets have no export revision to delete.

The reclaimer checks the exact original job, object, checksum and backend
version before provider access and again when recording the result.
A completed pass requires durable provider absence evidence. Prior absence
is acknowledged with zero deletions. Only absence observed after a delete
request counts as reclaimed. Replaying the same receipt is idempotent.
A different observation or absence reason cannot replace the first receipt.
MetaServer binds a deletion reservation to the exact provider, scope,
object key and version. A retained media reference blocks that reservation.
A reservation also prevents a new Dataset from acquiring that object version.
The recorded completion includes the provider observation and absence reason.
A lost response leaves the same original eligible for reconciliation.

Cancellation seals the work against new dispatch. Before releasing the source,
MetaServer checks the immutable submission, leases, issued attempts and their
completed Native reports in the same view. A confirmed count of zero means
nothing was issued. An unresolved attempt has no confirmed count and keeps
the source pinned. For a cancelled export, the Coordinator checks the confirmed
count and exact receipt set before reclaiming any output. No synthetic
manifest is created. The four-object limit bounds the provider work per pass.
The current implementation can still read the full original report cohort
while validating a page.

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

The local read-maintenance owner scans a fair ordered page of at most 256
admitted read identities per poll, with a soft 250 ms reconciliation budget and
a frozen upper key for each sweep. It obtains current public lease observations
for exact tenant/read keys in one bounded PostgreSQL query. Failed batch
lookups fall back to individually bounded observations; a failed or slow reader
does not restart every later reader at the beginning of the list. Independent
durable retirement recovery still runs every poll. Observed state does not
replace the exact query or physical task drain proof.

Marking that receipt DRAINED does not retire a published Dataset, release a
source pin, delete data or authorize a new read. Materialized reads still need
their exact physical task-drain proof, and private qualification receipts retain
their separate lifecycle. The public close operation continues to acknowledge
only intent; callers do not receive a premature physical-drain guarantee.

## Implementation and remaining acceptance

1. **Read strategies:** the single definition/catalog owner separates logical
   read-manifest identity from actual MATERIALIZED artifact identity. Retained
   Iceberg, accepted managed Lance and accepted versioned-S3 Paimon qualify for
   the ordinary single-source snapshot path. All three stream the selected rows
   without creating an export or generation.
   Materialized shape checks remain independent.
2. **Stable splits:** require a proven retained Native/Flight query, canonical
   split plan and ordered within-split replay before enabling a versioned
   cursor through the existing SDK. Bind generic V170 accepted-source execution
   admission before dispatch. Snapshot streaming does not imply stable order.
3. **Shared retirement:** move the remaining Training-specific reclaim markers
   (`artifact_build_outputs.training_reclaimed_at` and
   `JdbcTrainingArtifactRetirement`) into generic generation consumer/reclaim
   authority without weakening exact backend-version evidence. Held uncertain
   receipts stay held. Reuse ordinary query journal participant drain and a
   thin Dataset-version admission link to serialize retirement with read admission.
4. **Acceptance:** actual independent Coordinator/Worker processes from the same
   source, real retained data, restart/replay, fixed multi-rank/worker coverage,
   unknown-count EOF, empty/deleted/filtered cases, policy change, source head
   advance/drop/recreate, overlapping cancel/expiry/retirement, stale owner and
   exact GC proof. Measure scan vs materialization bytes, startup latency and
   replay cost. Local independent-provider fixtures are valid component
   evidence, not the complete packaged Native gate or performance proof;
   full hosted CI remains required.

A version-bound snapshot SQL stream is useful without a resumable-split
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

V215 registers a new private authoritative table from the original admitted
foreground CREATE TABLE statement, not a caller declaration or tenant string.
The PostgreSQL transaction rechecks its live statement reservation, immutable
SQL, actor, tenant, catalog and CREATE privilege; SDK seed, exclusive root,
stable MANAGED TableControl, name reservation and invalidation commit together.
It neither replaces existing names nor infers unsupported clauses or backfills
historical roots, and does not expose public DDL.

The private qualification opens a real query-operation permit before observing
sources. It uses V215 exact accepted Paimon observation under the tenant-visible
deployment, ordinary connector-owned resolution for other retained formats,
and the protected compiled selection with current PostgreSQL authorization.
Policy and the joined TableControl owner must agree before definition or pin.
The accepted snapshot observation is rechecked before atomically enrolling V177
members; a private Paimon-containing DEFINED version initially has ABSENT holds.
SQL reads and Dataset versions can hold the same accepted Paimon publication
independently. Dataset inspection and retirement require the canonical Dataset
member owner. Releasing that owner preserves any active SQL query hold on the
same provider versions.
A retained historical Lance selection uses its exact typed physical declaration,
not unproven format field IDs. The V193 receipt covers each selected file set;
the PREPARING metadata lease and V208 retirement use the shared member-owned
authority above. No ACTIVE admission, public publication, Native dispatch or
data ticket follows from a private selection.

V227 requires the explicit private retained-metadata declaration in the current
catalog descriptor and immutable V35 history. Prior SERVING declarations are
not silently converted. The authoritative host verifies private metadata at
startup/reconciliation and revalidates a changed revision; ordinary invalid
startup still fails. This is not an ordinary serving handle or catalog listing.

V231 also permits a private singleton Paimon definition without enrolling an
unrelated second source. Its exact protected selection and verified V227
deployment, V221 accepted inventory, V215 schema, V35 revision and V180 owner
independently fence the same V177 member and V193 receipt. Singleton manifest
and coverage digests are distinct from the multi-member domains without
rewriting existing receipts. The only read handoff is the private PREPARING
metadata lease under the existing whole-query retirement. Public publication,
Native/Flight admission and physical GC remain gated; ordinary single-source
Iceberg and Lance qualification is unchanged.

### Private independent source-vector locator qualification

A retained UNION ALL can independently page distinct named source occurrences only when the original
protected wire plan proves a single-stage, linear row-local branch for each source and an identical
output schema. Expressions without a structural replay proof, repeated named sources, nested sets,
joins and aggregates remain outside this private locator cohort. Ordinary SQL and materialized output
retain their respective roles.

Each physical occurrence is committed in compiler traversal order, independently of the retention lock
order: source revision, original catalog deployment and read identity, retained owner, exact storage
scope and protected one-branch plan hash. The existing durable manifest root commits this complete
vector, including empty sources. V312 qualifies staging uniqueness by occurrence ID while retaining the
real locator domain, key and revision. The ordinary scalar member format and commitment do not change.
The qualified external-media proof root stores up to 128 declared members in
immutable PostgreSQL metadata pages of eight members, with a fixed 64 MiB
total proof-work ceiling. Several clips share a whole-object proof only
within one publication, with the exact same immutable Stage, profile revision,
path, version, content digest, and requested horizon. Each clip still checks
its own range and current access. The 64 KiB read-window limit is independent.
A signed proof/window has a 25-second Worker budget before the caller's
30-second transport limit. Exact-version HEAD, GET opening, streamed bytes
and final delivery share the same remaining deadline. Unrelated FILE and
object-store operations retain their existing timeouts.
The original Dataset transaction seals every page
before publication; reopening verifies ordinal, cardinality, the page byte
checksum, and the unchanged canonical manifest root. Discovery returns one
page at a time; continuation requests bind the original media root and page
ordinal, and the SDK refuses a root change, duplicate member or unexpected
successor. The original root durably commits each ordinal checksum; metadata
and byte-window admission look up only the selected indexed page, rather
than reading the whole roster on each request. Neither this bounded
qualification nor metadata paging confers deletion rights. Larger manifest
intake and live object-storage qualification remain separate.

An optional `external_media.managedPublications` map associates a declared
member ID with the publication UUID returned by an already accepted Stage
FILE import. It does not import data or grant access by itself. The original
Dataset publication transaction requires the exact Stage winner, provider
scope and object version/digest, that same accepted Lance snapshot, and its
active original Dataset connector pin. Unqualified sources or invented UUIDs
fail. The same external Stage permissions and immutable media proof still
apply. This records managed-copy provenance; it does not make a selected
Stage winner eligible for deletion.

The existing bounded member index and application-confirmed checkpoint select exactly one original
occurrence; the real Native whole-object or selected partition path forms its result task under the
original retained read lease.

A public reader must additionally find a signed grant for the complete format set. Combining the
two grants `ICEBERG:LANCE` and `LANCE:PAIMON` cannot authorize a three-source read that needs
`ICEBERG:LANCE:PAIMON`. The client must also see the physical capability on the published version.
For example, if the selected Iceberg and Paimon snapshots each contribute the value `7`, the reader
receives both occurrences even if their table names and projected columns match. Use the member
identity and confirmed position to track progress. Deduplicating by the projected value loses data.

### Large, original external-media declarations

The paged declaration format `dataset-media-declarations-v2` keeps declaration
intake, independent Worker retention verification, proof commitments and
publication under the **same Dataset version and original retained source
owner**. Each request carries up to eight members and a bounded Merkle
membership path. The SQL owner processes one verified page per publication
call; a version remains `PUBLISHING` until its complete original proof tree
is atomically sealed. Restart resumes the durable next page rather than
reopening or substituting earlier source versions.

For an authorized producer, provide globally ordered, exact Stage member
declarations (the same member objects as the existing inline syntax), then
prepare the root and upload only bounded metadata pages. The local producer
stores its temporary commitment nodes on disk and never loads the entire
member roster into memory.

```python
import json
from pangrova.dataset_media_declaration import (
    build_media_declaration, append_media_declaration, publish_paged_media,
)
from pangrova.dataset_client import get_snapshot_dataset_manifest
from pangrova.dataset_external_media import iter_external_media_selections, read_external_media_window

with build_media_declaration(ordered_declaration_pages, scratch_directory=local_scratch) as prepared:
    definition["external_media"] = prepared.header
    payload = json.dumps(definition, ensure_ascii=False).replace("'", "''")
    client.execute_update(f"CREATE TRAINING DATASET lake.training.media VERSION 1 AS '{payload}'")
    for ordinal, declaration, siblings in prepared.pages():
        append_media_declaration(client, "lake", "training", "media", 1,
                                 prepared.header, ordinal, declaration, siblings)
    status = publish_paged_media(client, "lake", "training", "media", 1, prepared.header)

manifest = get_snapshot_dataset_manifest(client, "lake", "training", "media", 1)
for selection in iter_external_media_selections(client, manifest):
    member = selection.members[0]
    if member.length:
        data = read_external_media_window(client, selection, member.member_id,
                                          offset=member.offset, length=min(member.length, 64 * 1024))
        # Consume the independently authorized interval here.
```

The owner-only declaration progress endpoint reports the immutable header,
declared page count, verified page count and lifecycle state; no provider
credentials, media bytes or access capabilities are returned. The SDK
validates those counts and does not silently retry an unchanged proof
position. Resume with the exact saved header and Dataset version.

Paged publication retains a distinct domain-separated proof root and
immutable page-tree commitments, while previously published inline v1 roots
retain their original bytes and response shape. A random page or member
lookup reads only its original indexed metadata and bounded tree path; raw
window reads and review actions still reauthorize the original source and
Stage, and managed copies still require original accepted FILE custody.
The eager full-roster SDK discovery remains bounded; use the page iterator
for large media.

The declared maximum is a metadata admission limit, not a measured production
throughput or storage-scale qualification. A paged derived-media recipe commits
the exact original declaration header in `outputDeclaration`, not an inline
`outputMembers` roster. Every output member must cover its complete retained
object; publication checks the admitted output pages, bounded current source
and predecessor authority, ancestor approval, and the independently verified
original quality receipt when declared. These exact owner and resume contracts
are tested internally. The public source contract accepts a raw paged
multi-source original or a retained singleton Iceberg, Paimon or Lance
original and an independent singleton Iceberg paged derived output. Every
source owner, current Stage authority, exact immutable page and original
approval chain must qualify before publication. A bounded recursive data chain
may end in either ordinary raw shape; every intermediate paged derived input
must have its own independent Iceberg hold and complete current Stage witness
for the same authenticated subject and authorization revision. A managed
singleton is permitted only when its actual managed declaration has exact
accepted Lance FILE/Stage custody under the original retained pin. The
database acknowledgement derives the managed marker from the immutable
declaration page; an ordinary marker is never a substitute for that proof,
including at a recursive terminal input.

A direct ordinary (non-managed) raw input may also reference the exact earlier
published paged output of the same logical Dataset as its audit predecessor
(supersedes). Its retained independent Iceberg hold, root and current
PREDECESSOR page authority are checked separately from data INPUT authority.
The predecessor's earlier audit history is not traversed as data ancestry.
The supersedes combination with managed or recursively derived data inputs
remains unsupported; no fallback is allowed. Native-generated paged outputs,
other output formats and specialized Blob/tensor/physical delivery are also
outside this contract. Existing inline derivations and the separate original
Native-generated witness path retain their behavior.

Subsequent reads bind the exact authenticated subject, authorization revision
and generation to the existing read lease. Bounded media requests recheck the
same witness before and after delivery; original authority changes, source
retirement and approval withdrawal prevent new delivery and revoke affected
active leases through their original drain owner. Withdrawal does not delete
or revoke an otherwise authorized original raw version; the original Stage
and snapshot readability and retention owner remain independent. Real PostgreSQL
transition tests cover synthetic original source owners, current ancestor/lease checks,
audit revisions and missing managed evidence. The corresponding formal
MinIO/Worker/Flight fixture sources compile; actual linked Native execution,
managed provider-positive acceptance and deployed Native/Flight qualification
remain required and are not implied by those local database tests.

The private generated-input witness is an explicit signed deployment, separate
from both the generated-value producer and its ordinary overlay reader. A
Coordinator or Worker process configures **at most one** private witness mode:
the original local reader, or the versioned remote reader. Mixed local/remote
private witness cohorts in one Coordinator are not admitted. The remote mode
uses the same original held child query, authenticated Worker callback, Native
digest-only read and retention owner, with immutable typed S3/OSS object
versions on the exact original generated values and row-locator pair. The
signed configuration binds the Worker, tenant, original root, routing,
credential reference and maximum (at most 64 MiB). The exact credential is
resolved only by the Worker after the held task and artifact are authorized.
Normal startup grants neither mode by default; ordinary generated overlays
cannot supply this private proof. Actual release qualification must verify the
matching Coordinator, Worker, Native and inventory, not just a test fixture.


Retired, never-published declaration intake shares the existing bounded retired-manifest
maintenance budget. Only an unverified declaration row without proof is reclaimable, after
the original snapshot owner is terminal, all enrolled source holds were never acquired or
carry exact release acknowledgements, and no active read lease/root exists. Verified pages,
their proof nodes, historical roots and provider objects are never reclaimed by this step.
The original owner retains declared/proved/discarded counts and the discard audit timestamp.
This is metadata-only reclamation; it does not authorize storage object deletion.


Inline publication captures the MetaServer authorization revision before
the first member check. The Coordinator releases its read view before
Worker and object store calls. A revoke and regrant advances the revision
and invalidates the earlier proof of access. For a paged release, a change
to the revision or authenticated principal, groups or attributes starts a
new authorization generation. Previously verified bytes and their Merkle
commitments remain intact.

Each source release binds the exact Dataset manifest and media root.
An approved annotation binds its annotation ID, event ID and content
digest. A withdrawal permanently invalidates that specific approval.
Corrections may reference an earlier release as audit history. Only the
original input supplies source bytes and must remain retained throughout
the new release's lifetime.

MetaServer checks the source chain on the same Raft state view used to
admit the publication or read lease. It checks the tenant, version,
source permissions, Stage and storage profile revisions, approval history
and retention for each input, up to 16 links. A withdrawal can therefore
reject an outstanding admission even when the derived version has not
changed. Existing readers lose authority to deliver data and may still
close their leases. The Coordinator separately authorizes each exact
Stage read. Persisting a declaration alone grants no access.

The progress DTO exposes bounded verified pages, authorization generation and checked
pages. A newer authority generation may legitimately restart metadata coverage while
verified pages remain monotonic. An unchanged generation and unchanged progress does
not authorize blind retries. A globally unrelated authority mutation may conservatively
require metadata rechecks; it does not authorize retransferring or altering proof bytes.
Production-scale mutation rate and recheck cost require separate measurement.


### Bounded frozen quality assignment declarations

A paged media definition may admit an independently committed
`dataset-media-quality-declarations-v2` header with equal member count, explicit
revision, allowed uses, split minima and a separate ordered assignment Merkle
root. The original media declaration PUT atomically stores the corresponding
quality assignment page on the same original Dataset page; every member identity
and ordinal must match. The commitment has separate hash domains from media,
and an exact replay cannot change any group, split or sibling. The SDK prepares
both commitments using the same bounded disk-backed builder. These records
contain metadata only and do not declare any passing quality decision.

Declarations do not qualify publication. The original Worker independently
hashes each retained byte slice; the original Dataset owner stores only exact
digest/interval/assignment metadata, rejects duplicate slices and cross-split
groups, and scans at most 128 immutable rows per step for cross-split overlaps
using a durable keyset cursor. The same original root transaction requires the
complete verified scan, split minima and currently valid Stage authority before
sealing `dataset-media-exact-v2`. Published quality reads use the original
authorization revision and subject, returning bounded metadata-only recheck
progress (HTTP 202) until every original Stage page has been reauthorized;
nothing changes the frozen proof or retransfers business bytes.

An assignment can additionally commit up to 16 overlapping typed DOCUMENT,
EPISODE, DRIVE or REVIEWED_NEAR_DUPLICATE cohort memberships. Every cohort
requires at least two independently proved members with the same split, kind
and immutable review digest. A typed reviewed near-duplicate group is not an
ANN calculation; its producer-supplied digest is a review identity only. An
optional application-attested similarity review may now bind the exact original
selected-byte digest roster, using a streaming source commitment separate from
the physical proof hash. The original owner recomputes this commitment from
every independently verified retained slice; altered source, report/model,
index generation, metric or threshold cannot pass against the same binding.
The receipt binds the reviewed metadata, not server-side ANN execution or a
proof that the retained model/index generation is itself authoritative.

An optional frozen producer-attested validator plan commits the authenticated
original producer, validator artifact and explicit member/aggregate/coverage
thresholds. Each exact assignment commits one observation; the original
retained slice digest must agree with independently observed bytes. The
original owner evaluates each member and weighted totals, with distinct
coverage capped at the requested minimum (at most 256 per dimension). The
policy commitment binds the validator plan and observation Merkle root. The
producer attests media validity, source permission, label consistency and
other observations; this receipt does not imply that Pangrova independently
executed an industry decoder, model or ANN, nor does it prove production
scale/throughput. Old inline and already published non-validator commitments
preserve their original bytes and retain their prior evidence semantics.
