# Canonical PostgreSQL migrations

This resource-only JAR owns the unified, previously Metadata-packaged database
migration sequence. It contains no Java implementation or provider. Metadata's
bootstrap runner consumes it at runtime; Testing Kit's `MigratedPostgres` fixture
lets domain owners test their JDBC stores without depending on Metadata runtime.

The classpath location remains `db/migration`. Existing filenames, version numbers
and SQL bytes are unchanged. Do not renumber, edit or split released migrations by
domain, and do not retain copies in consumer modules. Add schema changes as new
versions in the existing sequence and append their version, SHA-256 and classpath
path to `src/main/resources/META-INF/pangrova/schema-migrations.tsv`.

`SchemaMigrationBundleTest` in Testing Kit verifies the inventory, unique resources,
original bytes, fresh initialization, repeat migration and upgrade from V60 while
preserving history checksums and catalog data. `MetadataMigrationClasspathTest`
checks uniqueness again with Metadata's actual dependency graph. The architecture
gate enforces `resourceOnly` ownership and rejects Java sources, bytecode and
ServiceLoader descriptors in this module.

Tenant persistence uses only `tenants` and `tenant_user_memberships`. V103 records
quota presence independently of zero limits and installs current-authority mutation
gates for both tables. Tenant stores do not create schema. The older normalized
Tenant model is retired without data-copy or compatibility tooling. V104 owns all
Security policy/audit tables and authority triggers. Security providers perform no DDL;
run this bundle before constructing them. Existing migration bytes remain unchanged.

V106 owns cluster concurrency counters and exact live-query reservations. Coordination
PostgreSQL providers validate these tables but never create them. New databases use
the same canonical initialization as Server and backend tests; no legacy data mapping,
dual write or automatic reservation reset is supplied.

V107 owns deployment-scoped synchronization checkpoints and immutable completion receipts.
V108 owns projection operation receipts, committed with the projection and invalidation
under the current Catalog deployment lock. Receipt rows deliberately survive Catalog
removal so an unknown commit can be confirmed by its original operation ID. Providers
never create these tables; tests and Server use this same empty-database bundle.
Receipt retention is not yet implemented and must preserve unknown-outcome confirmation.

V109 and V110 own immutable projection/completion intents. They survive Catalog deletion;
current-deployment fencing determines obsolete-request rejection. Each workflow permits only one
pending intent per Catalog. Applied state commits with the original effect and receipt. These are
canonical empty-database initialization resources, not a historical-data conversion workflow.

V112 records the selected CDC source factory on a stream. The provider identifier is required during creation and retained across recovery.

V115 records the current federation observation epoch on the locked catalog deployment row.

V116 binds an optional CDC source identity (stream, ownership epoch, and exact
topic/partition offset ranges) to the durable write commit journal. The identity is
all-or-nothing, immutable after insertion, and included in the CDC commit fingerprint.


V184 owns explicitly opened SQL client session heads and immutable assignment
revisions in Query persistence. A revision is also the exact accepted mutation
receipt; the head and new revision commit atomically. Authentication sessions
remain separate. Revisions and terminal identities are not deleted or reissued
by this internal qualification; a bounded retention policy must preserve the
accepted-query replay window before public activation.

V185 preserves the original network issuance for undrained managed-source
read roots and freezes the irreversible reader drain ledger. Recovery checks
the retained exact roots before reusing a cached drain confirmation. Missing
pre-upgrade issuance is not reconstructed from expiry, journal absence or a
logical terminal event; it remains held. This enables no physical deletion.

V186 retains the qualified typed source cleanup's original ordered immutable
revision and byte receipt together with each joined provider exact absence
observation. New typed deletion completion requires the complete evidence in
the same transaction. Pre-upgrade completed batches remain historically
unqualified; no absence receipt is fabricated for them.

V188 adds the immutable, owner-scoped retry key digest and opening lifetime to
new keyed SQL sessions. The existing revision-zero row is the exact open receipt;
the fixed-size scope index is derived from length-framed owner bytes and the
key digest. Legacy unkeyed sessions remain unchanged, and terminal receipts are
retained without reopening a session. The internal authority can also recover an
active head or a specific accepted assignment receipt. No authentication or
public client session route is enabled by this migration.

V189 retains exact, owner-fenced requested published source schema transitions
from the current accepted base. The first cohort is a proposed top-level column
rename with its specified field ID and distinct target definition/schema digest.
This append-only intent does not publish, authorize or pin a physical object.
Actual Native field-ID/manifest/object proof, producer drain and atomic target
publication remain required; old accepted publication bytes are unchanged.

V190 bounds active SQL sessions by owner and tenant and records an immutable
replay horizon for newly keyed open receipts. Existing legacy receipts retain
their original semantics; expiry does not delete history or reopen sessions.

V191 reserves a private pre-issuance exact source closure cohort. It retains
original physical object receipts once, references inherited accepted receipts
without rewriting them, and gates acceptance on a sealed manifest and complete
data dependency membership tied to the original joined producer ACK. Existing
publications are not backfilled. The private contract requires a qualified
Native producer before activation; it grants no physical cleanup authority.

V192 adds private physical object slots to the existing write commit journal.
A slot is reserved before the original write, preserves the original provider
acknowledgement, and requires exact verification before it can be considered
complete. Unknown writes are not retried or deleted. This does not enable a
public Iceberg commit route or grant cleanup authority.

V193 preserves immutable private metadata qualification of a complete retained
source vector and purpose-isolated preparatory leases. Existing reads remain
PUBLIC. Private leases cannot become ACTIVE; complete ordinary query
retirement is required before source release. No historical backfill or public
activation is performed.

V194 keeps an immutable private Iceberg catalog publication linked to the
existing commit journal and original verified physical object receipts. The
same PostgreSQL transaction advances the exact current SDK-compatible metadata
pointer and records the accepted publication. Historical replay does not rewind
the pointer. This does not activate a public Native write or cleanup route.

V195 preserves original accepted source owner pins and their irreversible
terminal release tombstones. New pins must identify an accepted membership and
exact owner; a retained historical manifest/schema identity cannot change once
any pin or tombstone refers to it. Release does not authorize physical cleanup,
and obsolete or unqualified evidence is not backfilled or reinterpreted.

V196 permits the private Iceberg publication authority to adopt original
versioned Worker append receipts already linked to an issued physical write.
The original owner and complete object receipt remain required for atomic
publication; missing or unqualified receipts remain held. No public Native
write route or physical cleanup authority is enabled.

V197 records retirement of a newly aborted Stage Import's own positive root
only after its exact public job and read/multipart ownership have converged.
It preserves historical roots, shared content references and unknown evidence;
it does not authorize physical garbage collection.

V198 indexes outstanding PUBLIC SNAPSHOT read receipts for bounded recovery
after Coordinator loss. Only the existing whole-query retirement predicate
(execution anchor and execution-bound tenant reservation both absent) may mark
a read DRAINED under the version and read locks. It does not infer drain from
TTL, touch materialized or private qualification reads, or release a physical
source pin.

V199 adds a private, single-assignment plan-admission receipt to an existing materialization
attempt. It retains the protected read scope and plan hashes, origin owner, actual preissued
output identity and authorization/binding digests. An enrolled write must match the original
redo. Affected-key admission also requires a previously enrolled published base. Legacy full
refresh remains unchanged; no receipt is backfilled from post-commit evidence and no Native
route is enabled by this migration.

V200 retains the private Stage exact single-object publication cohort. A new
prepared root and exact physical target are reserved under the original live
nonce; original provider ACK, historical byte verification, and the selected
revision are distinct append-only facts. Existing content-only references and
pre-upgrade prepared roots remain legacy. The private cohort cannot mint a
content-only FILE URI, dispatch a child write, or earn the older unbound root
retirement marker. No public activation, historical ACK inference or physical
cleanup authority.
V201 extends the private V200 exact publication authority to deterministic
large-object multipart reservations. All existing reservations remain SINGLE.
The original upload ID, successive drained-owner custody, per-window issue and
original part ACK, and once-only complete intent are immutable facts. Missing
original provider acknowledgement never becomes authored success through
listing or HEAD. Verified historical bytes alone may enter the existing exact
selection ledger; the LEGACY content-only route, public FILE/child activation,
and all physical cleanup gates remain unchanged.

V202 retains original late Stage provider observations independently of V200/V201
active ACKs. Only a newly pre-enrolled reservation/custody with the real canonical
issued task evidence can retain its definitive original joined response after
the originating admission is no longer current. The immutable observation does
not permit a new upload, readback, selection, custody change, lease revival,
public reference, retirement or physical cleanup. Historical reservations stay
unenrolled; missing evidence cannot be backfilled.

V203 reserves the private exact affected-key retained read set as three typed
roles, with each original owner and physical identity retained independently of
legacy pins. The physical base must match the original admitted publication.
The existing base reader is protected from expiry and legacy cleanup while the
new holds remain unresolved, and new collectors check the same generation
fence before physical drop. Only exact positive SDK acquisitions become HELD.
No public strategy, dispatch, terminal release, legacy re-interpretation, or
new physical cleanup authority is enabled.

V204 enrolls only a new private affected-key plan with its original three held
roles and positive Coordinator work reservation, before original task issuance.
Each issued canonical task, first compact positive exit receipt, owned terminal
and actual completed anchor retirement are retained independently of mutable
journal history. Remote exchange use also requires proven exact revocation
convergence; no allocation is distinct from a pending cleanup intent. Historical
plans and old-version retirements never gain a synthesized drain receipt. This
migration preserves the V203 SDK holds and protected base reader indefinitely;
it does not authorize any release, public dispatch or physical cleanup.

V205 is a companion release protocol for the original V203 three-role held
inputs and the positive V204 execution retirement. An immutable release intent
precedes connector I/O; each receipt confirms the original owner, snapshot,
catalog and physical table identity and an exact metadata observation. Only a
settled attempt with resolved publication can enter release. All three exact
receipts are required before the original protected base reader is removed
atomically under the generation lock. Historical acquisition and drain
receipts remain unchanged, so older collectors conservatively retain the base.
There is no legacy backfill, implicit absence-of-execution release, or new
physical-drop or public affected-key authority.

V206 extends the existing immutable Lance schema-evolution intent to a
top-level user-column removal. Its target name is absent; the original
rename shape and ownership checks remain unchanged. The private candidate
must preserve all other field identities and the complete original data
dependency membership. It does not publish a new snapshot, release the
retained original membership, or grant physical cleanup authority.

V207 establishes one immutable typed Stage source selection for both current
discovery and expected exact current-version discovery. Only an actual
positive mismatching immutable HEAD can record a pre-copy terminal rejection.
The original job intent, matching discovery observations, and negative
precondition result remain independent durable facts. This does not infer
absence from transient or unauthorized reads, authorize arbitrary historical
access, widen any provider, table format, managed FILE or physical cleanup
route, or reinterpret obsolete prototype request data.

V208 makes enrolled Dataset source members the sole durable acquisition and
release authority. Exact confirmed-unpin and uncertain-revocation claims follow
ordinary/qualification reader drain, terminal export execution, and immutable
manifest retirement. Connector effects are outside the parent row transaction;
an unchanged claim can be retried and all member ACKs are required before
artifact reclaim. Parent state is a checked aggregate, not a mirror that can
create member proof. Unattempted or unidentified historical physical claims are
not implicitly released. No multi-source public dispatch or physical GC route
is enabled.

V209 preserves explicit SUSPEND during committed generation publication and
requires the producing COMMITTED attempt's original base object revision,
exact object/definition/incarnation, and existing durable commit evidence for
every head advance. The paired generation transition accepts the same
ACTIVE/SUSPENDED readable heads. No new tables or public Native capability.

V210 persists each attempt's original command id and exact typed
admission/publication lifecycle. It normalizes prior records only from
uniquely proven reservation and commit evidence, rejects unknown origins
atomically, and preserves terminal receipts.

V211 persists a versioned canonical command intent binding the original
requested definition/options, refresh due time or mode configuration. It
admits only exact transitions and never guesses prior intent.

V212 records a terminal unchanged command only from the exact existing
published generation and verifies refresh-mode configuration in the same
generation publication transaction. Prior unproven completion is retained
without inference.

V213 extends the original exact Iceberg publication guard to qualified
whole-table OVERWRITE from an already accepted parent. The existing verified
slots, immutable member evidence, deferred same-database pointer/journal check
and INSERT bootstrap remain unchanged. No physical reclamation or public Worker
route is granted.

V214 records the exact joined Stage task witness atomically with the original
result close. It retains the current candidate's original issuance, verified
immutable revision and the selected retained CAS winner, without marking a
governed FILE receipt joined or enabling child writes or physical GC.

V215 atomically enrolls the exclusive empty Paimon root and exact SDK-authored
immutable initial schema URI, bytes and digest. Accepted membership must retain
that declaration.

V216 allows only the private exact Stage row intent to freeze one explicit
signer generation and ordered opaque locators in the original immutable
child-intent row. It requires all original V214 successful witness identities and
no unresolved copy or child. The governed entry guard and actual child admission
gate remain closed for this private mode. No key material, accepted snapshot,
query/write receipt or physical reclamation is introduced.

V217 adopts an acknowledged Paimon Worker object only from its exact durable
original issuance and matching append parent, owner and physical target.
The existing reserved submission lifecycle remains separate; earlier receipts
are preserved without inventing issued events. No public Native route or
physical deletion authority is enabled.

V218 binds actual complete CDC range event-time evidence to the original
write journal and compact outcome. It preserves immutable source format,
exact range membership, record/control/row counts and nanosecond extrema;
absent evidence is unknown, with no backfill. These observations do not
establish a watermark.

V219 enrolls a private immutable source-time policy only with a complete
positive source incarnation and inventory and explicit lateness. The original
write and compact receipt binds its exact policy observation; partition
progression and global minimum frontier commit with exact offset acknowledgement.
Unknown, changed, late or incomplete observations block eligibility without
dropping valid data; existing receipts remain unqualified.

V220 persists one immutable, positively installed Stage preparation mode
and backend scope per Worker process incarnation. Prior registrations
without positive evidence remain unqualified.

V221 generalizes the existing task source-retention ledger with explicit
typed Lance/Paimon roots, exact original issuance and accepted-publication
ownership. Historical Lance rows are classified only by existing foreign-key
authority; new writes supply the format explicitly. V185 joined/recovered
drain remains mandatory before retirement.

V222 requires one explicit immutable publication mode in Stage submission
and manifest JSON and its canonical digest. It rejects unresolved inconsistent
or absent pre-mode evidence until ordinary drain, preserves terminal historical
roots unchanged, and enforces mode consistency for new manifests, task
admissions and immutable child intents.

V223 freezes the source-selected first position on the original checkpoint
offset row before planning or declaring idle. Pending and committed exact
receipts must be reconciled first; existing offsets and original evidence are
immutable and peer initial observations never overwrite durable progress.
Historical receipts remain unknown for initial positioning. Qualified enrolled
watermark origins cannot skip their original zero start.

V224 records the independently validated physical scalar source owner and
canonical source-authority header SHA-256 in the existing generation manifest.
It requires both witnesses only for the current v4 semantic scalar writer;
historical and Native manifests remain unwitnessed rather than being relabeled.

V225 extends the existing private retained-read authority to the exact
single-source Iceberg FULL shape: one original TARGET member, no physical
base, and the immutable canonical planner relation key. The original V199
admission and V204 execution drain govern the same membership before task
issuance and V205 completes only after its exact connector release receipt.
Existing three-role identities and receipts remain untouched; unresolved
pre-admission acquisition is not inferred to have drained. No public Native
route or physical data reclamation is introduced.

V226 extends the same private retained authority to exact single-source
Iceberg partition replacement. The original target, before and physical base
members remain held; only the target and base own planner relation keys.
An immutable connector interval plan/proof receipt is distinct from affected-key
membership. Original V199 admission independently matches the canonical snapshot
scan set, V204 retains actual issuance/drain, and V205 requires every original
member receipt. Existing FULL and affected-key data remain unchanged without
backfilled proof. This does not activate a public Native route or physical
data reclamation.

V227 preserves all existing catalog declarations as SERVING and adds an
immutable explicit PRIVATE_RETAINED_METADATA use to current descriptors and
V35 history. An authoritative Paimon descriptor is verified by the installed
private format host without a serving catalog handle; ordinary catalog
visibility and startup validation remain unchanged. Lifecycle revisions and
retired history preserve their original use, with no automatic conversion or
public serving activation.

V228 extends the original retained materialization ledger to private Iceberg
APPEND_ONLY. Its exact two-member V2 scope contains an append range with both
held endpoints and the original complete physical base snapshot. Old V1 FULL,
affected-key and PARTITION_REPLACE receipts and rows remain unchanged. The
existing positive original execution drain and exact three-member release
protocol remain the only path to unpin the base reader. No public Native
incremental activation or physical data reclamation is introduced.

V229 records the immutable original physical-source owner in the existing scalar
snapshot-pin ledger. Unknown historical pins remain held and do not authorize
physical retirement.

V230 adds an immutable positive pre-dispatch allocation scope to the existing
retained-role and execution-drain authority. A new original role reservation
under exclusive ownership can record the actual live statement token before
any task, redo or publication. Plan admission takes the same exclusive
owner lock before the attempt, including concurrent exact replay. Each admitted terminal/drain still has its
mandatory original enrollment FK; the disjoint allocation-only scope instead
references its original TARGET and the same exact scoped terminal. No existing
row gains inferred proof. All original roles must be positively HELD and the
actual failed/cancelled owned terminal and positive local/recovered statement
exit must close zero-task execution before the existing release can proceed.
Unknown acquisition and historical unmarked allocation remain protected.
No Native dispatch or physical data reclamation is activated.

V231 admits an explicit private singleton Paimon metadata qualification through
the existing immutable Dataset definition and V193 receipt. It retains the
original accepted publication and original private catalog revision, requires
the positive V180 owner for qualification and private lease admission, and
preserves the original V208 retirement checks. Ordinary scalar publication,
public read leases, and all previous multi-member receipts remain unchanged.
The singleton has no public data route or Native activation.

V232 permits release of original retained read roles for a quarantined
materialization only after the exact V230 original allocation-only drain,
all original held roles and matching quarantined candidate are proven.
Admitted or uncertain executions remain protected; no candidate settlement,
garbage-collection eligibility or original evidence is changed.

V233 separates the exact original read/CAS base from physical source
inheritance. A positive-version overwrite still requires its original
accepted exact base; only an append may retain receipts through the declared
physical ancestry. Existing enrollment, accepted receipt and seal identities
are not rewritten. No Native producer or physical reclamation is enabled.

V234 resolves the existing private exact Stage child-admission binding in the
owning metadata schema (public in production), independent of the Shuffle
connection schema. The original lock, denial gate, all trigger coverage and
immutable evidence remain unchanged.

V235 binds the current CDC checkpoint to one positively observed physical source
before its complete original initial positions can be committed. The original
journal and compact receipt preserve the same immutable source identity and
admitted partition membership. Historical unknown progress remains unknown: it
can settle an actual original admitted receipt, but cannot be reassociated with
a new observed source. Private watermark enrollment requires the complete
original zero-position vector of that same observed source; no historic
receipt, offset or policy is inferred or rewritten.

V236 retains a successful Stage discovery HEAD lacking immutable version
metadata as a distinct terminal rejection in the existing V207 ledger. Both
source selection modes preserve their original request and all prior mismatch
evidence. No source manifest, copy, child publication or cleanup authority is
established; other unavailable or ambiguous observations remain pending.

V237 records installed Stage Worker maximum source bytes and canonical MIME
set in the existing immutable incarnation capability; historical unknown
policy remains unqualified, and no cleanup or publication authority is
inferred.

V238 identifies each qualified current directory observation publication by
the existing refresh UUID. A complete full-scope refresh establishes the
first generation; later scoped publications rotate it. Unknown historical
observations remain diagnostic, and reader binding requires the exact current
definition and generation.

V239 records the public SNAPSHOT definition mode and the original physical receipts
for every retained source at publication. Existing scalar publications and private
qualification candidates preserve their original mode and historical evidence.

V240 records immutable membership of every verified materialized Dataset output.
Published jobs that predate V240 build this index on their first reclaim after
validating the original manifest, including already acknowledged outputs. Partial
indexes cover the next outstanding page, all unacknowledged objects, uncertain
attempts, and the ordered queue of due versions.

V241 records verified external Lance registration evidence and independent Dataset
evidence owners. Existing V161 registrations retain their original metadata.
Capturing exact provider versions requires an explicit verification after upgrading.

V242 admits accepted versioned-S3 Paimon members into the existing public snapshot
vector only with original serving-catalog publication evidence and an independent
active retained owner for each confirmed member. Historical qualification and
retirement semantics are unchanged.

V243 records independent Dataset owners of exact accepted versioned-S3 Iceberg
write publications. Acquired and terminally retired owners remain distinct;
retirement is not physical reclamation or qualification of a new read cohort.

V244 records the immutable original retained Iceberg parent and admitted
table-maintenance run identity before private compaction staging. The current
lease and exact same-PostgreSQL catalog pointer are checked in the admission
transaction. This is not a normal write receipt, does not create physical
object slots or publish a snapshot, and grants no cleanup authority. The
physical maintenance owner, publication transition and durable outcome must
be qualified independently before a public rewrite is admitted.

V245 records one immutable physical owner identity for an existing ordinary
write receipt or a recorded Iceberg compaction admission. Original V192 object
reservations are unchanged; their owner foreign key now identifies the common
registry, and old ordinary receipts remain retained by its foreign key.
Existing ordinary write admission and V194 publication checks remain in force.
A recorded maintenance owner cannot create physical slots or publish a
snapshot until a separate maintenance lifecycle is qualified.

V246 extends the original V194 accepted-publication evidence to the common
V245 owner registry, with the existing original maintenance run as the
logical terminal authority. The ordinary V213 INSERT/OVERWRITE receipt checks
and the immutable accepted closure/pointer check remain in force. A future
maintenance publication must preserve the original run admission, exact
retained parent, verified original slots, new SDK pointer and terminal run
details in one PostgreSQL transaction. Accepted maintenance run evidence cannot
be rewritten after settlement. V192/V245 physical slot admission remains
ordinary-write-only; V246 does not enable object allocation, public COMPACT,
physical collection, or a new logical commit journal. Actual maintenance
slot lifecycle and distributed candidate publication require separate SDK and
end-to-end qualification before public activation.

V341 binds nullable schema preparation to its allocation. V342 and V343
preserve the exact accepted parent for ordinary append and S3 overwrite.
V344 records the registration tenant for table observation.

V345 allows an event table CREATE to publish its accepted empty v1 and its
MemWAL initialization v2 under the same execution ID. PostgreSQL derives the
second phase from the recorded initialization intent and the exact accepted
parent. Each execution retains one publication per phase. Ordinary writes
remain limited to one publication.

V346 verifies the signed index publication against the write-commit reservations
used by the producer. Acceptance requires the independently observed seal,
original index members and exact manifest and transaction versions. Other
mutations retain the original output checks.

V355 qualifies the V309 ordinary source-hold evidence lifecycle for a single
qualified ordinary FULL target: selected physical identity before pin, first
positive SDK acquisition, drain receipt in the original positive retirement
transaction, and release only after that receipt plus a positive provider
release observation. Legacy evidence contract 0 rows and unqualified ordinary
source pins retain their existing behavior; historical V309 rows are not
rewritten.

V434 retires the two empty Semantic View tables created by the immutable V26
migration. It requires PostgreSQL READ COMMITTED isolation and holds both tables
under exclusive locks until commit. If either table contains data, migration
stops and retains both tables. The V26 evaluation tables remain in use.

V435 retires the quality definitions, retained rule identities, measured results
and governance audit trail. The migration locks all four tables before checking
for rows and requires READ COMMITTED isolation. Any remaining row, including
a deleted rule's retained identity, blocks the entire change. The migration
does not import historical rows or touch other domains.
