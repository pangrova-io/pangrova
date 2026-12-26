# S02/S04 Dataset, feature and data-catalog exact ownership contract

## Evidence scope and decision

This is a scoped implementation/migration contract, not evidence that the V17
runtime has taken ownership. The original sole PG authority is still active
in the development tree. All 23 relations (22 tables and one derived view) and
358 fields below are the actual fresh V433 installed-schema roster of
main 21d5bdfc80b46f3a6c75f0af0f29e894badd2674, not a hypothetical schema.
The field placement is now specific to each original field. The 210 scoped
constraints (including inbound FK edges), 66 indexes, 161 trigger rows
(including normalized internal RI triggers), 3 view-reference rows, 146
function-literal edges, 146 DAO-literal edges and 3 reviewed dynamic writer
records are preserved in the sibling TSVs. Literal evidence is a locator,
not transaction proof: the original method boundaries and cross-domain
guards are the required migration contract. Existing source path names are
relative to the repository.

M is compact active authoritative control state (not a row for every original
field and historical version); N is the format-native owner; I is protected
immutable typed object data/indices; A is optional product/application
workflow and observations; O is rebuildable diagnostic projection. I/A means
the product owns semantics and protected immutable bytes carry evidence.
An active M field that forms part of a version/receipt identity means the
current pointer and exact live retained obligations, not a permanent M row
for every historical version. Immutable fields read by the original current
operation must remain atomically visible from an authenticated current root.
Current effective permission, revocation, source/target identity and
unconfirmed physical obligations may not be externalized as an unchecked
object or advisory cache. Original Iceberg/Paimon/Lance snapshots and
file/manifest/index/physical version evidence remain owned by N; a Dataset
definition, quality policy, annotations or training workflow does not belong
in format-native table properties.

## Why the existing layout grows

The original page and root limits are application contracts, not measured
production throughput. DatasetPhysicalManifest has 500,000 durable root
members (100,000 in-memory verification), 256 per page, original retained
page budget 1 MiB, and original root budget 1 GiB. Physical intake can
temporarily contain one row per member; sealed physical pages require at
least ceil(n/256) rows, and more when the byte budget is binding. The
unordered write path has unique (build, occurrence, locator domain/key/revision)
and (build, member) constraints; neither can be discarded when the temporary
inventory moves.

DatasetExternalMediaManifest declares only eight members per media proof page;
the paged DatasetMediaPageDeclaration limit is 100,000,000 members.
Thus the legal maximum implies 12,500,000 page rows before additional
proven-quality members and proof nodes. V413 advance_dataset_media_proof_tree
inserts a leaf per proved page plus completed/padded parent nodes. For P
pages the count is sum(ceil(P/2^l), l=0..ceil(log2(P))) (about 25 million
for the maximum P). V418 also records one exact quality-member/slice row per
member, and V422 records unique reviewed cohorts (up to 16 cohort
assignments per member, not necessarily 16 distinct cohorts). V423 validator
coverage is different: four kinds, each threshold at most 256 entries,
therefore a bounded distinct set of at most 1,024 per active build; do not
claim that table itself grows with all samples. DatasetSourceHold.MAX_SOURCES
is 16; source retention is a real bounded physical obligation per retained
version. These are count bounds, not actual deployed usage or a benchmark.

Target M count for this domain is O(current registered Dataset/feature roots
+ truly active retained version/source obligations + active read/build/reclaim
claims + unresolved receipts + configured fixed/sharded index roots). It is
not O(all historical versions + media samples + pages + proof tree nodes +
quality members + annotations + retired reads). I/N/A data necessarily
still grows with retained history or actual media. Immutable directory and
reverse-index roots may advance per bounded original proof page; state
machine logs/checkpoints must compact, rather than permanently retain every
page mutation. The claim is bounded central *live retained state*, not zero
CPU/write work as input volume grows. If every historic version remains
actively protected, those genuine retained obligations cannot be eliminated.

## Current authoritative command groups

The existing DataCatalogStores composition already uses FeatureCatalogStore,
CatalogExportBuildStore and TrainingDatasetLifecycleStore. Do not manufacture
a second generic CRUD port. Keep their semantic command boundaries; add
typed immutable object/receipt DTOs at the original owner boundary, not a
public mutation path to bypass lifecycle or permissions.

| Group | Actual current authority | Target atomic M transition |
|---|---|---|
| Logical Dataset/feature definition | JdbcTrainingDatasetLifecycleStore.createWithSources inserts JdbcFeatureCatalogStore.insertTrainingDataset, JdbcDatasetDefinitions.insertDefinition, JdbcDatasetSourceHolds.insert and inline declaration staging in one transaction; JdbcFeatureCatalogStore.publishFeatureView current epoch CAS | Verify original canonical definition and plan object before typed create; atomically publish the exact current pointer, owner and source intent root, active version identity, and current replay receipt. Existing-version conflicts/IF NOT EXISTS remain exact. |
| Original source hold | JdbcDatasetSourceHolds.reserve/confirm uses exact intent, owner and original effect; parent lock first; JdbcDatasetSourceRetirement.claim/acknowledge checks reads, generation route/terminal and absence of live execution before release | Keep bounded original source vector and unresolved phase/claim M, N actual pin owner; positive exact effect receipt only. Never use existence of immutable manifest as pin confirmation. |
| Physical descriptor plan | JdbcDatasetPhysicalManifestIntakes.open/append/freeze/resume, JdbcDatasetPhysicalManifestSeal.prepare/writeNextPage/publish and JdbcDatasetPhysicalManifests.seal/page/pageContaining | Build protected I spill/directory with exact original source and occurrence uniqueness, page semantic digests, bounded totals and exact build lease. PREPARING invisible. One exact accepted root CAS publishes; original source pin and logical owner must be current. |
| Paged media and effective authority | JdbcDatasetExternalMediaRoots.appendPagedDeclaration/commitPagedProof/sealPaged; JdbcDatasetPagedMediaAuthorization.lock/require/record (global AuthorizationTransactionGate); JdbcDatasetDerivedMediaAuthority exact current source/Stage, lineage and derived scopes | Independently verify exact declaration/proof page, current auth generation/revision/subject and native/FILE original holds. Atomically advance contiguous page frontier and authenticated reverse custody root. No media page/quality/body copied into M. |
| Quality and review | JdbcDatasetPagedMediaQualityProof.record/advanceScan, V418 actual slice uniqueness and ordered scan, V422 cohorts, V423 validator thresholds, V424 similarity roster, V425 event-time coverage; JdbcDatasetExternalMediaAnnotationEvents.append/current exact approval and withdrawal chain | Product workflow/observations A, canonical verified proof and immutable membership/index I. Same current root/approval revision/M frontier; exact unique member/slice and ordered overlap checks in verified index update. No aggregate can be accepted as an unsupported positive decision. |
| Read/admission & export | JdbcTrainingReadLeases.prepare/activate/close/reconcile, JdbcTrainingReadIndex.publish/build/recordHeader and JdbcTrainingReclaimIndex.seal, original generation output/receipt transaction | Original current ACL/derived approval/manifest/qualification and exact execution fence in same admission. I holds original immutable segment proofs and exact output receipt membership. Positive physical drain is required before closing M; expired lease or lost response is not drain. |
| Reclaim/custody | JdbcDatasetSourceRetirement.drained, JdbcDatasetArtifactReclaimReceipts.reserve/current/record, JdbcRetiredDatasetManifestReclamation, JdbcDatasetPhysicalManifestReclamation, global JdbcObjectVersionCustodyFence | Same original known cleanup reservation and exact version/user/source authority. Retain UNKNOWN until genuine proof; no object deletion on missing I directory or unavailable provider. Reclaim original immutable receipt members in bounded windows and only retire root after original complete evidence. |

JdbcDatasetMediaApprovalChain.lockRows traverses at most 16 original data
ancestors and locks lifecycle/root in canonical order before the underlying
custody fences; availability is checked after waiting. The audit predecessor
is deliberately not data ancestry. Keep those semantics including exact
approval withdrawal (V398), current effective authorization for PUBLISHED
derived data, and positive review's current custody check. A historical
approval receipt is not a permission token. Current active definition facts,
policy and owner receipts cannot be resolved via a second detached transaction.

## Protected immutable physical-page object and indexed directory

Reuse the existing DatasetPhysicalManifest.Page semantic identity, original
GenerationSplit canonical descriptor bytes, page bounds, and
DatasetPhysicalManifest.canonical/MemberVerifier, not a new membership
digest or generic list format. The whole immutable page envelope is a
typed schema/version with planSha, ordinal, previous member, members and
the original page SHA. Byte SHA256 plus exact byte count is a separate
content-addressed integrity fact, not an original page SHA or provider
version. Encode/decode must reject noncanonical JSON, unknown/missing
fields, invalid UTF-8, reordered/duplicate members, malformed descriptor,
changed original page hash and oversize before reading the full object.
A structurally valid page does not create a source/root authorization.
The original owner still verifies exact selected Dataset, retained sources,
scope and full plan membership.

The directory is an authenticated immutable search tree keyed by stable
ordered page boundaries and ordinal, each leaf containing exact
previous/last/member count, original page SHA and exact object RootRef
(provider identity/version, bytes, content SHA, typed schema). A separate
directory root is necessary: the original plan SHA commits ordered member
IDs but is not a point-proof over arbitrary page-directory entries.
Use bounded persistent B-tree/radix blocks, e.g. fanout chosen from actual I
object budgets; maximum depth, node/bytes and page size validated before
I/O. Seek pageContaining by the original binary member ordering, prove
the exact selected interval and member existence; successor seek proves
previous/next and final ordinal/count. No scan of preceding pages or
caller-supplied URI. First seal must prove total ordered member count,
original PlanIdentity digest, no repeated locator across occurrences and
all complete page commitments; preserve byte bounds, use staged bounded
sort/spill rather than loading 500K descriptors into a coordinator heap.
I objects accepted only after actual provider PUT/known receipt/readback
and verified expected version, byte length and SHA. The current original
Meta root records the immutable directory RootRef and semantic plan SHA.
State machine validates deterministic evidence; never performs provider I/O.

## Authenticated reverse custody index (inseparable from page migration)

The exact original cross-domain predicate is
JdbcObjectVersionCustodyFence.activeDatasetMedia(connection, provider,
bucket, revisions). It joins page.members, lifecycle, and original
storage_profile_revisions, and vetoes PUBLISHING/PUBLISHED/RETIRING
with PINNED/RELEASING. If original profile/bucket cannot be resolved it
conservatively matches; profile aliases cannot form independent ownership.
Its READ COMMITTED advisory lock identity omits bucket intentionally
(provider + length-framed key + opaque version), then owner query is a
separate post-wait statement. requireAvailable checks existing original
cleanup before new pins. Actual callers include JdbcNativeIndexRetiredOutputs,
JdbcScalarObjectRevisions, JdbcDatasetArtifactReclaimReceipts,
JdbcStageDisplacedObjectEvidence and JdbcDatasetMediaCleanupProtection/
JdbcLanceBlobRetention. A per-page root rewrite without this inverse
authority would silently enable destructive cleanup.

Target implement a single exact **persistent authenticated reverse set** in
I with a small fixed/configured set of partition root refs in M. Distinguish
serialization key (same broad provider/key/version original conservative
identity) from leaf lookup key (canonical, length-framed provider, bucket,
object key, immutable provider version). Unknown/missing original profile
has a separate provider/key/version unknown-route sentinel; lookups must
prove absence in both exact route and unknown-route key, with same broad
serialization. Never infer two aliases equivalent/disjoint by textual URI.
Key format and canonical ordering typed, no string concatenation ambiguity.
Each leaf commits an authenticated set of exact active holds keyed by
original tenant/Dataset/version, original media root/member/occurrence,
profile incarnation/revision, exact original custody evidence. A shared
object may have many holds; use its own immutable holder-set root/count,
not an unbounded leaf or decrement-by-count without exact membership.
An authenticated nonempty set vetoes; absence requires exact current
nonmembership proof for every applicable key. Counts/hashes are evidence
only after original typed update validation. Missing/corrupt object,
stale root, unknown alias or uncertain proof denies, never returns empty.

For original bounded proof page (eight members), verify exact provider
receipts and original Stage/FILE/native holds, canonical directory update
and reverse add/remove proofs from old root. Write complete candidate
I nodes with exact immutable provider versions; original typed command
rechecks global current authorization, exact Dataset/source root,
active page frontier, cleanup fence, original expected old index root
and bounded authenticated delta, commits page frontier + new directory
and reverse root together. Until known CAS, old root sole serving
authority; unacknowledged candidate bytes unreferenced but not presumed
safe to delete. Larger batch publication is permitted only after proving
every original object retained by the existing physical owner throughout
the uncommitted window. Start with original page granularity, not
100M members in one Raft command. The data-plane persistent tree updates
O(k log n) immutable nodes for k bounded changes; M stores roots and
active progress, not per-member key/value. Actual scale and fanout require
measured qualification.

Cleanup obtains the original broad exact-object serialization, verifies
current authority and authenticated exact+unknown-route nonmembership
against the latest expected root, and commits original exact cleanup
intent in same authoritative command. A concurrent new pin must observe
that claim even if the provider DELETE has not happened. Provider DELETE
requires that durable exact intent; late/UNKNOWN receipts stay retained
until original owner confirms actual result. No watch/cache, Bloom filter,
negative lookup on stale root, provider LIST/URI guess, or disconnected
check-before-delete. During Dataset retirement close/read-drain first,
keep RETIRING and exact original pins, remove holds in bounded witnessed
steps, then final root/retention transition only after complete positive
release and exact original membership count. Missing evidence fails closed.
Do not mechanically delete old SQL custody joins until all original
format/FILE/index/Stage cleanup callers use this **single** authority.
Keep co-location/global barrier until distributed transaction equivalent
of original broad fence, owner/root/version and effective permissions is
proved; no cross-group watch as authority.

Similarly quality-member/cohort/interval uniqueness and the active effective
annotation approval/withdrawal set use exact persistent I map roots and
bounded membership/nonmembership/neighbor update proofs; M advances
the original complete progress and current policy revision. No approximate
validator or count-only substitute for V418/V422/V424/V425. The current
approval-chain root and exact current effective authorization are observed
under the same state-machine command; historic event body stays I/A.

## Executable delivery/migration order and deletion gates

This order is a staged **single-authority** migration, not compatibility
fallback. Before actual backend cutover the old PG is the only source of
truth; target objects and shadow comparisons cannot serve production.
User's project is not yet live: no requirement for keeping old runtime or
wire APIs after qualification. Existing immutable receipts/data (if any)
are migrated once under original semantics, not rewritten by ambiguity.

1. **R0/S02 source oracle:** freeze exact installed schema/source hashes,
   all 358 field placement rows/constraints/FKs/indices/triggers and original
   semantic source tests. Verify schema-map via exact roster/set equality;
   capture source read-only. Re-running map with a missing/new field,
   constraint or unclassified relation must fail rather than silently drop.
2. **S04/S05 typed owner port:** keep existing FeatureCatalogStore,
   CatalogExportBuildStore, TrainingDatasetLifecycleStore and
   DatasetPhysicalManifest.Store as the sole domain semantics. Add
   canonical whole physical page object codec and actual original PG
   migration oracle (read sealed page, exact original page digest/last/count,
   export bytes/content SHA; decode and compare full typed record). Bad
   digest/schema/unknown/decode/bounds/descriptor rejects. This step
   only provides format parity; no new serving owner or provider qualification.
3. **S16–S19 verified I object roots and application split:** use actual selected provider/sdk
   to persist immutable typed object and index exact version/bytes/SHA,
   complete readback; build authenticated ordered page directory and reverse
   membership index and quality/approval roots from original retained data.
   Test original complete plan/unique occurrence and external media proofs,
   no root visible on partial or UNKNOWN result, exact replay.
4. **S20/S21–S24/S30 same original commands:** target M actor/root/policy/lease
   CAS and original bounded page frontier/cleanup intent atomic,
   including verified current root proof and all original caller guards.
   Build rule-specific exact auth/custody/withdrawal commands, drain
   source release/retirement/replay. Co-locate domains until equivalent
   proven cross-group atomic protocol. Verify tests below with actual
   target adapter and actual provider.
5. **S35/S37–S40 candidate cleanup and migration-only export/import:** build target runtime/package without legacy PG production adapter or default
   branch, retaining the exact original PG only in an isolated offline
   oracle/migration tool. Freeze original snapshot
   and typed exact delta, original route fence; stream schema-tagged
   canonical objects/directories/receipts, verify counts/digests and
   actual provider exact readback, target durable install and paired
   restore. At a defined cut, compare original and target current root,
   all active/unconfirmed source pins/read leases, approval/withdraw,
   physical exact page and reverse cleanup membership including unknown
   profile aliases, all generation/output/reclaim obligations. A lagged
   backend or unverified proof blocks. Use V17 canonical transition and
   sole route CAS only after ownership gates; no legacy fallback. If failed
   before cut, source remains sole; after cut follow original typed
   recovery protocol, never blind rollback or dual writer.
6. **S41–S43 source retirement (separate approved final change):** once
   actual target serving routes and rollback/restore/data-retention
   equivalence qualify and original source fenced, remove SQL payload
   reads/writes for pages/intake/proof nodes/quality members/cohorts/
   coverage/read segments/reclaim membership and their original SQL
   triggers/indices **only with replacement original semantic tests**.
   Remove original SQL publication/writes of version/lifecycle/active
   leases/holds/annotation/effective roots once their exact typed M/I/A
   command owns every caller. Replace diagnostic view with O projection.
   After S35 candidate package removed old adapter, physically retire the old
   source-side runtime/obsolete schema dependencies only with separate proof;
   no old protocol alias, compatibility default, PG reads on target
   failure or permanent dual path. Do not edit old migrations to disguise
   source proof; any eventual physical schema retirement is an explicitly
   approved step after target qualification and actual retention proof,
   not performed by this contract.

Execution acceptance must include original JdbcDatasetSourceHoldsTest
physical manifest Iceberg/Paimon, streamed 513 unordered, original
byte-bound 129, frozen resume without re-enumeration, duplicate locator,
retired original drain and reclaim, plus actual scale 100001..500000
member test; JdbcDatasetPagedMediaDeclarationTest, original quality,
derivation/annotation tests, actual current authorization/withdrawal
and reverse index exact positive/negative, shared object with multiple
owners, same opaque key different bucket, missing profile conservative
veto, revoked/expired/current root, concurrent pin vs cleanup order,
missing/corrupt I node/provider ACK, worker loss before physical drain.
Include actual provider/SDK and historical reads, complete original
generation/export/reclaim receipts; compare old and new qualified
source under one authority at a time. Measure M live key/bytes versus
1x/10x/100x retained history, 1M/10M/100M media members, root/command
size and latency, I object/lookup cost, checkpoint/compaction and HA
recovery, unknown obligations. These are acceptance tasks, not claimed
PASS or real cloud measurements.

No data migration, production activation, deletion, new DDL or target
backend implementation is claimed here.
