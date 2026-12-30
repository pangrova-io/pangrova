---
title: "Metadata Management"
description: "Catalog federation, tiered cache, metadata model, persistence, and event flows"
sidebar_label: "Metadata Management"
---

# Pangrova — Metadata Management

Federation factory providers implement `org.pangrova.metadata.api.catalog.FederatedCatalogFactory` from `pangrova-metadata-api` and register that exact service name. The Server installs `pangrova-metadata-catalog`, which validates factory IDs at startup and converts the selected catalog to a metadata handle. No production Federation backend ships in the repository. Examples using external federation providers require separately installed implementations.


> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

> **Summary.** Unified metadata ownership, catalog federation, tiered metadata caching, and schema evolution.

## MetaServer ownership and request processing

The Rust workspace builds one `meta-server` executable. Its host selects the
configured stores, binds the listeners and supplies the live group owners, TLS
material, trusted clock and admission limits. The workspace separates these
responsibilities.

| Component | Responsibilities |
| --- | --- |
| `meta-common` | Fixed-width SHA-256 values, hashing the supplied bytes and lowercase hexadecimal encoding |
| `meta-protocol` | Generated v1 messages, canonical encodings, typed intents and model invariants |
| `meta-capability` | Versioned original-v2 descriptor, function-contract artifacts, generated message bindings and capability inventory validation |
| `meta-storage` | RocksDB durability, snapshots, bounded atomic batches and physical read views |
| `meta-state-machine` | Deterministic application of committed operations and domain state validation |
| `meta-raft` | Replication, leadership, ReadIndex barriers, pinned views and trusted read deadlines |
| `meta-service` | Peer and user gRPC bindings, TLS identity, per-method resource limits and error mapping |
| `meta-server` | Configuration, physical ownership, bootstrap, recovery orchestration and shutdown |
| `meta-qualification` | Test scenarios and shared fixtures. The running server has no dependency on this crate. |

The host hands recovered groups to `meta-service`. Each service builds its
own transport through `into_server()` and applies its wire limits before
decoding a request. The host owns listener capacity and shutdown order.
Only the reverse backup authority stays available during maintenance drain.
RPC handlers reach metadata through typed operations on
`meta_raft::node::RunningGroup`.
The service depends on `meta-protocol` and `meta-raft`. It has no direct
dependency on RocksDB, `meta-storage` or `meta-state-machine`.

Within `meta-raft`, `node` owns group lifecycle, peer ingress and the
proposal queue. `log_store` implements the OpenRaft log reader and writer.
It persists votes and commit markers, checks log ordering and bounds
purging by the durable recovery floor. `replica::RaftReplica` implements
`openraft::storage::RaftStateMachine`. It serializes application with
snapshot installation, tracks the applied position and establishes linearizable reads.
The log and replica share a physical group. Only `meta-storage` opens
RocksDB and manages WAL files, atomic batches and snapshot artifacts.
For a proposed operation, the log reader supplies the retained entries in
index order under a single scan deadline. The state machine checks unresolved
commands and accounts for repair slots from the same pinned view. The
command limit includes the two-byte action tag. Physical log accounting
also includes the surrounding entry and its key. Before claiming write
ownership, the log store supplies the codec's record sizes, range bounds
and five marker keys. Storage checks that one record fits a read page and
that both append and purge batches fit with their required markers.

The replica's private local reader supplies startup, admission and retention
facts. Client reads still require a quorum barrier.

The host exposes local and remote root authorities through
`meta_server::authority`. The local implementation reads the committed root
on this host. The remote implementation obtains a directory witness from a
root service. Both authorize opening a local group separately from resolving
a peer address. A pending bootstrap roster grants no right to open an active
group.

Protocol, storage, state-machine, Raft and the operator command line share
the private `meta-common` library. Each caller chooses the bytes and enforces its own
limits. Version tags, domain prefixes, field ordering, streaming and the
names of immutable files remain with their existing owners. The gRPC
decoder checks that a supplied SHA-256 value has exactly 32 bytes and
preserves it verbatim.

The shared Meta v1 schema lives under
`pangrova-protocol/src/main/proto/pangrova/protocol/meta/v1`. Its thirteen
files include the isolated peer service and the shared RPC types. Generated
clients and services accept standard Protobuf field order and unknown fields.
For the SourceAuthority and QueryJournal mutation actions, the
`IntentEnvelope` must include version 1, the domain action tag, the canonical
body and its SHA-256 digest. The tag must agree with the selected action.
Java and Rust use the same generated `SourceIntentKind` and
`QueryJournalAction` values.
The service checks the outer request digest independently against the
original operation. For example, the SQL session digest uses the stable
session identity while the envelope also binds the issuer and proposed
session identifier. A missing envelope field or mismatched digest fails
with `INVALID_ARGUMENT` before proposal or receipt lookup.

The `meta-state-machine` crate groups committed transitions by capability.
For example, `root/actor.rs` changes actor enrollment,
`root/admin.rs` verifies the current administrator and
`scope/recovery/roster.rs` selects recovery grants. The shared
`preimage` module checks required records and revision bounds on the
selected view. These checks do not confer an administrator role.

The replica passes one committed `meta_protocol::storage::entry::PersistedEntry` to `meta_state_machine::plan`.
The planner reads the generation, last applied log ID and stored membership
from one pinned view. The first log index is zero. Each subsequent entry must
advance the index by one and preserve leadership order. A membership change
takes its log ID from the entry itself. Snapshot selection and local reads
use the same durable state checks. The replica commits the returned batch
only if all three original values still match. It acknowledges the entry
after the synchronous write.

The signed root genesis or target bootstrap and protocol bounds determine
the group's committed capacity. The host checks its physical limits before
serving, including the comparisons, index deletions and writes needed to
move a complete execution roster. Local entry encoding limits apply at log
admission. The planner validates the committed command against the protocol.

Receipt admission validates the typed outcome and its scope before measuring
the encoded payload against the committed budget. It accounts for the key
and complete encoded value when charging retained storage. A valid source
operation whose receipt exceeds its budget returns a capacity refusal.
Only the applied position advances. The session, domain budget, receipt
ledger and source clock remain unchanged. Corrupt durable state and broken
internal invariants quarantine the physical group.

An execution scope needs capacity for at least 15 receipts. One qualifies
the journal provider, ten cover the initial and terminal journal transfers,
and four cover acquisition, local reservation, physical exit and retirement.
The byte limit must also cover their largest valid encoded keys and values.
Provision additional space for lease renewals and concurrent queries.

A FILE storage profile can exceed the storage limit even if each property
is valid. The planner checks the encoded profile receipt, including its
envelope, against the source cell limit and the committed receipt budget
before writing the profile or advancing its revision.

During source bootstrap the proposal, log reservation and committed apply
use the same page validation. Each signed page must follow the previous key
and ordinal, fit both the domain and catalog budgets, and leave enough bytes
and nonempty pages for the remaining rows. The page that crosses the
authorization revision key must contain the exact signed revision. SQL
subject attestations require an earlier persisted query admission. Their
keys precede admission keys in import order, so bootstrap rejects them.
Issue the attestation through the live SQL path after admission. The final
page must exhaust both signed totals. The planner checks the proposed suffix together with the
stored prefix against the signed roster digest, authorization revision,
tenant and SQL roster membership, grants and referenced records. The
reference budget charges the related rows read during validation. The
planner reuses the policy and catalog qualification already verified in
the same view. On restart a complete prefix must match the signed digest,
even before the external receipt arrives. Serving still requires independent
provenance verification and activation.

A Root administrator can run `org.pangrova.server.bootstrap.MetaSourceBootstrapCommand`
on the server bootstrap classpath with the isolated administrator configuration
described in [Meta enrollment](../configuration/coordinator.md#meta-enrollment-and-readiness).
The signing authorities supply the artifacts. Preserve each original JSON
file before submission and use the same administrator identity and root
route for resolution.

```bash
command=org.pangrova.server.bootstrap.MetaSourceBootstrapCommand
java -cp "$SERVER_CP" "$command" admin.yml submit qualification qualification.json
java -cp "$SERVER_CP" "$command" admin.yml submit page page-0.json
java -cp "$SERVER_CP" "$command" admin.yml resolve page page-0.json
java -cp "$SERVER_CP" "$command" admin.yml submit completion completion.json
```

Each regular file is limited to 2 MiB. The top-level `request` contains
`administratorRevision`, `originalDeadline` (UTC ISO-8601, microsecond
precision), `pending` and `policy`. Use the exact JSON representations of
the SDK's `SourceBootstrapCodec.Pending` and `SourceBootstrapCodec.SourcePolicy`
records with Base64 for byte arrays. The remaining top-level fields depend
on the operation.

| Operation | Other fields |
|---|---|
| `qualification` | `operationId`, `signerPublicKey`, `signature` over the catalog configuration acceptance body |
| `page` | Zero-based `ordinal` and `signedPage` for one exact ordered page |
| `completion` | `signedEvidence` from the independent readback |

Give each submission its own deadline within ten seconds. The command
compares the pending route, creation and membership log IDs and group
descriptor digest before submitting. Wait for each confirmed receipt before
moving to the next page or completing the import. Use `resolve` with the
unchanged file after a lost reply. It has a separate read deadline and
can look up an expired original without resubmitting it. An absent receipt
does not prove failure. The operator still needs to complete scope recovery
and verify activation before ordinary traffic.

The bootstrap RPC reports a conflict for a correctly signed page with
inconsistent totals or roster membership. Exhausting an import budget
returns a capacity error. A failed identity or signature check returns
permission denied. Rejection before submission has no applied revision.
The import cursor, rows, budgets and operation receipt remain unchanged.
The administrator can submit a corrected signed page for that ordinal.

On restart, the policy revision must match scope creation. The catalog
qualification must precede the first imported page. Pending pages form an
ordered prefix whose last revision matches both progress and the domain
budget. Completion follows the last page and activation follows completion.
Only a later live operation can change the domain budget after activation.

Managed-format writes and native proof-policy installation require external
provider custody evidence. The ordinary mutation and resolution APIs return
`SourceAuthorityUnavailable.UNSUPPORTED` for these actions before submitting a
proposal or looking up a receipt. The replicated planner also rejects these
actions. Managed Iceberg catalog metadata uses its own supported action.
Catalog configuration qualification uses the dedicated bootstrap API.

Operator configuration separates peer, user and backup-admin TLS identities by
the SHA-256 of each parsed certificate leaf and by private key material rather
than by raw PEM bytes, so a re-encoded copy of the same certificate cannot pass
as a distinct identity. `meta-server` parses all fourteen operational modes
through one typed command parser with `--help`, keeping the existing stdout
hex and JSON contracts. `MetaBackupProviderService` is the reverse
backup-provider SPI: the Rust server is its client and the Java
`pangrova-server-meta-backup-provider` module holds the production provider
implementation. The server calls the provider for seven operations, including
immutable reads and retention reconciliation.

The state machine also owns execution lease decisions. Its private
`execution` module checks the selected owner index, read windows and
physical work status before replacing an expired owner. It plans bulk
renewal and yield against the complete selected roster. A capacity rejection
does not update a subset of leases. The protocol owns canonical intent
validation, receipts and the window proof shared with snapshot verification.

A quality read can borrow one charged query slot. The state machine checks
the live parent owner, its exact fencing token, the accepted journal entry,
active Coordinator work and the tenant reservation in one view. The child
anchor and the unique parent-to-child entry in the auxiliary index commit
together. The original parent ID, token and tenant remain on the child
receipt after retirement. Snapshot validation reconstructs the active links
and checks them against the anchors. A historical receipt cannot reactivate
a retired link.

Genesis and target bootstrap check the selected membership against the
signed initial commitment. Each Root replica retains one verified history
record for peer traffic and readiness checks. Every check rereads the
history and physical commitment from the selected view. Only identical
history bytes reuse signature validation. A changed record requires full
verification. The current applied log identity and physical commitment
are checked even when the bytes match. Peer routing also checks the
current directory and membership.

A snapshot scan reads the Coordinator and directory budgets once from
its pinned generation. The scan verifies the signed Root history, recovery
floor, route and manifest membership together on the first Root record.
It verifies each row and its references and reconciles counts and byte
charges with those same budgets. Another scan starts with a new check,
including when the generation number is unchanged. During target
bootstrap, only the original group capacity record is allowed in the
Root directory scope.

During a Root backup, the replica serializes capture, apply, snapshot
selection and cleanup before acquiring a storage worker. Cancelling a
caller leaves this reservation with the running worker until it exits.
With spare storage capacity, consensus peers can still read the local
committed identity and descriptor from a pinned view. A partitioned
voter needs those records to rejoin. A stopped voter refuses descriptor
requests. This local check grants no business read authority and does
not replace the Ready check on restart.

Worker authorization precedes receipt lookup. A
replayed receipt must match the original identity, deadline and worker
pool. Only a new operation proceeds to the live recovery horizon check
and stages changes in the caller's atomic batch. Task window writes use
the same dispatcher. A read can select a window without gaining a
separate write path.

Within `meta-protocol`, `source::acl` defines access records and
`source::publication` defines the request and receipt. The host loads
configuration through `config::input`. The service authenticates the
caller and admits a bounded request before the Raft owner selects a
read view or proposes a change. For example, the host registers
`meta_service::query::QueryJournalService`. The service calls the group
API. The replica selects committed journal records behind its read barrier. The storage group owns the pinned
view and its WAL manifest. A snapshot artifact is opened and verified
separately from the group's active data.

The `QueryJournalService.ReadQueryJournalAcceptance` RPC accepts exactly one selector.
Replay supplies both the original idempotency key digest and the scoped
request digest. Receipt history supplies only the ordinary `query_id`.
The profile reader supplies only `audit_query_id` to retrieve committed
terminal evidence. The new selection is independent of the receipt replay
deadline. It requires the same current tenant membership, active routes,
provider and immutable references. A sealed `terminal_audit` claim binds
that purpose across the provider read. Its original replay deadline stays
unchanged and may already be past. The current read still expires at the
earlier of its own deadline and the selected authority floor. Pending
admissions and nonterminal queries have no terminal evidence.
The issuer must prove current enrollment and active membership in the
selected tenant. From one pinned view the replica compares the primary
and reverse index, including their revisions. A missing counterpart or
exhausted read budget cannot establish absence. The response binds the
original digests, subject, query ID and event references to the retained
body and the provider claim. This read grants no execution ownership.

Only the receipt history selector `query_id` can return `execution_retired`. The same pinned
view checks the execution anchor, owner index, tenant, fencing token and
retirement revision against the journal. A positive result requires the
committed terminal event, physical work completion and release of the tenant
slot. Missing evidence is distinct from a verified retirement. Lease expiry
and takeover do not establish retirement.

For receipt recovery the Coordinator redeems the issuer claim with the
selected provider and reads the exact retained object versions. Each
Coordinator frame begins with the canonical event and carries a versioned
payload. The initial payload records whether a route ticket was issued and,
when present, its SHA-256 digest. The terminal payload records result
availability, optional client-safe diagnostics and an optional branch change.
The reader checks the provider scope, key, length, digest and event identity
within the original read deadline. The provider limit and the 128 KiB
Coordinator frame limit both apply. The Coordinator keeps the event size
limit verified at acceptance for the original terminal write and its
confirmation. A failed query can still publish its terminal state when
diagnostics are too large or contain invalid Unicode. In that case the
stored message is `[diagnostic omitted]`. The error code and type are
preserved when both fit. Branch changes must fit in full before the
Coordinator exposes them.

Archive access is scoped to the operation. Peer listeners receive
snapshot installation and recovery capabilities. Live groups receive
recovery and cold receipt admission capabilities. These interfaces
share one provider I/O budget. Every operation still has to establish
current authority for its selected identity, log position and deadline.

Before opening an archive reader or returning an intervening hot receipt,
the group compares the certificate, enrollment revision and digest,
permanent process, selected routes and activation with the original
selection. A Coordinator must also match its fence, member and credential
revisions and lease expiry. Execution owners and task windows share this
lookup. A second selection after external I/O must still identify the
same archive and caller. For SQL session OPEN and SET history, the first
selected recovery floor also limits the archive lookup and the reply.
Renewing coverage during a lookup cannot extend its original deadline.
Worker writes keep the earlier recovery deadline.
Worker replies check the accumulated clock after response assembly. Losing
authority after commit leaves the outcome unknown.

An outgoing Raft channel is bound to one resolved member and its pinned
server certificate. Reuse requires the same committed endpoint. Each call
checks both TLS chains at dispatch and again with the current route before
accepting the reply. Snapshot headers and chunks also check the connection
when leaving the bounded send queue. An expired certificate ends that
transfer and retires only its own connection. Certificate verification is
reused only for the same immutable client identity and roots, the exact
server handshake and the same whole-second WebPKI timestamp. Every new
certificate presentation requires verification, even for the same leaf.
These checks issue no additional directory requests.

The receiving voter checks the sender's certificate against the claimed
member and the current membership revision before dispatch. A mismatched
identity or stale route returns gRPC status `PERMISSION_DENIED`. An authenticated
candidate with an older term receives a negative vote and the voter's
current vote and last log ID. Pre-voting leaves the durable vote unchanged.
A heartbeat with the exact committed predecessor acknowledges that log
position. A second header in a snapshot stream aborts the transfer with
gRPC status `INVALID_ARGUMENT` and leaves the selected snapshot unchanged.

For `WorkerRegistryService.GetWorker`, the Root directory selects the authenticated certificate's
role and enrollment on the same committed view. A Worker can read only
its own ID and cannot supply an expected fence or a minimum applied log
position. A Coordinator still needs a live registry credential and lease.
Both paths authorize again after reading the Worker. Membership, route,
process and recovery checks apply to the original view and its recheck.
No role or permission is cached between calls.

The `CoordinatorMembershipService.ReadCoordinatorEnrollment` RPC uses one committed view to bind the caller's
TLS certificate to its enrolled process and look up that Coordinator ID.
The result must contain either `member_absent` or the exact `member_fence`.
A retained member supplies its fence even after lease expiry or retirement.
The lookup exposes no peer endpoints. The Java client copies this result
into the registration precondition. A replacement must use a different
process incarnation. The state machine requires an exact predecessor fence
and either committed retirement or lease expiry at the operation time.
An unexpired Registered, Ready or Draining member blocks replacement.
A successful replacement advances the generation and token. The member
version advances from its previous value, which can also reflect intervening
renewals. Registration alone grants no Ready lease and confirms no physical
exit of prior work.

The Java Coordinator uses one monotonic budget of at most ten seconds for
enrollment lookup and the following membership mutation. If enrollment
exhausts the budget, the client sends no mutation and keeps no pending
operation. Once dispatch starts, a lost response leaves the original
request available for resolution. A later status request
can confirm a historical receipt. The usable registration or renewal lease
remains bounded by both its original submission time plus the requested
duration and the expiry in the receipt. A delayed response cannot extend it.

The Worker checks cancellation, interruption and its remaining time before
dispatch. When the pinned channel reconnects, renewal, drain, unregister
and original-operation status requests wait for transport readiness within
each request’s original deadline. This wait sends no RPC and does not
extend the lease. A request refused locally creates no pending operation. A live
Ready lease keeps its original expiry. If the response is lost after
dispatch, resolve the original operation before sending another mutation.
A positive renewal receipt with a stale revision or a different process
or pool keeps task admission closed. The Worker can still check the
original operation. A confirmed fence ends the session.

A Worker registration has separate limits for metadata (1 MiB) and the
capability inventory (3 MiB). The decoder checks the remaining
metadata allowance before allocating the rack identifier and each locality
entry. It checks the entire metadata budget before copying the inventory.
A lease-only
renewal retains the exact charge for the static registration and its lease
record. The registration digest, enrollment epoch and original command
binding still have to match.

Worker point and Watch reads use the scope, clock floor, generation and
applied revision from their pinned Raft view. A paginated list owns a
separate snapshot and validates it independently. Each new page rechecks
the original Coordinator membership and the owner of the pinned revision.
Cancellation during a page, failed validation or renewal of the original
lease closes the cursor. Start a new list to obtain a complete revision.
A failed page cannot be skipped by resuming the same cursor.

The registry service groups Worker membership, telemetry and paged reads
with the Coordinator membership and catalog baseline handlers. Both
use the same read position encoding. The host supplies one cursor seal
for the listener. Each consumer still verifies its own operation, actor and
deadline. Worker point reads, list pages and Watch batches carry the latest
authorization time and the shortened read deadline through response assembly.
The service rechecks both before publishing a result or retaining the
next list token. The catalog baseline, invalidation and configuration
policy handlers also retain the final Coordinator authorization through
response assembly. Both registries clear retained continuations when a
trusted clock sample is unavailable or invalid. A clock fault prevents
publication.

The Source stage protocol owns the bounded object inventory, transfer slots,
worker qualifications, independent observations and persisted state. Its
transition checks and the task frame codec use the `meta-capability`
crate. That crate pins the original-v2 canonical descriptor, function-contract
artifacts and generated Rust constants as crate-local versioned files; its build
script verifies only those local copies and never reads Java sources or
regenerates constants from repository paths. Admission bounds the request, seal
and write binding, then decodes each frame and compares its canonical bytes
once. The verified messages borrow their original input for the rest of that
selection. The state machine still checks current authority, expiry and the
exact object version, byte length and digest on each issue.

The protocol codec stores signed epoch seconds and nanoseconds exactly.
Operations requiring microsecond alignment reject finer values without
rounding. Duration arithmetic checks both the carry into the next second
and the timestamp range. The Raft read path samples the host's trusted clock
at the read barrier and again before publication. A clock failure or regression
makes the result unavailable. Expiry at the publication boundary denies access.

Meta v1 transport uses bounded standard protobuf decoding: generated messages
accept unknown fields and arbitrary field order, so additive schema evolution
and Java/Prost oneof layouts interoperate without re-encoding equality. The
shared wire-size bound still rejects oversized frames, and malformed protobuf
frames are rejected before any handler. Canonical bytes remain enforced only
at signed or persisted intent boundaries: the canonical intent codecs, signed
manifests and refreshes, receipt bindings and stored canonical frames validate
the exact bytes required by their domain contract (for example, a second
ordering, duplicate member or unknown field inside an original canonical body
still fails validation).

Root group administration uses a single signed intent for provisioning or
refresh and exact receipt resolution. The host owns file and TLS handling.
The Rust group client and service map the three existing RPCs to the
protocol model. The Java client exposes `RootGroupProvisionClient` for the same
three RPCs, binding the canonical intent bytes to the selected root route,
administrator certificate and receipt/status expectations. The Raft owner
verifies the current administrator and selected root view before admitting an
operation. A single ReadIndex
selection retains the verified genesis marker, membership and the original
descriptor bytes including their committed revision. The same selection
checks that retention was released within the applied log. Refresh checks bind both
the original manifest and the previous authorization at admission and
again on apply. A known receipt must match the operation, creation position
and signed commitment. Current group status is a separate linearizable read.

Before activation, a provisioning witness permits bootstrap only. An
active non-root group needs a matching qualified witness. Its descriptor's
record revision must be at least the activation index and no later than
the selected root applied index. The descriptor digest alone does not
bind that revision. Directory lookup, group status and snapshot validation
check the record against those bounds. A bootstrap acknowledgement binds
the original creation and membership log IDs to the selected replica and
its process. Activation ends access to the pending placement.
See [non-root group operations](../deployment/meta-server-bare-metal.md#provision-or-refresh-a-non-root-group).

The root administrator can read a snapshot role or a specific voter's grant
through the Java client's `readRoleSlot` and `readGrantSlot` methods. Each
call supplies an explicit pending scope attempt, floor advance attempt or
expectation of no pending work. One authenticated read returns the current,
pending and ordinary versions at the same applied position. The selected
placement includes the live storage generation. Historical grants retain
their original generation for comparison and cannot authorize a replacement
replica. An empty slot describes only this observed position. It cannot
establish that a previous proposal will never commit.

A Worker point lookup and the start of a list use the activation version
from the same route check that verified the scope and its committed clock.
During a list, the first member selects the root and registry authority
epochs for that pinned view. Every member still needs its own permanent
process identity, enrollment, lease and lifecycle checks. The server checks
the list owner again at page boundaries and reads fresh epochs for a new view.

For a live Worker registry, execution owner or source publication scope,
`readScopedArchiveRoleSlot` requests the activation witness and digest of
the entire retention policy record at the same applied position. The v1
`RootRecoveryControlService.ReadRootSnapshotSlot` request sets `include_archive_selection` to true
only for an explicit role selection. An ordinary read omits the field.
The service rejects explicit false and selection on a grant. The client
rejects a missing or unsolicited pair, including a response from an older
server that ignored the request.

For a snapshot role or grant mutation, the leader checks the administrator,
permanent process, archive state and target activation at one ReadIndex.
An invalid issuing identity cannot use the target check to discover a stale
route. Only explicit recovery and floor-advance operations may select a
provisioning target. Apply rechecks current authority and the expected
preimages before writing.

The root administrator can pass that selection to `issueScopedArchiveRole`
alongside the current anchor, target and expiry. The write compares the
ordinary record, live witness and policy before committing. The current and
pending recovery versions stay independent. If the result is unknown, read
the slot and reconcile the original attempt before acting. An empty
observation cannot settle an unknown write.

The source publication path owns a single atomic transition in
`meta-state-machine::source`. The protocol defines the stable intent,
canonical encodings and receipt values. Selection pins one generation and
records the exact preimages used by authorization, including absent keys.
The write, task, session and catalog planners check current authority before
receipt admission. A replay returns the original outcome without starting
external work. For a new operation the state machine checks recovery coverage
where required and stages all changes, quota deltas, watch records and the
receipt in the same storage batch. A storage fault aborts the operation.

Managed Iceberg catalog writes, file space changes and storage profile
changes require a Ready Coordinator with current enrollment, a matching
credential and a live lease. The state machine checks this evidence before
receipt replay and again when applying a new change. Draining and retired
Coordinators cannot submit these changes or recover their receipts.
Existing execution reads have their own lifecycle rules.

The earlier of the request deadline and the exclusive lease expiry limits
proposal queueing and publication. A cold receipt lookup selects authority
again and shortens its budget if the current lease ends sooner. A clock
rollback before dispatch stops the proposal. If a submitted change loses
authorization before its reply can be sent, its outcome remains unknown.
Resolve the original operation under current authority before retrying.

The Coordinator opens each authority through a selected SDK scope. The
scope binds a directory cut to a pinned mTLS channel. Selecting a different
role preserves the complete cut and checks the cluster and group on the
new channel. A journal history or acceptance read uses the same issuer
channel as its source actor proof. It checks the dedicated journal
provider separately.

An upload target includes the provider, storage scope, exact key, length
and expected content digest. After the provider acknowledges a write,
the SDK also records the immutable object version. Catalog configuration,
source frames and query journal events use the same exact-version checks.
Neither a target nor a version reference authorizes a new upload.

The Java client takes a snapshot of retained operation IDs, encoded intents
and their protobuf receipts. A caller may reuse its backing buffer once
the call returns. Reusing that buffer cannot change a pending operation,
the digest used for reconciliation or a previously verified catalog cut.
The channel size limit applies before the client copies a message.
For a paged catalog baseline, the client checks the complete stored keys
and cells against the byte limit. It independently checks the cumulative
encoded records, including unknown protobuf fields, against the same
limit. If either total exceeds the limit, the entire baseline fails.

The local Stage acknowledgement store retains independent copies of the
start, current and previous operation IDs. Its durable Raft position
contains the term, node ID and index. The store rejects extra position
fields that would be lost on disk. Deletion requires a match on the
original start, digest and committed object. The store allows 256 distinct
keys. A pending file occupies a slot even without a confirmed record.
An interrupted update can leave both files for one key. Reopening the
store never promotes a pending file. Only an explicit advance or release
can remove a pending update after verifying it is the direct successor.
A torn or unrelated update blocks changes to that key.

This local record cannot
authorize a write or replace the Stage import journal. Production Stage
imports still use their existing journal.

The Java client checks cancellation, interruption and the remaining
deadline before dispatch. A local rejection cannot start a status RPC.
After dispatch, a lost reply to a FILE or Managed Iceberg mutation can
trigger one lookup of the original operation while the caller is still
active. The client never resends that mutation during reconciliation.
Cancellation after dispatch cannot prove the operation was rejected.

For example, an execution request enters `meta-service::execution`. The shared
codec validates required fields, route epochs and timestamps. Transport identity
comes from the verified TLS connection. The service selects an owned group and
passes one ordinary request deadline through the consistency and authorization
checks. The local limit is five seconds. The caller's earlier deadline wins.
Catalog bootstrap and recovery retain their explicit budgets. A failed or
noncanonical trusted clock makes the ordinary operation unavailable.

A Worker execution proof uses one pinned state view. When the caller's role
registry is the exact root or target scope already selected, that selection
also supplies its route and lifecycle. A different registry still requires
its own lookup. The service checks the original request budget, lease and
proof expiry again after bounding the encoded reply and before publishing it.

A table-free task carries a separate Coordinator approval bound to its
original execution, Worker identity, attempt, network request, admission seal
and accepted journal event. Before signing, the Coordinator reads the live
execution anchor and matches the original execution, owner, process
incarnation, fencing token and acquisition time. A renewal may extend the
lease. Approval ends at the earliest of the task deadline, the observed
lease expiry and five seconds from the start of selection. A missing or
replaced owner prevents signing. Meta validates the signature against the original
enrolled Coordinator leaf. It checks the Worker transport identity and Ready
lease, the execution owner, active tenant membership, the original SQL
admission and its receipt, and the matching open journal record and index in
the same view. A terminal transfer, local statement reservation or
conflicting write authority closes this path.

That view must contain exactly one open, unexpired `table-free-output/v1`
window for the execution. The original owner opens attempt 1 after journal
acceptance. Its one credit covers slot 0 and the first, still dispatched
`PURE_IDEMPOTENT` attempt. The roster and its immutable manifest both bind
the SHA-256 digest of the canonical admission seal. The slot binds the
complete attempt digest and uses its first 16 bytes as the attempt ID.
The dispatch binds the original request checksum and the digest of the
serialized Worker execution identity. Missing or competing windows, a
reservation without dispatch, replacement, terminal state or returned
credit prevent admission.

The proof cites the dispatch revision, expires no later than the window,
and echoes the SHA-256 digest of the signed approval. The complete proof
request remains bounded to 4 KiB and the approval to 3 KiB.

An empty approval selects the existing source task path. A nonempty approval
never grants access to tables or writes. Invalid or expired approval cannot
select a different authorization path. The Coordinator and Worker must both
verify the table-free plan and bind the canonical request before execution.
The planning pass binds the authenticated subject even when there are no
relations. Requests for table data, columns, metadata, row filters or masks
still fail at their individual authorization checks.

Execution ownership and Worker task proofs share an execution service while
retaining different authorization rules and message limits. Missing state at
an observed revision, rejected requests and unavailable authority are distinct.
A failed response after dispatch cannot establish that a mutation did not commit.

User-facing Meta services report business availability and rejection in-band
through typed `oneof` results (`WorkerUnavailable`, `CurrentAnchorUnavailable`,
`RootRecoveryUnavailable`, `SourceAuthorityUnavailable`,
`TaskWindowUnavailable` and the per-domain rejected messages) whose reasons use
generated proto enums. The gRPC status boundary is reserved for transport and
protocol failures: mutual TLS chain extraction (`UNAUTHENTICATED`), malformed or
oversized frames (`INVALID_ARGUMENT`/`RESOURCE_EXHAUSTED`), explicit per-service
admission limits (`RESOURCE_EXHAUSTED`), reverse backup authority and the
peer-listener surface. An in-band `unavailable` on a mutation does not prove
that the mutation was not submitted; clients resolve the original operation
under a fresh status deadline. An explicit typed rejection proves that
the operation did not commit. A missing receipt alone leaves it unresolved.
Java clients validate generated reason enums with exhaustive switches and reject `UNRECOGNIZED` values instead of relying on
numeric ranges.

On the PostgreSQL execution path, the execution anchor store checks
tenant reservation integrity at startup. A reservation must match its
execution anchor. There is no separate capacity writer in the coordination
provider.

The execution owner records the tenant of a limited query on its anchor.
A grant and its tenant reservation commit together. The state machine
counts reservations in the selected tenant range and verifies each
against its anchor. Both the requested ceiling and the active tenant's
signed concurrency limit apply. Each canonical tenant record ends with
four required big-endian integers in this order.

| Signed limit | Width in bytes | Valid inclusive range |
| --- | ---: | ---: |
| Concurrent queries | 4 | 0 to 2,147,483,647 |
| Queued queries | 4 | 0 to 2,147,483,647 |
| Queries per day | 8 | 0 to 9,223,372,036,854,775,807 |
| Scan bytes per day | 8 | 0 to 9,223,372,036,854,775,807 |

All 24 bytes are part of the signed input. Generate a fresh bootstrap
roster, scope policy and recovery evidence before provisioning this format.
The reader rejects a short record and never supplies missing limits.

The signed roster root binds the hash of all initial rows together with
the hash of the immutable tenant rows, including an empty subset. Import
completion verifies both inputs and retains the initial row digest in
the completion receipt. During reopen or snapshot installation the reader
hashes the tenant rows in the same scan, combines that result with the
retained initial digest and checks the signed root. A replacement limit
of the same size, a changed receipt digest or an unexpected tenant fails
verification. Session updates after activation can change other rows
without changing this proof.

The source issuer freezes one authenticated request per query ID.
The origin explicitly selects an ordinary request or a session revision.
An ordinary request carries no session properties and expires at its
original freeze deadline. A selected session keeps its original expiry.
Both use the same operation key so a retry cannot change the origin.
The scope digest binds the tenant and raw fingerprint. For sessions
it also binds the UUID and revision. Only a selected session can supply
session assignment evidence. A reader checks the origin and the matching
presence of the session fields before accepting the observation.
It also selects the freeze receipt and admission on the same read
view. Their revisions must match. The receipt binds the exact operation,
issuer, intent and original deadline. A status deadline cannot replace
the original deadline. An imported admission without the corresponding
receipt cannot establish a new foreground authorization.

For the initial journal event, reservation, start, verification and commit
each read the admission and its original freeze receipt from one view.
The receipt must identify the same revision, admission digest and time
interval. The execution grant must belong to the same tenant. A lease yield
or expiry keeps the reservation.

Before a Coordinator executes a statement locally, it reserves that work
on the accepted query's execution anchor. The write checks the open journal
record, its idempotency index, the tenant slot, the process credential and
the exact grant version together. It also rechecks the current source policy,
tenant membership, original admission and freeze receipt in the same view.
The Coordinator cannot start new local work after admission expires, even
if it still holds a live execution lease. Both standalone and session SQL
carry the frozen admission expiry from the first journal event to the
reservation. The earliest of that expiry, the operation deadline and the
observed lease expiry bounds the conditional write. A conflict read and
any subsequent write retain that limit.

The marker records the process domain,
incarnation and original fencing token. A second reservation is rejected.
The same process can confirm physical exit after a lease expires. The
confirmation advances the version without extending the lease or issuing
a new token. A successor can retain a predecessor's completed marker.
Until exit is confirmed, the execution stays out of the takeover index.
The reservation retains the space to restore that index and to record
the exit receipt, even when unrelated operations fill the remaining
capacity. Snapshot verification recomputes both charges from the
execution anchor and the accepted query. For each retained work receipt,
the verifier checks the current execution record by ID. A renewal or
handoff cannot change the original process domain or undo a confirmed
exit. Receipts already archived need no additional lookup during this check.

The execution client checks that the complete status request, including
the original mutation and a new deadline, fits the 16 KiB request limit.
An operation cancelled before dispatch has no pending status. One renewal
may proceed alongside local work reservations and exits. If a reservation
receives an explicit conflict, the Coordinator can make one new reservation
against a newer version of the same grant with a longer lease. It keeps
the original time limit and verifies that no reservation exists.

Within a Coordinator, bulk takeover and yield wait for in-flight ownership
operations to finish. Reads and individual mutations can proceed together.
Queueing consumes the original operation budget. Before sending a queued
request, the Coordinator checks cancellation, the remaining budget and
any unresolved operation that could affect the request.

An unresolved reservation or exit blocks further actions on that execution.
Other queries can still renew their leases. The client looks up the original
operation without resending it. If the receipt is missing, a second read
must cover the full Raft log position of that lookup. It must show the
same grant with no marker for a reservation, or the original unexited
marker for an exit. A newer grant version prevents a late conditional
write. At the same version, cleanup requires both an expired execution
lease and proof that the committed registry clock has reached the original
operation deadline.

The client obtains that proof from the live Ready or Draining membership
receipt for the original channel, cluster, group and process fence. It
subtracts the fixed lease duration from the acknowledged expiry and rounds
down to whole milliseconds, the precision of the durable heartbeat. The
missing-receipt lookup must cover the membership revision. A delayed
proposal with an earlier timestamp would regress the registry clock.
A proposal at or beyond the deadline cannot apply. This proof only clears
the local block. It cannot authorize dispatch or certify physical exit.

When an execution renewal overlaps shutdown, its caller can wait for the
single membership transition already in flight. Waiting ends at the earlier
of the original operation deadline and the previous lease expiry. Only a
newer acknowledged revision of the same process fence can confirm the
transition. A missing reply leaves the renewal unconfirmed even if a later
lookup resolves it. Draining continues to block new admission.

Acquisition, takeover, renewal and release commit the ownership change
and its receipt together. An absent hot receipt only establishes absence
when the archive is empty or the current archive root also proves that
the operation is absent. An unavailable archive leaves the request pending.
Once the committed clock excludes late application, that proven absence
clears only the original local request. It cannot deliver a grant or
confirm a release. An exact receipt for a grant that the caller never
received keeps it out of the published roster. The Coordinator needs a
fresh successful renewal before publishing current leases.

If the terminal journal write fails, cleanup can still cancel and drain
the original work. After drain, the same process can confirm exit with
a new operation ID. The terminal event stays pending and the tenant
charge remains in place until the normal retirement checks succeed.

An ownership observation can report readiness to retire. The mutation
checks the current owner, token, version, coordinator work, read windows,
task windows and journal again in the selected generation. Unfinished
tasks and an unfinished journal prevent replacement. A successful
retirement removes the reservation and keeps a retired record for
subsequent observations. That record still consumes storage capacity.

The execution budget reserves room for each active task window and its
full slot allocation. Closing a window replaces this reservation with the
number of actual retained root and slot records. Released credits can
be reused immediately. The retained rows continue to count against the
group's snapshot record limit. Snapshot validation reconciles the
retained count and the set of tenant reservations against their primaries.
For an unfinished journal, the grant must still match the original
Coordinator, process incarnation and fencing token. A completed journal
can retain its original owner after a successor receives a higher token.

Query journal frame reads select the accepted record and its optional
terminal event on one pinned view. The issuer and object provider each
require their own current authorization. The provider must match that
same accepted record, including the terminal reference when present.
Claim redemption uses the original time sample for both the caller deadline
and the sealed claim lifetime, then checks again after selecting and
encoding the frames. A later request starts a fresh authorized selection.

For a journal mutation the leader checks the selected member, execution
owner and applicable query admission deadlines at dispatch. The replicated
command carries that observation without changing the signed intent.
A receipt from the live log or the archive requires valid authorization at
delivery. An expired grant after a commit cannot turn the outcome into a
definite refusal. Only an original START authorizes physical work. An ACK
can preserve the original starter's known object version after foreground
ownership ends. Receipt lookup uses its own status deadline and cannot
issue another START. A conflict with a retained terminal event expires no
later than the event's replay window.

Coordinator and Worker membership changes sample the leader's trusted clock
again inside the serialized proposal gate just before append. The selected
actor, original operation digest and absolute deadline stay fixed. This
orders a queued registration behind an intervening renewal. A backward
clock step or an elapsed deadline blocks dispatch, and every replica still
checks the resulting sample against both the root and registry clocks.

A Java Coordinator membership session can poll the catalog journal without
suspending query admission on a verified empty interval. A changed interval
closes local admission before waiting for any concurrent renewal. Renewal
alone cannot restore it. A failed poll also closes admission for the same
installation. After applying changes, the caller commits the verified
interval or installs a complete baseline. A lost acknowledgement is resolved
with the original request.

Meta clients compare applied positions within one Raft group. Term, node
ID and index must all be present. At an equal index the full log ID must
match. At a higher index the term and node pair may not move backwards.
All three fields use unsigned comparison.

The Raft read path checks a quorum barrier and the local applied log before
opening a domain observation. Coordinator reads bind the before and after
checks to the same certificate, actor registration and live lease. For a
Worker point lookup, a clock rollback after the final authorization invalidates
the result. A permanent Worker identity is useful for fencing a revoked
process. Its identity alone never confers access.

After Watch acknowledges a complete cut, the Coordinator can use its Ready
Workers while telemetry is still in flight. It applies the new membership
and transport fences immediately. During the next poll, the registry can
still use its own verified observation for the exact same Ready lease,
route, generation and activation. The original observation and deadline
must remain live. A changed lease, absent result or failed poll discards
the exact polled value present when the read began. A delayed failure
cannot discard a later successful poll, even at the same Worker sequence.
A poll at the same sequence cannot replace a direct report. Poll replies
must not regress the applied log position or observation time. Removing or
fencing a member discards its sample when the new view is published. An incomplete
or expired cut cannot supply placement candidates.

When a Worker telemetry tick coincides with hard lease renewal, only the
independent sampler waits for that operation. It reads the confirmed Ready
lease and releases the renewal lock before collecting load or sending an
RPC. A missing, unresolved or draining lease supplies no new capacity.
Task admission remains closed throughout an unresolved renewal.

A soft telemetry sample cannot extend a Worker lease. Publication checks
the current authorization deadline after acquiring the sample lock. After
a renewal the same sample still expires at its original lease boundary.
A fresh sample under the renewed lease can replace it. A delayed report from
an earlier process cannot overwrite the current sample. Within a group,
the applied log position, lease revision and process fence must not regress.
On a group transfer, both the ownership epoch and the root directory
revision must advance. Log positions from different groups are independent.

The task-window state machine validates the root, slot identities and revision
bounds for reads, writes and snapshot verification. Every stored dispatch
must match the plan roster digest on its window root. This includes older
attempts after replacement and after drain. A mismatch prevents use of
the window as proof of release. Snapshot validation checks
each window's complete slot set once. It also verifies that every stored slot
has a corresponding root and that the total matches the expected slot count.

New task-window actions require the authenticated Coordinator ID and process
incarnation to match the execution owner. A second Ready Coordinator cannot
act by copying the current fence. An execution that has never been acquired
produces a stale-owner rejection. A missing anchor with a surviving matching
owner index or window root is a storage inconsistency.

The Rust MetaServer also owns the V17 S28 bounded TaskWindow runtime for
execution-scoped task issuance and recovery. A TaskWindow binds one exact
execution/window identity, the current per-scope ExecutionAnchor owner fence,
the execution scope fence (`owner_epoch` and `authority_epoch`), an immutable
roster root covering the plan/split/task roster and expected participants, a
finite quota envelope (reserved credits, slot count and scope fence) charged to
the existing execution budget, and an expiry. Only the bounded window root,
slot outcomes, coverage bitmap/frontier and immutable manifest references are
stored in Raft; complete plans, canonical task reports, output fragments and
evidence remain in immutable data frames or manifests. The registered
typed TaskWindow RPC service exposes Open, Reserve, Dispatch, Complete, Cancel,
Replace and CloseEmpty over mTLS with per-method pre-decode bounds, ReadDeadline,
try-acquire admission, idempotent receipt replay/resolve and no generic KV
surface.

On the selected execution owner channel, Java callers can prepare an Open
or external-write Reserve with `taskWindows().begin(draft)`. Save the returned
operation's `original()` before its single `submit()`. After a lost reply,
use `resolve(original, statusDeadline)` with the saved request. A missing
result grants no permission to resend or release credits. Replace requires
a fresh read of the undispatched reservation through `prepare`.

If a window opened but never issued a reservation, use `closeEmpty(draft)`
with its original execution owner fence and the Open receipt's
`applied_revision` as `opened_revision`. Use a distinct operation ID and
retain the original request for resolution. Only the same authorized
process can withdraw this unchanged window. Expiry alone does not return
quota. CloseEmpty can succeed after expiry if the opening is still intact.
A prior reservation prevents withdrawal even after its credits are
returned. A successful withdrawal releases the window quota once, retains
the cancelled root and rejects late reservations.

The Coordinator checks the current Ready lease during initial query journal
publication and before issuing a read approval. If a renewal is already
underway, these checks can wait for that exact transition within both the
prior lease and the request deadline. An unresolved renewal, a different
process or an expired deadline stops the operation. Waiting does not
repeat a provider write or extend the grant.

Before signing a table-free output task the Coordinator reads window
`table-free-output/v1`, attempt 1, under the original execution ID. A
different Worker or task ID cannot reset this identity. An existing
window (including a released one), an unavailable authority or a missing
answer stops issuance. Only explicit absence allows the remaining checks
to proceed. This read does not reserve a slot.

The source policy must explicitly enable task-window objects with bit 32.
The four source-frame purposes require mask 15. A site can add semantic
definitions (16), task-window objects (32), or both, producing masks 31,
47 or 63 respectively. Under the configured, versioned source root,
the Coordinator stores each original at
`task-window/<tenant-sha256>/<execution-sha256>/<purpose>/<content-sha256>.pb`.
The roster contains the canonical admission seal. The report contains the
full retained Worker report. The Worker authorization read checks the
selected policy, exact tenant and execution namespace, scope, provider and
roster digest. A catalog, SQL journal or source-write grant cannot grant it.

Before sending the only request the Coordinator uses `tableFree` to open,
reserve and dispatch one idempotent slot. Each operation has a distinct ID
and an original request saved in the protected process admission directory.
Each original object has a single PUT following its durable START. The
Coordinator records its acknowledged version before reading and verifying
that exact version. Keep this directory with the original process ledger
and restrict access to the owning service account. A new process cannot
adopt its predecessor's operation. Transport uncertainty permits only an
exact status lookup. A missing receipt or uncertain upload holds the work
for reconciliation and never permits retransmission.

The drain listener requires the same attempt and original seal. A successful
Native report must prove physical owner release and complete one of one
work units. Complete binds the exact verified report version. Cancel accepts
only independent drain evidence for a failed or cancelled attempt. Unknown
delivery or a disconnected Worker never establishes release. Retirement
requires a released receipt with zero outstanding credit.

Before sending task bytes, `taskWindows().dispatch(draft)` prepares the
transition for the exact slot, attempt, Worker incarnation, task, plan
roster and request checksum. Save and submit it under the same single-use
rule. A committed Dispatch prevents replacement of that external write.
It cannot establish delivery, current Worker authorization or physical
drain. Callers remain responsible for durable scheduler state.

Use `complete(draft, taskId)` with the original task ID and report digest.
The client verifies the report against the operation and the union of its
coverage intervals. A finished attempt may still be draining. Completion
of all roster entries does not by itself return outstanding credits.
For a dispatched attempt, `cancel(draft)` requires the original request
checksum and independently obtained drain evidence to release the hold.
A caller must retain the original evidence. The service checks the proof
digest's presence and encoding and does not inspect the Worker process.

If a failed task reported that it had already drained, its credit has
already been returned. To close an open window in this case, submit Cancel
for that exact attempt with the original request checksum, set both
`cancel_window` and `proven_drain`, and supply the original completion
report digest. All attempts must have proven drain. This closes the window
without changing the stored report or returning the same credit twice.
A later drain update cannot serve as the original report.

A window covers between one and 64 slots. Completion requires exactly the
declared slots. Empty windows, excess coverage bits and out-of-range widths
cannot signal completion. Each slot retains at most four attempts. Replacing
an attempt does not release its credits until the original work is drained.
For a new transition, the execution anchor, its owner index and the issued
token high-water mark must still match the selected values at commit.
An operation cannot precede the anchor acquisition time. A known receipt
remains replayable under its own conditions after the anchor expires.
Draining an expired attempt still requires its original custody evidence.

The Rust contract groups identity, coverage, attempt history, persisted rows
and command validation by responsibility. The client supplies the execution
intent. MetaServer checks the owner, budget, transition and replay conditions
on the authoritative state.

Execution ownership reads, mutation receipts and resolution responses keep
the final authorization through response assembly, including a missing
result and a receipt recovered from the archive. A committed write whose
reply can no longer be authorized remains unresolved for the caller.
The client can resolve it using the original operation ID and intent.
A current execution anchor must also remain live at publication. The
same clock sample checks the request deadline, the Coordinator lease and
the anchor expiry, in that order. Worker telemetry uses the same final
authorization check for observations, missing members and missing samples.

Execution owner and task window proposals share the same queueing rule.
The earlier of the caller's deadline, the signed operation deadline and
the current authorization expiry bounds the wait for the proposal gate.
Before handing the proposal to Raft, the server checks the deadline and
rejects a clock rollback. It keeps the original command and receipt identity.
The server records its last checked dispatch time in the replicated command.
Each voter checks the execution anchor and window against that time, even
if the proposal waited while the signed request and Coordinator lease were
both valid. The operation ID, canonical intent and archive proof stay
unchanged. Once dispatched, a missing reply still requires resolution.

The execution group owns separate singleton terms for maintenance
(`MAINTENANCE_CONTROL`) and Coordinator control (`COORDINATOR_LEADER`).
A Ready Coordinator can acquire either with its registered process fence.
An epoch issued for one purpose cannot renew or release the other. The
Raft apply index of the grant becomes the epoch. Renewal preserves the
epoch and acquisition time and cannot shorten the grant or extend it past
the membership lease. Release requires the live holder and the exact epoch.
A later acquisition gets a higher epoch, including after a restart.

The `ExecutionOwnerClient.readLeadershipTerm` method requires the exact
purpose and distinguishes an empty slot from an unavailable read. Released
and expired singleton terms remain visible. Check the release flag,
expiry and full process fence before using a term. The term, execution
clock and mutation receipt commit in one batch. After a lost reply, resolve
the original operation. Reading the current term cannot prove the outcome
of a previous request. An unresolved mutation blocks further mutations for that purpose on
the same client. The other term and execution anchors can still renew.

Table maintenance uses a separate `TABLE_MAINTENANCE` term for each stable
table UUID. The key is `table-maintenance:<table UUID>`. The holder is
`<Coordinator ID>:<attempt UUID>`, backed by the original registered
Coordinator process fence. Two attempts from the same process compete for
the same table. Neither can renew or release the other's epoch. A control
or scheduler term grants no table rights.

Use `ExecutionOwnerClient.readTableTerm` with the 16-byte table UUID to
observe the current attempt. Releasing the exact grant removes the table
slot. When a new acquisition reaches the execution record or byte limit,
MetaServer can reclaim expired table slots in the same atomic batch. An
empty slot cannot resolve a lost release reply. Resolve the original
operation by its unchanged intent and operation ID. Term records count
against the execution budget and are checked during snapshot recovery.

A compaction group has a single external-write slot. Its window ID encodes
the stable table UUID, original run UUID, table epoch, page and group.
The stage locator carries these coordinates together with the attempt UUID
and request digest. The receiver authenticates the Worker and compares
the locator against the original admitted request before providing access.

For these windows, MetaServer checks the registered Coordinator, run holder,
table epoch and expiry in the same commit as Open, Reserve and Dispatch.
Dispatch additionally checks the exact Worker process and endpoint.
A takeover blocks new effects under the old term. The original Open receipt
can still close an empty window, and a dispatched group still needs its
original completion or cancellation and drain evidence. An ambiguous
result must be resolved under the original operation ID.

Each protected publication must check its own authority at commit.
Existing database writes that lock a relational leadership row still
require that row in the same transaction.

A combined Coordinator with `coordinator.ha.ddl-leader-routing=true`
elects a control leader through MetaServer after its process becomes Ready.
A dedicated QUERY process rejects this option. A standby resolves its
redirect by matching the registered process and reading the same control
epoch again. Observing another leader's epoch cannot issue a local
materialization execution fence. During shutdown the process stops the
election and relinquishes control before it publishes Draining. Query
anchors stay bound until execution drain is confirmed.

A Coordinator configured for Meta membership takes its maintenance term
only after registration. In a combined deployment, scheduled quality
queries carry the original holder and epoch for both the count and the
sample. The server verifies the generated SQL, execution identity, tenant
and source snapshot selectors against the original plan. The issuer binds
the request digest to that epoch and the holder's registration generation
and token. A foreground request cannot supply this internal plan.

The execution group checks the term and execution grant at initial journal
reservation and again at commit. Losing leadership during object transfer
prevents publication of a new queued event. Keep the exact operation,
object version and tenant reservation until the outcome is resolved.
An unknown transfer cannot be run again to free capacity. This control
lease does not replace table publication fences or the file coordinator
lease. Never run independent JDBC and Meta elections for the same set of
maintenance jobs.

The current maintenance leader checks up to 16 expired candidates per
poll and closes at most one scheduled submission. This requires an expired
execution grant, a superseded maintenance term and a verified original
whose queued event was never committed. Outstanding work or dispatch
windows prevent closure. Elapsed time alone cannot resolve an unknown
upload. The leader resumes from the expiry and execution ID cursor within
its term. An empty scan produces no durable receipt.

A closure records the original event, digest and verification revision.
Looking up that exact submission returns `NOT_ACCEPTED`. A different
submission under the same key conflicts. Neither result authorizes a
second upload. After a lost reply, resolve the original operation before
advancing. The tenant slot stays charged through closure and takeover.
Only conditional retirement by the new owner releases it.

When the Java Coordinator uses MetaServer for execution ownership, an
unresolved acquisition must be checked against its original receipt.
The current owner record alone cannot establish that the caller received
the grant. A late grant cannot authorize dispatch. For an undelivered
fresh grant, the Coordinator checks the renewed roster and current version.
It yields a grant without a tenant permit. A charged grant requires a
positive retirement check and conditional retirement to free the slot.
For a confirmed takeover that was never delivered,
the first matching renewal and ownership read establish the recovery
version. A batch claim does not return individual versions. A later
renewal must show the same process, token, acquisition time and recovery
state. A current read must match that renewed grant and advance the
version. Only then can the Coordinator yield that precise version for
another recovery attempt. The operation retains the tenant charge and
predecessor work. Neither lease expiry nor yielding the lease proves
that physical work has stopped.

Each renewal checks up to 32 withheld grants within one shared second.
The Coordinator rotates a grant to the back of the queue when it attempts
the check. A failed check ends that pass so a single slow or unavailable
peer cannot consume the remaining renewal budget. Rows that did not get
a turn keep their position for the next pass.

Task windows use the execution owner's validated root and trusted clock.
They have an independent admission limit. Before publishing an observation,
receipt or missing result, the service rechecks the original wall and
monotonic time budget for that RPC along with the latest Coordinator
authorization. A cold receipt lookup keeps the earlier archive deadline
and the clock samples collected while fetching evidence. If authorization
expires while preparing a committed reply, an unavailable response leaves
the submission outcome unknown. Resolution can look up an earlier
operation after its deadline under a new status deadline. A timeout
cannot establish that an operation is missing.

For an external write that was reserved and never dispatched, the Java
Coordinator can use `ExecutionOwnerClient.taskWindows()` on its existing
authenticated channel. `prepare` reads the window once and matches the
execution owner, scope, roster digest, slot, task and attempt against the
original reservation. Every visible attempt must identify its credit
release state. Unreleased visible attempts set a lower bound on credits
used because prior attempts can retain credits and costs can exceed one.
A missing, changed or unavailable reservation yields no submission handle.
An eligible replacement shares the same deadline
with the read. If dispatch wins the race, MetaServer rejects replacement
of that external write when it applies the command. A different slot can
finish a range covering this slot between selection and commit. Its coverage
may appear in the committed receipt. That receipt proves supersession only.
Dispatch requires a separate current authorization.

Preserve `Replacement.original()` before the single `submit()` call.
After a lost reply, use `resolve` with that exact request and a fresh
status deadline. A missing receipt leaves the outcome uncertain. Neither
a status read nor an expired window proves worker drain or releases credit.

Confirmed coverage is the strict contiguous prefix from roster index 0;
out-of-order and partial completions are accepted, duplicates and overlapping
conflicts are rejected, and the root is complete only when the whole expected
roster is confirmed. A maximum window ID, completion count or latest receipt
never proves a missing prior completion. Unknown external writes remain
UNKNOWN and are never treated as complete or blindly retried. Replacement is
limited to a never-dispatched attempt or a task whose declared sink contract is
explicitly pure/idempotent, with a new attempt id and explicit supersession.
Quota and slot capacity are released from the execution budget only after
proven worker drain or terminal custody; expiry, TTL, maximum counts and
restart never release custody. Cancelling a superseded dispatched attempt
preserves the newer replacement attempt and requires a proven drain before
releasing the superseded attempt's hold. Scope budgets are immutable,
root-provisioned policies: an invalid, overflowing or locally unrepresentable
budget is rejected as a typed capacity/authority outcome without committing a
partial scope or quarantining the applied state machine. The runtime is
qualified by protocol, state machine, snapshot/restart and live
production-listener tests, including coordinator replacement with an unchanged
scope fence and a real mounted TaskWindow RPC service. A single-host
three-voter production-runtime qualification exercises scope budget
creation/replay/conflict, concurrent reservation capacity, cross-scope
isolation, stale fences, leader failover with quorum loss/denial, and restart
durability of committed occupancy; it does not substitute for cross-host failure-domain qualification.

The Java client and the backup provider share the bounded message
boundary in `org.pangrova.metastore.client.codec`. The transport codec
enforces the configured frame size and decodes standard protobuf messages
(unknown fields and arbitrary field order are tolerated); canonical byte
equality remains enforced by the domain intent, receipt and stored-frame
codecs. The client owns the authenticated channel and checks the remaining
call budget before dispatch and again on return. `MetaClientConfig` accepts
an explicit `tlsServerName` separate from the dial hostname, so a resolved
address or NAT endpoint is dialed while TLS authority/SNI verification still
uses the selected DNS name and the exact leaf pin remains mandatory. Encoding
and decoding never start another RPC.

In the Java client, `MetaWireCodec` encodes the exact directory route and
converts timestamps shared by the generated RPCs. Route epochs and revisions
retain their unsigned 64-bit representation. Both timestamp fields are
required. The nanosecond fraction must be between 0 and 999,999,999. Each
operation selects its own precision and deadline before encoding. The
execution-anchor decoder checks the anchor identity and lease separately.
The Java client checks execution and process IDs against the server limit
of 128 Unicode scalar values and process incarnations against 64. It rejects
unpaired surrogates before encoding. It treats a malformed identity in a
root recovery anchor receipt as data loss. A scoped role write with a stale slot selection
and a new intent is denied. Reading the slot after restart returns the
original role alongside the independent installation role. To issue any
snapshot role or grant, the client requires the dedicated root recovery
execution ID. The server checks the current actor and fence. A retained DDL
owner uses the ordinary execution ID rules, including the reserved recovery
name exclusion. Its historical coordinator name and incarnation keep their
original 4096-byte limits.

The Coordinator, task publisher and registration client use the same
ordered partition list from `OriginalArrowInputTaskPlan`. A partition
describes the planned input. Object counts belong to the winning result
and do not participate in the partition identity.

Before uploading an original Source task, the Coordinator checks the
execution, task and worker selectors against the 128-byte UTF-8 limit for
this RPC. It validates the accepted Lance parent snapshot against its catalog
deployment, including the table ID and generation, manifest identity and exact
storage scope. Task registration requires the Lance `V2` naming scheme. The
Coordinator rejects a `V1` parent or a missing generation or scope before
uploading either frame. It also checks the millisecond deadline, frame sizes
and partition count (1 through 256). Registration checks the length and SHA-256
of both immutable references against the original task and write binding.
These limits apply to the task selector. They do not change historical
receipt decoding.

The original task registration RPC checks the canonical three frames, the
selector and the immutable references before proposing a registration.
The task protocol and Worker inventory use the same descriptor identity.
Both hash the normalized dependency closure of `runtime.proto`. The digest
of the complete descriptor file verifies build provenance only.

A restored Lance head alone cannot authorize a new append. Import its
accepted reservation, elected journal, original task and frame records,
and observed stage together with the matching catalog revision and access
grants. After activation, install both the Native and source-frame provider
qualifications for that source. The current Worker inventory must match the
signed release and its Ready registration must advertise the TLS copy endpoint.
Each new append still requires its own live query admission,
issuer attestation and execution owner.

Only this RPC can submit a registration. The generic task mutation accepts
plan freeze, issue, finish and election. The Raft replica derives registration
from the selected plan and uses the same authorization, receipt and archive
checks as ordinary source mutations. If a cold lookup is necessary, the
second selection must produce the original intent digest. A new lookup
cannot extend the original request deadline.

For source acceptance, preparation, staging, task operations and INSERT
revocation, the authorization ends at the earliest expiry of the evidence
required by that action. This can include the Coordinator lease,
execution anchor, Worker lease and subject credentials. The service checks
this bound again after encoding the registration reply. An expired reply
returns `Unavailable` and leaves the original outcome to be resolved.

The Java issuer, catalog, publication and file registry clients share the
generated `SourceAuthorityService.MutateSourceAuthority` method. Each client enforces
its own request and response size limits. The original route, operation ID,
intent digest and absolute deadline travel together. The transport also
checks the remaining monotonic budget before dispatch and after the reply.
This includes both file-space and storage-profile mutations. The server
allows up to 68 KiB for a source mutation or status response so that an
admitted storage profile can be returned with its receipt. The self-actor
and SQL session read methods retain their 16 KiB response limit.

When the SDK selects the current issuer, catalog configuration provider
or query journal provider, only an explicit permission denial is reported
as `PERMISSION_DENIED`. An expired request reports `DEADLINE_EXCEEDED`,
capacity reports `RESOURCE_EXHAUSTED`, and loss of quorum reports
`UNAVAILABLE`. A missing result or unknown rejection code reports
`DATA_LOSS`. None of these results can issue an actor proof.

The issuer, catalog, publication and file registry clients can resolve an unconfirmed
operation by sending its original request under a bounded status deadline.
A matching receipt reports the original outcome. Only an explicit entry
response to the mutation can allow a new external action. An absence
observation must match the operation ID and intent digest and include a
complete applied log ID at or beyond the route revision, with an observation
time before the status deadline. Absence at that revision does not rule out
a later commit. An invalid response, denied lookup or unavailable service
cannot establish absence or authorize a retry.

For a selected read, MetaClient checks the route, applied log position
and observation time before delivering the result. A requested Catalog
or FILE authorization revision must match exactly. An invalid timestamp
or a mismatched revision in a successful reply produces `DATA_LOSS`.
A proof with a five-second lifetime can only shorten the caller's
remaining budget. Query journal transfers also check the original
monotonic deadline and the remaining wall-clock lifetime. A stored SQL
session's expiry remains separate from this short observation window.

The Rust MetaServer's S29 FILE/Stage namespace slice uses the same
`system/security-source-publication/v1` SourceAuthority scope rather than a new
Meta service or Raft record family. It owns only the authoritative Volume/Stage
namespace records (stable UUID incarnation, catalog/schema/name mapping,
external/managed binding, location, managed prefix, directory flag, owner and
comment) and immutable named storage-profile definitions/revisions (including a
stable incarnation, canonical option ordering and historical revision lookup).
Deterministic apply derives file-space UUIDs and profile incarnations from the
original operation identity, validates credential-free canonical locations and
external-location non-overlap, enforces unique type/catalog/schema/name and
profile names, supports create/if-not-exists, alter, rename, drop, profile
create-if-absent and unregister/recreate with retained revision history, and
shares the existing receipt, archive-admission, budget and snapshot accounting.
FILE registry queries and mutations use the same state-machine selectors for
space names, stable identifiers and storage-profile revisions. Raft checks the
Coordinator's authority and pins the read view before selection. List operations
validate the indexes before filtering. Two names for one space, a dangling
index or a profile pointer to a different revision indicate corrupt state.
Such reads fail closed and quarantine the affected store. Hitting a scan budget
also stops the read, but does not establish corruption. Scans use bounded pages
within the exact registry prefix and charge historical revisions to the total.

Only bounded namespace/profile cells reach Raft; file bytes, multipart state,
directory pages, per-object versions and manifests remain in native formats and
object storage, and provider credentials are never accepted or returned by Meta.

The typed `pangrova.protocol.meta.v1.SourceAuthorityService` mutation actions
(intents 41/42) and the `SourceAuthorityService/ReadFileRegistry` RPC expose
recorded mutations and bounded point/list reads
for an authenticated current Coordinator actor over the existing source route,
with `ReadRoute` echo and applied/observed cuts; reads require no read-only
fallback. The Java `FileRegistryAuthorityClient`/canonical intent codec bind the
same bytes and receipt/cut checks. If a mutation loses its acknowledgement,
the file registry client sends the complete original request to the status
method within the remaining caller deadline. It never resubmits the mutation.
A matching receipt establishes the outcome. An unavailable or inconclusive
lookup leaves the outcome unknown.

At startup the Coordinator selects the FILE namespace, storage profiles and
subject authority together. Dedicated QUERY hosts register Volume, Stage
and storage profile SQL tasks even without a local catalog service. LIST
and REMOVE require a configured Worker file plane. ALTER STAGE REFRESH
reports FILE_STORAGE_NOT_CONFIGURED until a durable Meta directory index
is available. In Meta mode, SQL DDL, the Files API, Stage
import and training Dataset export planning share `MetaFileSpaceRegistry`
and `MetaStorageProfileRegistry`. Export planning resolves the current
declared storage profile through this selection. External Stage media
checks use the same subject authority and profile revisions. Failure or
denial by Meta ends the check without a JDBC lookup. Before a new FILE
authorization reads its ACL, it may wait for one already pending Ready
renewal within the original deadline. After issuance starts, losing
readiness or the pinned ACL invalidates the operation.

FILE namespace rows, name indexes, immutable profile revisions and
current-profile pointers use source key tag 70. Tag 34 belongs to the
Root directory. Both activation and snapshot recovery use the same
source key registry. A named profile read grant requires a current profile
and binds its incarnation. Dropping that profile advances the authorization
revision in the same batch. Reusing its name does not restore the grant.

Lance name lookup uses the ordered tenant, catalog, deployment, schema
and table key. Restoring an imported head verifies its identity against
the key. The prior packed head key is rejected. Use a matching signed
bootstrap and server build for this format.

`SourceAuthorityService.ReadSourceCatalogAcl` additionally accepts an optional exact
`SourceFileAclCheck` target (Volume/Stage/storage-profile privilege, object
kind, namespace and optional space/profile name) and
`resolve_tenant_from_principal`, which resolves one current active membership
inside the same pinned snapshot when no tenant claim is supplied. The Rust
state-machine read path and Java `SourceCatalogAclView` enforce the original
FILE privilege hierarchy, SCHEMA/CATALOG namespace cascade, space-kind
isolation, column-scope exclusion, storage-profile coverage and tenant
namespace allowlists; checks and observations remain exact-cut, revocable and
bounded. Coordinator Meta mode wires `CoordinatorMetaFileAuthority` and
`CoordinatorMetaFileAccessControl` into SQL DDL permission checks,
`FileSpaceAccessService`, `FileSpaceFilesResource`, Volume/Stage/storage-profile
tasks, `StageImportCurrentAuthority` and copy-source read-admission
authorization, so those wired FILE decisions and subject tenant resolution no
longer consult PostgreSQL grants or tenants. Other domains continue through
their existing authorization provider until their own Meta cutover; durable
copy-source admission, Stage import jobs and directory pages remain in their
existing stores.

In Meta mode the public Stage import API resolves the active tenant through
the same FILE authority. Submission, discovery, publication and Worker source
redemption each pin a verified subject for the duration of their authorization
checks. A nested lookup cannot replace that subject with a different tenant
or a newer ACL. Descriptor issuance verifies the subject again before token
signing and checks the lease and ACL expiry before returning. A subsequent
request obtains a fresh observation.

Before a Stage import can resubmit its original child, the Coordinator checks
the deterministic child execution ID and the principal-scoped acceptance
key in Meta. The accepted request must match the tenant, principal, manifest,
SQL and row digests. An expired, conflicting or unresolved observation
blocks submission. After receipt expiry the Coordinator may read the same
owner's terminal event under the original call deadline. Missing terminal
evidence leaves the child unresolved. This read does not extend receipt
replay or prove that work has drained.
A failed or cancelled child still requires the Stage
owner to prove that the write was not published and that work has drained.
Query history alone cannot confirm a native publication.

For training Datasets, PostgreSQL still owns publication and read leases.
Publishing external Stage media requires the same authorization order
for Stage access, profile changes, role and tenant changes, and Dataset
publication. The Coordinator rejects inline or paged publication and
reuse of a publication proof when these participants cannot share a
transaction order. A current Meta check covers the selected member only.
See the [Dataset authorization boundary](training-dataset-read-adr.md#large-original-external-media-declarations).

Directory index and refresh, durable Stage import jobs, multipart `FILE`
ingress, physical grants and receipts, retention and cleanup still need
their separate S29 integration and end-to-end qualification.

The protocol groups receipt admission and archive state under `receipt`.
The archive index owns the read budget and traversal witness. A cold receipt
lookup moves the verified path and leaf into the evidence for that request.
It checks the original object version and byte range under the selected
root. A conflicting intent does not trigger a read of the stored receipt.
For a Coordinator query journal operation, selection records the Coordinator
membership, process and lease. Both mutation and resolution recheck this
evidence after archive access. A change to the actor or activation version
invalidates the pending lookup.

The Rust MetaServer's S19 terminal receipt archive also admits the Source
publication scope. Only completed single-Raft-apply Source outcomes are
eligible for retirement (SQL session open/assignment/close, source
accept/prepare/revoke/subject/catalog/qualification receipts and unambiguous
completed task actions); in-flight stage progress, task issue progress, task
frame start/ack/verify progress and managed-format slot effects stay held hot. Retirement requires an exact committed retention policy/watermark
covering the receipt's original deadline and, for session and frozen-query
receipts, its committed expiry, together with matching scoped archive
authority and provider transfer, root CAS and authoritative actor checks. SQL
session and source bootstrap read/preflight paths accept exact archive
admission evidence against the committed immutable root; exact historical
receipts or observations are returned only after root commitment, proof path,
leaf identity/digest and original receipt revision verify. Missing, stale,
forged or unverified proof fails closed as unavailable/UNKNOWN and is never
absence, permission to reissue or a new operation. The existing backup
provider cold-admission wire also admits SourceAuthority receipts through
typed SourceAuthority/SourceBootstrap mutation and resolve purposes, exact
historical SQL session receipt reads, and exact provider generation/root
proof lookup; the target source route, not the root route, binds bootstrap
cold admission and historical reads verify the original receipt source proof
rather than the read-intent digest. A production Source read or preflight with a nonempty archive
root obtains the exact current provider proof without caller-supplied
internal evidence; a missing or unhealthy provider remains unavailable.

The Rust `meta_service::backup` module separates reverse authorization,
provider transport, archive reads, witness spooling and lifecycle supervision.
They share one codec for immutable object versions, provider admissions and
coverage claims. Only the provider performs physical object operations.
The provider authenticates the client certificate before dispatch.
An authenticated request that exhausts provider capacity receives
`RESOURCE_EXHAUSTED`. During a PUT, the provider checks for cancellation
after the root preview and before retention checks, admission and upload.
Cancellation keeps the staged file and the capacity reservation until the
active operation returns. If an upload has already started, cancellation
does not establish whether the object was written.

A cold receipt request must match its typed purpose and receipt kind.
The original deadline is required except for Worker resolution and historical
SQL session reads, which omit it. The authority rejects inconsistent headers
before reserving storage for their proofs.

The root backup supervisor retires one eligible terminal receipt at a time.
It selects the committed phase again after each transition. Before either
the receipt or index upload, the current role and recovery floor must cover
the full operation deadline, with retention extending beyond it. The
supervisor reserves provider capacity before committing START. It preserves
the original ACK immediately. An acknowledged transfer may be verified
within a shorter remaining window. A transfer with an unknown upload outcome
stays held and cannot be dispatched again. Retirement checks the immutable
index path and updates the archive root and hot receipt together.

Cold receipt admission, incoming snapshot installation and root recovery
receive separate interfaces to the same provider and I/O budget. A session
opened for one purpose cannot be substituted at another entry point. The
Raft pool remains available for the reverse authority read.

The Rust MetaServer preflights both backup targets before reservation and
checks each reserved target again before START. It acquires provider I/O
capacity before committing a backup or retention-extension START. A timeout
in that queue leaves the reservation intact. START, single-use provider
admission, ACK and VERIFY are durable Raft transitions. Only the admitted
backup provider writes the physical object.

A reverse authorization request keeps one sequence of trusted clock samples
through preflight, proof streaming, blocking verification, final selection
and response construction. A clock rollback invalidates the request even if
the last sample is newer than the header. Each phase retains the earlier
deadline and any shorter authorization limit. Once an admission may have
committed, a failed final check or inconsistent success receipt leaves the
outcome unknown. Reconcile the original operation before any further action.

For a retention extension, the Java provider verifies the current enrollment
against the original admission before and after the storage SDK operation.
A changed provider identity prevents a new write or a positive acknowledgement
of an uncertain result. An independent reconciliation can use a newly enrolled
read-only observer. It must present the original admission and the current
owner's credentials. An ordinary backup manifest cannot establish authority
to extend an archive object's retention. Both read-only and writable
observers check the exact reserved object version once before reconciliation.
The provider verifies retention before and after reading that version and
checks its content digest. Reconciliation never issues a retention write.

On restart, the supervisor selects the active or completed attempt from
one linearizable read. It reads again after coverage maintenance, a claim
or a slot transition. Each mutation still checks its own authority, deadline
and expected state. If the leader fails after
capture and before a provider ACK commits, the new leader cannot reuse the old
leader's node-local capture artifact. It resumes only from durable
ACK/VERIFIED state without repeating a PUT. Otherwise it may commit an
explicit `RootBackupAction::Abandon` action bound to the exact attempt sequence, reservation
revision, capture digests, current holder fence and still-selected recovery
purpose, then recapture at the current applied frontier under the next
never-reused sequence and fresh provider object keys. Abandon never changes a
completed backup or proven recovery floor, never advances retention before
verified ACK plus all-voter release, and is rejected for a fully
acknowledged/verified two-slot attempt that can finish normally. Missing local
capture bytes are never treated as a usable capture; they can only select the
explicit committed abandon path when the attempt is unresumable. Corrupt or
partial local artifacts fail closed without abandoning, and stale
attempt/fence bindings or provider content mismatches remain denied. The
abandoned sequence stays consumed so its immutable provider objects can never
be overwritten or reused.


### Logical rows in a source generation

The source protocol owns the durable record kind, key order and value
encoding. A logical row declares its primary record and every index it
owns. Keys carry the selected generation. Encoded values carry the
storage format, required features and committed revision. A new format
must be admitted by the decoder and recovery checks before a writer can
use it. Unknown formats and mismatched keys fail validation.

| Record | Scope and identity | Lookup and consistency rule |
|---|---|---|
| Semantic version | Tenant, catalog, schema, view and positive version | Point read or ordered schema scan. The version owns one unique digest entry. |
| Definition digest | Same view and SHA-256 | Resolves to one version at the same revision. Both directions must agree. |
| Publication | Same view | An epoch comparison selects a validated version and fences concurrent publishers. |
| Definition transfer | Execution identity in the selected generation | The original operation and exact object version bind verification to the subsequent commit. |

A read pins one RocksDB view and applied log position. A batch accepts up
to 32 keys, shares duplicate results and preserves missing positions.
Range reads use an exclusive prefix bound and pages of at most 32 records
or 1 MiB. Point lookups, index joins and the scan share a total selection
budget. Exhaustion invalidates the result. The authority builds its
privilege lookup from the complete selected role roster for this
observation only, including wildcard scopes. Missing role records invalidate
the observation. For repeated checks on a received catalog roster, the
Java client uses the same observation's UTF-8 ordering for binary search.
It combines namespace privileges by catalog, schema and table pattern.
An exact table lookup checks up to eight combinations of explicit names
and wildcards. Column-specific grants cannot authorize a whole table.
The index lasts only for this observation. The complete original role
roster is still required on this path.

For a change, the state machine checks the complete previous row and its
indexes, including their common revision. A key newly claimed by the row
must be absent. The plan removes obsolete keys and writes the replacement
records together. Selected values and absences become conditions of the
same atomic apply batch as the receipt and applied position. An external
object upload has its own recorded outcome. A restored generation must
pass its domain's cross-record checks before it can serve reads.

### External registration in MetaServer

An authenticated QUERY Coordinator resolves the catalog revision, tenant and
DDL subject before opening the signed format service. An external Iceberg or
Paimon catalog must declare a separate external read root. A managed Meta
catalog cannot use this registration path. The host checks the installed
artifact and loader, asks the format SDK to inspect the requested version,
and independently reads back the exact object revisions before publication.

Iceberg identifies a primary file under `metadata/` ending in
`.metadata.json`. Paimon identifies `snapshot/snapshot-<version>`. Lance
retains its separate Worker manifest proof. The format, catalog incarnation
and revision, tenant, table key, registration UUID and original observations
are bound together. The server validates the provider and registration command
against the original execution and the current authorization revision.
Unregistering retires the exact registration and leaves external objects intact.

An external registration alone grants no read access. A read requires current
authorization and the registered identity. A qualified Iceberg read additionally
requires its signed inventory and the SDK-verified closure. A changed route,
recreated catalog, another tenant or a replaced registration invalidates the
selection. Credential material stays in the host's object access configuration.

### Managed Iceberg DDL receipts

For SQL requests, the Coordinator binds namespace creation, table creation,
rename and drop to the authenticated statement and its original execution
owner. MetaServer checks the current authorization revision and the accepted
statement digest when applying the change. A namespace request covers its
properties. Rename and drop identify the table by UUID, head revision and
metadata location. Rename also covers the destination namespace and name.

After an uncertain response, resolve the original operation before issuing
another change. A name alone cannot identify the original table after a drop
and recreation.

### Managed Iceberg read declarations

A dedicated Meta QUERY host resolves a named table through the current
tenant's installed catalog and `SourceAuthorityService.ReadIcebergInput`.
The source group checks the principal, authorization revision, role roster,
catalog incarnation, table UUID, name and root indexes, and head revision
in one read view. A signed bootstrap policy binds an exact metadata object,
snapshot and explicit field roster to that identity. The policy is invalid
after a mismatched deployment, head change, revocation or name reuse.

For S3 Iceberg v2, the Coordinator reads the original version through the
catalog's scoped storage credentials. It verifies the length and digest,
then checks the UUID, root, snapshot and complete field IDs and names
against the Iceberg metadata. The compiler carries that selection into
the policy pass. The pass checks the same head and authority again before
using any filter or mask. Incomplete column access rejects the declaration.

File access requires additional proof. For a single unfiltered
`SELECT COUNT(*) FROM catalog.schema.table`, the Coordinator follows
the snapshot's exact manifest list and manifest to its one live Parquet
file. It checks the signed object versions, lengths and digests and sends
the whole file in one stage. Delete files, additional data files, row
filters, masks and partial column grants block this execution path.

The task window seals the request before dispatch. A separate Iceberg
approval binds the plan, selected snapshot, file revision, issuer and
execution owner. The Worker checks the plan shape and split against that
approval and the live Meta authority before Native execution. A table-free
approval cannot authorize this read. A quality child read additionally
requires its own live execution, accepted parent and matching rule revision.

### Managed Iceberg INSERT admission

A literal `INSERT INTO catalog.schema.table VALUES (...)` uses a single
external-write window. The Coordinator binds the original SQL session and
execution owner to the physical plan, output handle, target UUID, base
snapshot, head revision and authorization digest. It checks the same
selection again before dispatch. An approval for a read or a quality
measurement cannot authorize an append. The issuer requires an unfiltered,
unmasked table projection and the applicable SELECT, INSERT and ALTER
permissions. This path does not accept source splits or INSERT SELECT.

The Worker asks Meta for the exact current metadata version. Meta verifies
the signature, enrollment, live assignment, policy and outstanding dispatch
in one applied view. For the selected S3 location the Worker verifies the
object version, size and digest, reconstructs the Iceberg handle and opens
one append sink. It cannot use the approval to resolve another table.

The successful Native report must carry the SHA-256 checksum of the closed
SDK output. The Coordinator compares it with the actual returned bytes.
A read report carrying that checksum is invalid. The window retains the
verified report independently of catalog publication. An unknown upload
cannot be resent as a new output. Visibility still requires a successful
catalog head comparison and the applicable quality checks. A staged file
or a drained task alone does not establish visibility.

After the quality gate approves the write, the Coordinator records the
elected fragments, output binding, base snapshot, authorization receipt and
execution owner in an immutable journal object. Once the Iceberg SDK has
prepared its metadata, the Coordinator records a second object containing
the exact catalog proposal, operation ID and original deadline. The journal
provider verifies each version before the next step can start. A lease
renewal can extend the same grant. It cannot change the original process,
acquisition time or fencing token.

Meta checks the two reservations against the accepted query and publishes
the new head, source receipt and query-to-publication binding in one Raft
apply. If the catalog response and its first status lookup are both lost,
the Coordinator checks the original query receipt before recording a
terminal event. A current issuer and the dedicated journal provider must
verify the original fragments and exact proposal at the same primary
revision within the original deadline. The Coordinator never resends the
catalog mutation to resolve uncertainty. Missing evidence leaves the
outcome unresolved. Ticket recovery also checks both objects and requires
a recorded terminal event and a drained execution. A committed catalog
head alone cannot satisfy these conditions.

### Quality rules on managed Iceberg tables

The source group owns the definition, its tenant and principal, the catalog
incarnation, the native table UUID and the storage root digest. SQL names
are resolved against the live Iceberg namespace, table and root indexes.
Renaming a table preserves this identity. Recreating a name with a different
UUID does not transfer rules to the new table.

The authenticated Coordinator submits a typed quality rule intent through
`SourceAuthorityService.MutateSourceAuthority`. Both CREATE and DROP bind
the original accepted SQL event, the execution owner, the issuer's statement
digest and the authorization revision. Resolve a lost reply with the
original request. A changed definition cannot reuse that operation.

The CREATE log revision is the immutable rule ID. Its primary row, unique
name per tenant and table UUID, per-principal name index, table revision
and receipt commit together. DROP compares the selected ID and name and
retains the original owner. A later CREATE can reuse the name with a new
ID. Recovery validates the index relationships before serving the snapshot.

`SourceAuthorityService.ReadQualityRules` reads up to 64 definitions per
page in UTF-8 name order. It scans the authenticated principal's index and
checks the live table, ACL and stored records in the same view. Continue
with the last name and table rule revision. A changed ACL, deployment or
rule revision invalidates the continuation. Discard incomplete results
when the server rejects a page. Execution results and audit history are
outside these definition records.

Scheduled reads bind their original maintenance epoch and process fence.
MetaServer reads the term, current registration, credential and clock
floors in the same applied view as the journal entry. A paused reservation
cannot commit after another term takes over. Even a new term held by the
same process requires fresh authorization. A query reservation and its
journal selection can share a key comparison only if both observed the
same bytes or both observed absence. A disagreement rejects the entire
batch. The maintenance and Coordinator control terms occupy separate keys.

### Manual checks on a dedicated Meta QUERY host

`RUN DATA QUALITY CHECK ON lake.sales.orders` resolves the caller's rules
against the current catalog, table UUID and permission revision. It requires
a dedicated provider with the `RootActorRole::QualityResultProvider` role
and an enrolled source frame location.
A manual check captures one page of at most 64 rules at a single revision.
An additional page rejects the request before dispatch. The supported
predicate compares a BIGINT field with a nonnegative integer using `>`.
For the supported single-file Iceberg read, a count task measures total
and failed rows. If any rows fail, a separate sample task reads the same
snapshot. Each task has its own execution ID, signed purpose, window,
roster and Native completion report. Both use the original RUN acceptance
and its tenant allocation. An ordinary COUNT cannot stand in for either
task. A changed table, expression, rule revision or actor stops the check.

The Coordinator stores one immutable result for the tenant, RUN ID,
rule revision and ordered set of rule IDs. Member indexes and the event
are committed together. A lookup through any member checks access to
the complete selection. The Coordinator verifies the receipt and reads
the exact committed version before exposing the SQL rows.
The provider reserves no extra query capacity. A fresh START allows one upload
of the canonical measurement. The provider acknowledges the exact object
version and verifies its bytes before the Coordinator commits the result.
After an uncertain response the original phase can be queried. A replayed
START cannot grant another upload. The result includes the rule digest
and observed source revision. SQL exposes the numeric source selector
without disclosing the private object path.

### Materialization publication directory

`SourceAuthorityService.ReadMaterializationPublications` returns the
published generation headers visible to a principal in one tenant.
The request includes the current authorization revision and the earliest
acceptable publication revision. The authenticated Coordinator must hold a
live Ready registration. A stale revision, expired observation or exceeded
read budget makes the directory unavailable. The client must discard an
incomplete directory.

The source group orders heads by UTF-8 catalog, catalog incarnation,
schema and name within the tenant. A separate generation UUID index points
back to each head at the same revision. A suspended head still reserves
its name. Creating or renaming an Iceberg table into that name conflicts,
and a namespace with a published head cannot be removed. A replacement
catalog has a separate namespace. Snapshot checks reject missing parents,
colliding physical names and inconsistent generation links.
The tenant publication clock provides the revision even if the directory
is empty. A fresh tenant with no publications has revision zero.

Selection checks the serving catalog incarnation, schema-wide `SHOW_TABLES`
and `SELECT`, and the current name, UUID and read permission of every
managed Iceberg source. The response contains the exact immutable provider
reference. Definition SQL, source vectors and output schema remain in the
protected object. The read handles up to 1,024 heads in one snapshot,
subject to the selected read budget and a 4 MiB response limit. This API
provides discovery only. Publishing a generation and pinning it for an
execution require separate authorization.

A declaration keeps its name and incarnation across refreshes. A refresh
reservation binds the original SQL owner, acceptance, definition digest,
next declaration epoch, ordered source UUIDs and head revisions, and
the SDK's initial Iceberg metadata. In the same batch it reserves the
physical name, table UUID and storage root, creating the private namespace
if necessary. The first commit must advance that exact metadata version
inside the same root. A reservation alone does not publish a result. Replaying the same operation
can confirm that reservation, but cannot make it a generation.

A full refresh task has its own signed approval. It binds the original
query, principal, authorization revision, reserved generation, source
snapshot, exact S3 file revision and connector output handle. The current
reader accepts a single unfiltered Iceberg Parquet file with an identity
projection. It rejects deletes, transforms and multiple input files.
The Worker reselects the source and target together through MetaServer.
After it binds the selected sink, it supplies a local proof to Native
covering the admission checksum, approval digest, initial metadata digest,
output binding and source snapshot and scope. The network request cannot
provide this proof. Ordinary INSERT and READ approvals cannot be used for
this task.

A refresh keeps the original signed statement for its entire execution.
The write quality check revalidates that statement against the reserved
table UUID, initial head, declaration, authorization revision, source heads
and current table privileges. An incomplete or nonempty quality roster on
the private seed blocks publication. The native CAS must bind the elected
commit fingerprint to the original journal entries. Ordinary writes still
require their own signed quality statement.

The declaration checks the entire field ID and name roster against the
selected SDK schema in one pass. An explicit projection keeps SQL order
and must contain only readable, unmasked fields. A star expands in SDK
schema order and requires access to every field. Ambiguous or missing
field identities invalidate the selection.

The Iceberg SDK can prepare an empty v2 metadata draft in memory before
the private namespace exists. It checks the selected snapshot and exact
source metadata version and projects the requested top-level fields in
order. The new table has its own UUID and a separate root. This step
creates no catalog entry and writes no object. The caller still needs
an authorized projection, a reserved destination, the original object
receipt and a successful freeze before dispatch. Ordinary CREATE keeps
its existing namespace check.

For a single-source refresh, the Coordinator accepts a private write
only on the original SQL admission. The Coordinator must receive the
MetaServer freeze receipt for that exact request before exposing the
private writer. A lost response permits a lookup of the same operation.
Pending, rejected or expired attempts cannot issue a second mutation or
switch to a literal INSERT. This check applies to prepared refresh requests.
It does not enable the foreground SQL command on its own.

The Coordinator reads the registered CREATE head
and verifies its exact metadata version with the Iceberg SDK. The Worker
receives a parent with that single metadata member and no snapshot.
The write receipt binds one INSERT to the exact unfiltered, unmasked
SELECT with the same field names. Recreating the table, moving the head,
changing the principal or revoking access invalidates the selection.
Ordinary literal INSERT cannot request this reserved target.

The native commit checks the original authorization and source cut again.
Its single apply batch includes the guarded table compare-and-set, the
journal pair, the declaration's active generation, the tenant publication
clock and the generation capture. The capture retains the exact redo and
proposal references and the physical table UUID independently of query
history. The generation UUID is the first 16 bytes of SHA-256 over the
execution ID in UTF-8. A name such as
`__pangrova_materializations.__pg_mat_<32 lowercase hexadecimal digits>`
is reserved for that generation. Ordinary DDL cannot replace it. Directory
reads and snapshot validation reject a generation with missing or mismatched
physical metadata or an inconsistent capture. The directory reports only
the generation ID, publication revision and time alongside the protected
definition reference.

This storage contract does not enable SQL refresh on hosts that lack
managed CTAS execution and retained source snapshots. Such hosts reject
refresh and do not present a published generation as pending or readable.

### Semantic View version records

The Meta source group is the sole authority for Semantic View definitions,
versions and publication. The Coordinator has no Semantic PostgreSQL store
or database fallback. Use a dedicated Meta QUERY host for these statements.
A PostgreSQL data source for other domains cannot enable Semantic Views.
The shared evaluation datasets and runs retain their own persistence path.

PostgreSQL migration V434 removes the two unused V26 Semantic View tables
only when both are empty. Run the migration at READ COMMITTED so that
the check sees every writer that committed while it waited for exclusive
locks. A different isolation level or retained data stops the migration.
Both tables remain intact on failure. The migration does not import or
discard any definitions, change evaluation data or enable a JDBC reader.

The source group stores the definition's exact object version, SHA-256,
owner, validation state and ordered source table identities. The canonical
JSON is bounded at 1 MiB and stays outside the state machine. The encoded
metadata payload is bounded at 64 KiB. Source identities are distinct and
sorted by UTF-8 catalog, schema and table within the same tenant.

The version key and the definition digest index must name one another
at the same committed revision. A publication names a validated earlier
version of that view and has its own positive epoch. The first publication
requires an absent pointer. Subsequent changes compare the current epoch
and increment it even when returning to a previously active version.
Snapshot validation checks both directions of the digest index and the
active pointer against one pinned generation. Initial source import cannot
supply these rows as a substitute for verified object transfer.

`SourceAuthorityService.ReadSemanticView` selects one applied source snapshot for the authenticated
Coordinator, tenant, principal and exact authorization revision. Point reads
require `CREATE_TABLE` for a create check or `ALTER` for a publish check.
Reading the publication pointer also requires `ALTER`. Each returned version
and the active publication target require `SELECT` on every source table.
The target and source catalogs must be active, serving and visible to the
tenant. An absent version or pointer is authoritative only after these
target checks succeed. The Coordinator lease and the group's recovery
deadline both bound the observation.
A catalog access check or execution anchor operation that overlaps an
already selected Ready renewal may wait for that transition within its
original deadline. It retains the original observation and process fence.
The wait cannot extend the observation, replace the statement or issue a
new renewal. Unconfirmed ownership cannot authorize a new operation.

A status listing requires schema `SELECT` and `SHOW_TABLES`. It returns the
owner, creation time, validation state and current publication coordinates
for each version, ordered by UTF-8 view name and then descending version.
Definition references, source names and validation messages remain private
to point reads. A request accepts a limit from 1 to 10,000. If the list
exceeds that limit or the selected record or byte budget, the server
returns `TooMany` without a partial result.

Semantic writes use the original authenticated SQL session. The issuer
attests the statement, including its exact tenant, query, owner, admission,
authorization revision, target and source set. The Coordinator keeps its
original execution grant through the mutation. The source authority checks
the live admission, accepted journal record and work fence on the selected
generation before publishing the result.

A deployment that creates definitions explicitly signs frame purpose mask
31. Mask 15 excludes definitions. Enroll a separate Semantic definition
provider (role 9) on the source scope. The Coordinator reserves the exact
target. Only a newly committed Start on that provider's own mTLS channel
permits one versioned write. The provider acknowledges the immutable
revision and verifies the bytes by exact version. An acknowledgement can
record custody after foreground expiry without extending the right to
verify or commit. The Coordinator then commits the validated version and
digest index together and consumes the transfer record. The object key
under the configured frame prefix is
`semantic/definitions/<tenant-hash>/<query-hash>/<content-hash>.json`.
Each hash is lowercase SHA-256 over the original UTF-8 bytes.

A repeated operation resolves to its own receipt. Resolve a lost response
using the original operation, body and deadline. A recovered Start receipt
does not permit another upload. A stale publication epoch has its own
rejection code, distinct from a conflicting operation identity. An exact
existing version can satisfy `IF NOT EXISTS` without a second upload.

### Meta catalog/ACL metadata authority

In explicit Meta mode the Coordinator uses the Rust MetaServer SourceAuthority
catalog/ACL read (`SourceAuthorityService.ReadSourceCatalogAcl`) as the only
authority for SQL metadata visibility. The typed request carries the exact
selected source route, the authenticated session tenant and principal, an
optional target `SELECT`/`SHOW_SCHEMAS`/`SHOW_TABLES`/`SHOW_COLUMNS` check and
an optional expected authorization revision.

Before handing a response to the transport, the service rechecks the caller
deadline and clock for current actors, query admissions and SQL session reads.
An admission must still be valid under the recovery floor from the same read.
Historical OPEN and assignment receipts can outlive an active session. Their
replay horizon, that recovery floor and any shorter archive lookup deadline
still bound delivery. These checks preserve the original expiry and revision.
An OPEN conflict cannot be returned after the replay horizon. An explicit
receipt-expired response remains subject to the recovery floor.

The Coordinator uses MetaServer for SQL session state on every query host.
Reusing the same owner and OPEN key with a different lifetime or different
properties returns HTTP 409. Replaying the original OPEN after CLOSE returns
the original revision zero and expiry, including after a Coordinator restart.
The session remains closed, so reading its active head still returns HTTP 404.

A new SQL session OPEN validates the tenant roster against the selected
session heads and counts live sessions. Only the active-session limits of
eight per principal and 128 per tenant yield `SQL_SESSION_ACTIVE_QUOTA`.
The source transaction replaces the tenant roster and inserts the new head,
revision zero and open-key binding together. Insufficient room for records,
bytes or receipts yields `CAPACITY` and leaves all four records unchanged.
An exact replay within the retention window resolves the original identity
without claiming a new slot. The Coordinator checks the original receipt
before reporting an OPEN or SET rejection. It maps active-session saturation
to HTTP 429 and a source capacity rejection to HTTP 503. When the source
or query journal service has no free RPC permit, it can return gRPC
`RESOURCE_EXHAUSTED` before dispatch. The Coordinator also reports HTTP
503 in this case. A transport failure alone cannot establish absence or
authorize another write.

Each positive SQL session revision stores the assignment operation and the
property key together. A receipt read returns that key and its value from
the same immutable revision. This distinguishes two assignments which leave
the same effective defaults. CLOSE advances the head and keeps the last
revision. A closed-head observation checks that the committed close is newer
than that revision, matches the owner and is inside the replay window.
It cannot serve as an active head. The common mutation and resolution paths
bound hot and archived SQL receipts by the same 168-hour horizon after
session expiry. A late reply cannot establish absence or authorize a write.

The source service assigns method-specific request and reply limits before
decoding. Its ten authority methods authenticate the peer and hold a shared
admission permit through response construction. SQL sessions, file registry
reads, ACL checks, catalog observations and task registration each keep
their own validation rules. The bootstrap service has a separate admission
pool for provisioning and large import pages.

Catalog ACL, FILE ACL, FILE registry and managed Iceberg reads select the
enrolled TLS process, current credential, fence and live Coordinator lease in
the same Raft snapshot as the requested metadata. These reads require a Ready
Coordinator with a qualified invalidation baseline. A registered process may
obtain its recovery-qualified catalog baseline before becoming Ready. Draining,
retired and replaced processes cannot obtain new metadata authority. The server
checks the shortened deadline before returning. ACL and managed catalog
observations expire at the earliest of the caller deadline, five seconds from
the start of the read or the selected member lease expiry. The same wall and
monotonic limits apply after building the reply, including a missing FILE
registry entry. The last Raft time sample guards against clock rollback. Task window and
execution-owner reads also check the member lease and original deadline at
publication, including when reporting that a record is absent.

The Coordinator's catalog synchronization package owns the configuration
policy, descriptor materialization and read-only deployment projection.
The membership client holds the prepared projection with the original
operation until its acknowledgement is confirmed. Publishing requires the
same installation generation and the same previous projection. A cancelled
installation, expired lease or concurrent replacement keeps local admission
closed. Only previously confirmed identities enter the revision history.

A FILE registry operation checks local readiness before reading enrollment
and again before dispatch. Both found and missing results require a live
workflow and local grant at delivery. Loss of that grant cannot discard a
known mutation receipt or trigger another write.

Direct and resolved FILE receipts must match the original action and
object key. Creating a storage profile checks the new definition and its
first revision. An existing profile with the same name can retain its own
definition. Point reads must match the requested object identity. Lists
preserve server order by UTF-8 bytes. A foreign, duplicated or out-of-order
entry invalidates the response.

When issuing a catalog change, the Java SDK includes the native format
owner in the signed projection for Iceberg and Paimon connectors. A
Meta-managed owner carries its exact namespace bytes. An external owner
carries no namespace. Other providers omit this field. Changing the
owner changes the statement commitment and the transfer identity.

The Coordinator reads the catalog configuration policy on the selected cut.
It compares the committed provider, scope digest and canonical key prefix
with the configured versioned object location. Each descriptor must have
the expected catalog name, incarnation, revision, object key and content
digest. The Coordinator rechecks the policy under the original workflow
deadline before acknowledging the installation. This policy authorizes the
configuration namespace only. User access still requires a current
SourceAuthority ACL decision.

For an authenticated `ALTER CATALOG` on the dedicated query host, the
Coordinator binds the installed descriptor digest to the current ACL
observation, the original SQL admission and the execution owner. It reserves
the next revision with the original catalog incarnation. The separate
configuration provider claims the upload once, acknowledges the exact
object version and reads the transfer back under the same policy. Only
after verifying that version against the canonical descriptor can the
Coordinator publish the revision. An unknown upload outcome cannot authorize
another upload. A successful publication becomes visible to the local
projection through catalog synchronization.

The server verifies the route, active tenant, exact membership, direct
roles, all applicable role grants and the current authorization revision
on one pinned view. A missing grant record, stale requested revision,
foreign scope or inactive actor prevents authorization.

For catalog and schema access or a `SHOW SCHEMAS`, `SHOW TABLES` or
`SHOW COLUMNS` privilege check, the Coordinator sends the exact target with
the authenticated principal. Meta resolves membership and checks the target
in one read view. Only the selected catalog descriptor can be returned.
The Coordinator checks the tenant claim and honors a denial even when a
local grant would appear to authorize the operation.

An explicit tenant and principal select one membership key. When a SQL
metadata or FILE request omits the tenant, the server seeks the exact length-framed
principal prefix in the selected generation. It reads one membership and
checks for a second key before accepting the result. Missing or ambiguous
membership grants no access. Other principals do not consume the request's
512-record selection budget. The key layout applies to fresh deployments.
Bootstrap and snapshot verification derive the same physical key from
each membership record.

For a query or SQL session operation, the Coordinator sets `membership_only` and
`resolve_tenant_from_principal` on `SourceAuthorityService.ReadSourceCatalogAcl`.
The request omits explicit tenants, catalog targets, privileges and FILE checks.
Meta uses the same principal prefix and selects the authorization revision,
current tenant status, Coordinator Ready lease and recovery floor in one
read view. No catalog roster or role grants are loaded. A successful
observation includes the principal. Active membership includes the tenant
and all four signed limits. Missing membership or an inactive tenant omits
all five fields. A partial response is invalid. Zero is a valid ceiling. An ambiguous principal, missing
tenant record, incomplete read or expired authority prevents publication.
An optional expected authorization revision must match.

The client bounds this response to 16 KiB and checks the original route,
principal, applied position and observation lifetime. The session operation
uses the same deadline and monotonic budget on the issuer channel. Meta
checks the owner and current active membership again for the session read
or mutation. The observation grants no catalog access or execution slot.

For a query, the Coordinator verifies the authenticated principal and
tenant before consulting any retained acceptance. A matching explicit
key can recover an original receipt even at capacity. A fresh execution
must pass the local concurrent and queued query checks and acquire a
durable slot. Both ordinary and session queries retain the original
membership observation. The Coordinator checks the authenticated principal,
tenant, observation lifetime and Ready lease after the final receipt lookup,
before freezing a new admission and before sending the first journal
reservation. It also checks membership before and after acquiring ownership.
Once the reservation has been sent, custody, commit and terminal reconciliation
use the original operation and execution grant. Expiration of the initial
observation cannot authorize a second transfer or prevent reconciliation.
A zero limit denies new work. A positive daily limit gives no evidence
of remaining capacity. Enforcement across Coordinators currently covers
concurrent reservations. Queue counts are local, and the membership
observation supplies no daily usage counters.

An ordinary catalog request without a target returns the complete
tenant-visible serving roster in UTF-8 byte order after reconciling
catalog occupancy.
An explicit target check reads the committed budget and at most the named
catalog. This projection cannot stand in for a complete roster. The role
and grant checks still apply to the original target. A storage profile
has no catalog key. FILE authorization uses its own object scope even
when no SQL catalog exists. A mismatched privilege shape, such as
`SHOW_TABLES` on a table, is never authorized.

The Coordinator checks local readiness and the original observation
deadline before and after a catalog decision or FILE grant. Beginning a
drain invalidates previously issued catalog access. If FILE issuance
observes lost readiness or fails to load its ACL, a later renewal cannot
revive that issuance. A new operation selects a fresh observation.

`SHOW CATALOGS`, `SHOW SCHEMAS`, `SHOW TABLES` and `DESCRIBE CATALOG` in Meta
mode consume one fresh observation each and filter using the returned effective
ACL grants: catalogs require catalog `SELECT`, schemas use schema `SELECT`,
tables use table `SELECT`, and tenant catalog/schema allowlists are enforced.
The remote catalog response must match the installed verified
`MetaCatalogDeploymentProjection` identity (name, incarnation, revision,
provider, type, state, deployment use and allowed tenants), so a stale baseline
projection fails closed instead of serving stale visibility. An unavailable,
denied, expired or malformed Meta authority fails the metadata query without a
PostgreSQL/JDBC grant lookup or local catalog fallback. The root catalog name
reader supplies the ordered, selected roster independently of SQL row
serialization. The managed schema and table name reader likewise supplies
selected names in their original order. `SHOW CATALOGS`, `SHOW SCHEMAS` and
`SHOW TABLES` consume these same ordinary readers. The schema and table
readers materialize SQL rows before the original final deployment and
live-observation checks, preserving their existing order. This
does not activate the public REST catalog endpoint in Meta mode. `DESCRIBE TABLE` and
table-control listings also recheck the Meta visibility decision while their
existing configured authority continues to evaluate row/column policies and
other SQL objects. REST catalog DDL, DML and row/column policy evaluation remain
on their existing configured authority; the catalog/ACL protocol currently
models the four SQL metadata visibility privileges above rather than policy
masks or DDL grants.

The [dedicated query service](../configuration/coordinator.md#dedicated-query-service-without-jdbc)
uses the registered Meta process for execution ownership without taking a
control lease or installing a second membership registry. The query runtime
creates the task and write trackers before binding the task-selection
publisher. The catalog installer verifies the configuration object and
publishes descriptors without opening a table connector. Metadata reads
must match the installed configuration commitment as well as the public
descriptor. This mode cannot authorize table data or writes. Durable
reservations survive process loss until the required drain evidence exists.
The JDBC journal reclaimer cannot recover this deployment.

### Meta-managed Iceberg catalog bindings

In explicit Meta mode a serving Iceberg catalog is Meta-managed only when its
verified current Meta catalog descriptor records the `ManagedNativeAuthority::InternalMetaManaged`
native-format owner with a bounded native namespace id and its materialized
configuration selects `type=meta` (or `catalog-type=meta`). The catalog cell
verifier decodes the managed source feature pair and this owner marker;
baseline materialization rejects a mismatch between the descriptor owner and the
configured selector. A descriptor with `ManagedNativeAuthority::ExternalProvider` ownership remains an
external Iceberg catalog, keeps its configured JDBC/REST/Hadoop catalog as the
sole commit authority, and never receives the managed authority port.

For Iceberg and Paimon, a catalog revision must preserve the current
incarnation's native owner and exact namespace. An update cannot transfer
authority between Meta and an external provider or redirect a managed
catalog to another namespace, even with a matching previous revision.

For a managed catalog, `MetaIcebergCatalog` implements the official Apache
Iceberg 1.12.0 `org.apache.iceberg.BaseMetastoreCatalog`/`org.apache.iceberg.catalog.SupportsNamespaces` and
`MetaIcebergTableOperations` extends `org.apache.iceberg.BaseMetastoreTableOperations`. The SDK
continues to write and own metadata JSON, manifests, snapshots, history,
statistics and data files in the warehouse. Meta stores bounded namespace
bindings, the table UUID, storage root, current and previous metadata locations,
format version, monotonic head revision and two reverse indexes. The managed
Iceberg catalog uses SourceAuthority command discriminator 40 and receipt
outcome tag 19. Namespace and table records use SourceCell tags 19 and 20.
Both name keys include the tenant, catalog and catalog incarnation. Each
record identifies the immutable catalog revision that authorized its last
change.

A table forms one logical row in the existing source state machine. The name
is the primary key. The UUID and canonical storage root are unique across the
source domain, including other tenants and catalogs. Their reverse indexes
use SourceCell tags 26 and 27. The shared logical table planner checks the
complete previous row and its indexes at one revision. The source writer
charges every physical key and value to the source budget and applies the
changes in a single Raft transaction. Concurrent creates for the same name,
UUID or root have one winner. A conflicting create leaves no partial reservation. Commit,
rename and drop require the original UUID, head revision and metadata
location. A rename moves the name and both reverse references together.

For root comparison, absolute local paths and their `file:/` and `file:///`
forms share one identity. Object storage bucket names are case insensitive.
The path retains its case. `s3a` and `s3n` use the `s3` identity. OSS roots
remain distinct. Trailing separators do not change the identity. Relative
paths, empty interior components, dot segments, percent escapes, queries,
fragments and backslashes are rejected. The check compares complete root
identities and does not resolve local filesystem symlinks.

Dropping a table frees its name. Both indexes retain the UUID and root
digest until native cleanup can be established by an authoritative protocol.
Time, a missing name and local file absence cannot release either identity.
There is currently no release operation. Recreating the same name therefore
requires a fresh UUID and storage root. The connector appends a random UUID
to the table name in its default warehouse path on creation. An explicit
location must also be unclaimed. A retained pair still counts toward
the source budget. Recovery validates the original managed catalog revision,
the parent namespace, each live name and both indexes in the same generation.
Live indexes must resolve back to exactly the same table and Raft revision.
Retained indexes must agree with one another. A missing or mismatched
counterpart prevents reopening the generation.

The managed Iceberg catalog sends one namespace property change with
both removals and updates against the revision used to classify the
keys. Updates determine the final value when the same key appears in
both lists. The connector checks the next revision in the receipt before
reporting the change. Concurrent edits cannot change this result.
For namespace changes, Meta checks the final set after removals and updates.
More than 128 properties or more than 16 KiB of UTF-8 keys and values in
that set produces a conflict. A revision that would exceed the positive
signed 64-bit range also produces a conflict. Both outcomes leave the previous
binding intact. Drop compares the current revision without incrementing it.
A corrupt stored value still fails the operation. The Java client checks
each receipt against the original action and rejects wrapped revisions.

Replaying the original operation returns its original receipt. After a
lost acknowledgement, the Java client asks for that operation's status
over the selected mTLS channel. If the result remains unknown, namespace
creation, property updates, property removal and namespace deletion report
that the service is unavailable. Table commits report an unknown commit
state. Neither path resends the mutation.

`SourceAuthorityService.ReadManagedIcebergCatalog` returns one cut-limited typed
observation (exact catalog name, incarnation and revision; presence and
canonical bounded namespace/table rosters) after verifying the enrolled active
Coordinator actor, selected route and clock, active tenant membership and the
action or read privilege for the requested scope. A UUID lookup resolves
the current name in the selected catalog incarnation. Meta checks the
principal's current SELECT authority on the resolved target and verifies
both indexes against the primary record before returning metadata. A
foreign, retired, unknown or unauthorized UUID yields no observation.
A table roster requires SHOW_TABLES and discloses native pointers only
when SELECT also applies.

The original ACL can express a catalog or schema policy covering all tables,
including an explicit table wildcard. A grant naming a single table has no
native UUID. Such a name alone cannot authorize an Iceberg object created
later under that name, even if the role roster has since changed. Managed
Iceberg table operations therefore require a policy covering all tables
in the corresponding scope. Rename checks both scopes. No grant is copied
to a new UUID.

The Java client verifies the read cut, expiry, catalog identity and query
shape before decoding. The connector-owner `ManagedTableCatalogAuthority` port is present
only for the verified internal descriptor and is propagated through the
isolated connector host context. Metadata/DDL calls assert the authenticated
session tenant and principal and propagate that actor scope to split planning
and page source/sink resolution; an absent or foreign actor scope fails closed.
No PostgreSQL `iceberg_tables` connection, metadata/manifest copy into Meta,
dual write or local catalog fallback is used on this path.

When a session carries an admitted query, nested calls, prepared creates
and asynchronous commits retain the original query authority object,
tenant and principal. A different authority with the same query ID cannot
take its place. Each commit thread checks admission before starting work
and holds its operation permit until the SDK action exits, even if the
caller stops waiting. A distributed commit must match the recorded actor
and, for an admitted query, its execution ID. An actor-only recovery
session cannot borrow a foreground query permit.

During signed bootstrap, the Java client checks that each ACL identity
matches its storage key and that each catalog configuration uses the
authorized provider, scope and object key. A single page must contain
the complete roster, including the immutable revision for each current
catalog. For multiple pages, each page must leave enough records for
every other page and fit the remaining page capacity. A revision may
arrive on a separate page. MetaServer checks the assembled roster
before activation.

Namespace lists within a catalog and table lists within a namespace use
unsigned UTF-8 byte order. Each parent component has a length prefix. The
final name ends with a zero byte and layout version 2. This keeps names in
the same order across RocksDB pages, including a name and its extensions.
Point reads and lists use the same key. Use this layout on a fresh cluster.
Opening a store or validating a snapshot with a length-prefixed final name
fails the record check.

The Java client checks UTF-8 byte limits, rejects unpaired surrogates
before encoding an intent and checks the returned order. Both endpoints
reject ASCII control characters in names, locations and properties.
A previous metadata location, when present, must be nonempty and differ
from the current location. The unary read remains bounded to 1,024
entries and a 4 MiB response.

The current qualification covers the fixed official SDK on a local warehouse
fixture, the Rust Meta state-machine over persisted state including replicated
apply convergence and restart, and the Java typed mTLS client protocol
fixture. On the production mTLS listener, a registered Coordinator creates
namespace and table bindings, resolves the original receipt, reads across a
storage page boundary and verifies the same bindings after restart. The
listener denies an unauthorized principal, a Worker and an expired member. A live external REST catalog
deployment, full SQL path on a live Rust MetaServer with an operator-provisioned
managed catalog descriptor, and full replacement of the historical PostgreSQL
publication journal and compaction/object-owner paths remain separate
qualification work.

The historical generic object-dependency graph (metadata relation service,
catalog dependency store, and optional maintenance lineage adapter) has been
retired: it had no production entry point or bootstrap registration, and its V9
identity lacked tenant and incarnation dimensions. DROP TABLE goes through
Table Control and the connector, DROP VIEW delegates to the connector, and
materialization DROP uses its own tenant-scoped repository and authorization.
The Coordinator binds the query journal to its selected MetaServer authority.
Journal buffer limits control the flush interval, batch size and maximum number
of resident events. They cannot select a storage backend or change the retention
of committed records.

Query lineage uses the MetaServer delivery queue. The original execution
publishes its frozen START and terminal facts. Replaying an acceptance returns
the original receipt without binding the candidate to the journal or publishing
a second START. The Coordinator verifies the typed external media read receipt
and its enclosing event identity before delivery. The historical V9 migration bytes,
schema and checksums remain intact and are not modified in place.

The Coordinator selects a MetaServer deployment before it accepts publication
services. During startup, `CoordinatorBootstrap.configurePublications` accepts
one provider for that deployment. The provider must supply an explicit commit
journal for Generation, stage import or streaming publication. The Generation
catalog must use the same deployment projection as the Coordinator. Startup
rejects index stores that disagree with the Indexing setting.

`GenerationServices` shares the job store, stage and exchange stores, multipart
journal, generated-value submission and publication stores, authorization and
catalog across SQL admission, dispatch, Worker reports and published reads.
The optional data catalog groups feature definitions, export builds and
Training Dataset lifecycle records under a single owner. The optional index
stores supply metadata, build claims and the publication router.

The PostgreSQL Generation implementation still uses a caller-owned transaction
through `GenerationTransactionAuthority`. It checks the tenant, table policy,
model and direct roles on the same connection. The catalog export transaction
binds the build to the requested Feature View or Training Dataset and rolls
back both changes on failure.
The existing authority gate, execution-owner fence and job/descriptor lock order
remain unchanged. `GenerationExecutionTransactionFence` exposes the same owner
checks to consumers without requiring the concrete JDBC implementation.
`GenerationTransactionInputs` supplies dispatch, dependency and page reads on that
same connection. The real JDBC reader implements the port directly and retains
auto-commit reads, exact tenant/job scope and corrupt-input rejection. Authority
and publication consumers receive it explicitly; SQL-reader construction remains
in assembly. The common publication output validator and its SQL live with the
Generation PostgreSQL publication stores.

The model provider observes the exact incarnation, configuration version,
deployment version and signature, and rechecks direct invocation roles before
validating a deferred receipt. It never opens, commits, rolls back or closes the
caller connection. Empty `requireCurrent` snapshots perform no model check;
empty `observe` still requires the transaction gate and current direct roles.
Both stage-graph and definition snapshots are validated. Managed-source writes
retain gate → execution fence → intent lock → authority ordering, and query-only
Coordinators keep plain-table write receipt capture active. Model-role cleanup
and SQL triggers are separate ownership concerns; this provider migration does
not change them or the optional Indexing activation path.

Immutable dispatch/dependency/page/split reads are owned by
`org.pangrova.persistence.generation.postgresql.query.PostgresGenerationQueries`. They retain the caller's
connection and do not begin, commit or close its transaction. The canonical historical SQL sequence is now owned by the resource-only
`pangrova-metastore-migrations` artifact, consumed by Metadata as a runtime dependency.
Its `db/migration` location, filenames, versions and bytes are unchanged;
`META-INF/pangrova/schema-migrations.tsv` records their original hashes.
The JDBC host provides the PostgreSQL driver and obtains pooling and
migration support from `pangrova-metastore-jdbc-support`. The catalog
and coordination control modules declare the driver only for tests.
The catalog module also limits its own HikariCP and Flyway dependencies
to tests.

The dedicated Meta QUERY process can open and close authenticated sessions,
execute catalog discovery and recover signed query receipts without PostgreSQL
providers, JDBC libraries, a driver, a connection pool or migration resources.
These operations do not install a Generation provider. The default launcher
does not yet supply Generation publication services. Requests for qualified
Dataset releases require the durable owner at startup.

Server owns provider composition. Metadata Catalog supplies the catalog and
table-control policy projection. The PostgreSQL provider resolves
`PostgresCurrentGenerationAuthority` through current authority and the
execution anchor. It checks tenant and job identity before creating the context.

Execution-anchor locking is owned by Query's
`query.api.coordination.jdbc.ExecutionTransactionFence`, implemented by
`query.store.jdbc.anchor.JdbcExecutionTransactionFence`. It takes the caller's
connection and the issued execution/owner/incarnation/token tuple, returns the
actual database anchor, and never creates, commits, rolls back or closes a
transaction. It checks expiry using a separate database-clock statement after
the anchor row lock. Absent/replaced/expired ownership is a typed rejection;
SQL failures and corrupt rows are not stale-owner results.

A first execution-anchor acquisition takes the transaction-scoped acquisition
lock and writes an initial row with database time. Once the insert owns the
row, a separate write samples the time after any insert wait and returns the
exact persisted lease. Each write samples its clock within the statement.

Generation owns exact durable route reads/writes and publication-owner lookup in
`generation.store.postgresql.execution`. Its injected fence verifies the route, delegates
anchor authority to Query, and exposes `GenerationExecutionOwnerLostException` to
consumers without leaking a Metadata implementation type. Metadata composition
wires this real fence into build, stage, exchange and publication stores.
Managed-source publication and File's COPY-source read admission also receive the
Query transaction port explicitly; neither calls a static anchor-store helper.
The former File-owned duplicate anchor-fence interface has been removed.
Foreground query authorization reads effective roles and their grants in one
PostgreSQL statement. The read includes direct assignments and mapped groups.
The same subject supplies table privilege checks and row and column policy
evaluation for the compilation.
Server Coordinator composes a `PostgresTableControlWriteAuthority` with the same
identity-bound row and mask projection used for foreground policy reads. Query and
Generation receive the `TableControlWriteAuthority` port. The PostgreSQL workflow
checks current direct roles, grants and policies under the publication lock on the
caller's connection. The caller owns commit, rollback and close. Generation checks
the tenant, then the table, then the required model snapshots on that connection.

Generic job/page/stage state, revocation and exchange writers now live in
`generation.store.postgresql.job` and `generation.store.postgresql.exchange`. Execution context
resolution lives in `generation.store.postgresql.execution` and receives Security's
`persistence.jdbc.api.security.policy.CurrentDirectRoleReader`; the real JDBC provider reads current
direct roles on the same connection after current authorization and execution
fencing. It never owns the caller's transaction or substitutes IdP groups.

Publication candidate selection uses `persistence.jdbc.api.generation.GenerationPublicationCandidates`,
implemented by the Workflow PostgreSQL shared-database projection. The SQL filters live owners
before sorting/limiting candidates and reads persisted publication ownership without
acquiring an anchor lock after the job lock. This read projection is not an execution
ownership authority. Generic storage failures use `GenerationStorageException` while
retaining the existing persistence error code, original cause and rollback failures.

Generation publication and generated-value submission belong to the Generation
PostgreSQL provider; cross-domain transaction composition belongs to Workflow
PostgreSQL and Server assembly. Current model authority is supplied through the
Security-owned transaction port by the AI PostgreSQL provider. Historical SQL resources have their
separate schema-migrations owner; their location does not make Metadata the writer
for every domain table.
Stage/exchange consumers now depend on `persistence.generation.api` contracts and their
immutable records rather than nested JDBC implementation types. The JDBC providers
retain fresh checks and the same transaction-scoped preparation callbacks. Their
private current-authority context implements a read-only view; that view is not an
authorization credential and is never accepted as a JDBC authorization input.

Generation storage contracts and PostgreSQL implementations now belong to
`pangrova-metastore-generation-api` and
`pangrova-metastore-generation-postgresql`; the five same-connection participant
interfaces belong to `pangrova-metastore-jdbc-api`. Generation Core owns canonical
encoding, graph construction and publication routing, with no JDBC dependency.
The private `PostgresCurrentGenerationAuthority` is issued only by fresh provider
resolution; its read-only `CurrentGenerationAuthority` view belongs to Generation API
and is not an authorization input. Execution Context consumes only this domain view;
the persistence provider still establishes and verifies current authority.
Metadata Catalog runtime depends on its catalog/table contracts, codecs and
governance services, not the Generation workflow or transaction ports. Generation
codec, generation/persistence authority and security-codec dependencies used by
shared metadata test fixtures are test-scoped; the schema migration bundle remains
a runtime resource. Governance Runtime still owns its Query contract dependencies;
Metadata Catalog declares no direct production Query persistence dependency.
The Coordinator resolves generated column declarations through the planner and
binds them to the authorized model revision. The Workflow runtime no longer
loads a PostgreSQL Generation store. Accepting a declaration does not establish
that a generation job has published its output.
Dynamic Table/Materialized View lifecycle ownership stays in `pangrova-materialization`.

## 1. Design Background and Goals

### 1.1 Problem Domain

Pangrova's current metadata management is scattered across multiple components:
- `ConnectorMetadata` ([connectors.md §1.2](./connectors.md)) handles Connector-level metadata operations
- `FederatedCatalog` (this doc [§3.8](#38-federatedcatalog-spi--external-catalog-federation-interface)) handles external catalog federation

These components have evolved independently and lack a unified metadata management layer, which leads to:
1. Catalog registration/discovery/lifecycle-management logic is scattered throughout the Coordinator startup flow
2. Metadata cache policy lacks a unified integration point with security policy ([security.md](./security.md)) and multi-tenancy isolation ([multi-tenancy.md](./multi-tenancy.md))
3. Federated Catalog synchronization, version management, and Schema Evolution have no unified abstraction
4. Dynamic Catalog registration/unloading (runtime `CREATE CATALOG` / `DROP CATALOG`) is not supported

### 1.2 Design Goals

| Goal | Description |
|------|------|
| Unified entry | All metadata operations go through the single `MetadataService` entry point, replacing scattered Managers |
| Catalog lifecycle | Supports Catalog registration, discovery, health checks, and dynamic load/unload |
| Multi-source federation | Uniformly adapts HMS, AWS Glue, Iceberg REST Catalog, and built-in Catalogs |
| Metadata cache | Tiered cache (local + Redis) with invalidation coordinated with security policy |
| Tenant isolation | Catalog visibility is bound to tenants; metadata operations are governed by RBAC |
| Schema Evolution | Unified schema change management with consistent compatibility checks across Connectors |
| Observability | End-to-end tracing of metadata operations; metrics such as cache hit rate and sync latency are exposed |

### 1.3 Design References

We follow Apache Gravitino's Catalog Federation approach, with the following simplifications:
- Gravitino is a standalone metadata management service (a separate process); Pangrova embeds metadata management inside the Coordinator process
- Gravitino supports cross-engine (Spark/Trino/Flink) metadata sharing; Pangrova serves only its own query engine
- Gravitino has a standalone REST API and UI; Pangrova is managed via SQL DDL and internal APIs
- Retain Gravitino's core abstraction: the four-level Metalake → Catalog → Schema → Table namespace

### 1.4 Relationship to the Existing Architecture

![Metadata Management Integration Map](../../website/static/img/diagrams/generated/metadata-01-8d161b5b5a.svg)

---

## 2. Core Architecture

### 2.1 Overall Architecture

![Metadata architecture: callers, catalog registry and federation, tiered metadata cache, table and schema projections, synchronization, and PostgreSQL persistence](../../website/static/img/diagrams/metadata-layers.svg)

### 2.2 Namespace Model

Following Gravitino's four-level namespace, Pangrova simplifies to three levels (dropping Metalake, since Pangrova is single-engine):

![Namespace Model](../../website/static/img/diagrams/generated/metadata-02-27a9f0a3cb.svg)

### 2.3 Catalog Type System

```java
/**
 * Catalog type enum
 */
public enum CatalogType {
    INTERNAL,       // built-in Catalog (system, information_schema)
    CONNECTOR,      // Connector-backed Catalog (iceberg, paimon)
    FEDERATION      // external Metastore federation (hms, glue, rest)
}

/**
 * Catalog descriptor — the unified Catalog metadata model
 *
 * Key distinction (see the module ownership rules):
 * - Pangrova Catalog: three-part SQL table-name routing (catalog.schema.table)
 * - Iceberg Catalog: Iceberg table metadata management (org.apache.iceberg.catalog.Catalog)
 * The Pangrova Catalog is the routing layer; the Iceberg Catalog is the storage layer.
 */
public class CatalogDescriptor {
    private final String name;                    // Catalog name (SQL reference name)
    private final CatalogType type;               // Catalog type
    private final String provider;                // provider (iceberg, paimon, hms, glue)
    private final CatalogState state;             // lifecycle state
    private final Map<String, String> properties; // configuration properties
    private final String comment;                 // description
    private final AuditInfo auditInfo;            // audit info (creator, timestamp)

    // tenant binding (see multi-tenancy.md)
    private final Set<String> allowedTenants;     // list of visible tenants; empty = globally visible
}

/**
 * Catalog lifecycle state
 */
public enum CatalogState {
    CREATING,       // creating (loading Connector, validating connection)
    ACTIVE,         // running normally
    DEGRADED,       // degraded (external Metastore unreachable; using cache)
    SUSPENDED,      // suspended (manually paused by an administrator)
    DROPPING        // dropping (cleaning up resources)
}
```

---

## 3. Core Component Design

### 3.0 SessionContext → ConnectorSession Conversion



`SessionContext` is the engine-level session object carrying identity, tenant, and query
properties. `ConnectorSession` (defined in [connectors.md §1.2](./connectors.md))
is the Connector SPI session object passed to all `ConnectorMetadata` methods. The
`toConnectorSession()` method bridges these two layers.

![/**](../../website/static/img/diagrams/generated/metadata-04-14c6a0c9b4.svg)

### 3.1 MetadataService — Unified Entry Point



![/**](../../website/static/img/diagrams/generated/metadata-05-ac67715250.svg)

### 3.2 CatalogRegistry — Catalog Registration and Lifecycle

A drop compares the catalog name, incarnation and revision of the local handle in
the PostgreSQL delete. Only a matching row produces a catalog invalidation in the
same transaction. Registration compensates a handle creation failure only after
the database acknowledged the save, using that same compare-and-delete operation.
An unconfirmed save leaves durable state for reconciliation. Reconciliation
replaces a local handle when the stored incarnation or revision changes.
An acknowledged ALTER or DROP is not rolled back or reported as failed because
the obsolete provider cannot close. Queries retain the exact obsolete handle
until their last lease ends; an unleased handle transfers to a local retirement
queue keyed by object identity, not catalog name. The coordinator's health
scheduler retries a bounded FIFO batch, independently of leadership, until
shutdown succeeds. Provider retirement failures identify the exact incarnation
and revision in logs; they never re-admit an obsolete handle or change durable
catalog state.

Every Coordinator polls the committed invalidation log, so the catalog entry
written by a peer's CREATE, ALTER or DROP converges this Coordinator's local
registry for exactly that catalog name, without leadership and without waiting
for the periodic full reconcile. The scoped convergence reads the same stored
descriptor and uses the same replacement and retirement path as the full
reconcile, so it cannot admit a handle the full reconcile would reject. A failed
convergence leaves the entry unacknowledged, so the next poll re-applies it
instead of leaving a peer permanently stale.




![/**](../../website/static/img/diagrams/generated/metadata-06-e8c86da86f.svg)

### 3.3 CatalogHandle — Catalog Abstraction Handle

![/**](../../website/static/img/diagrams/generated/metadata-07-3e5be5a351.svg)

### 3.4 Catalog Health Checks

```java
/**
 * Catalog health monitoring
 *
 * Metrics are exposed to Prometheus (see observability.md)
 * The degraded state triggers alerts (see the degradation strategy in resilience.md)
 */
public class CatalogHealthMonitor {

    private final CatalogRegistry registry;
    private final ScheduledExecutorService scheduler;
    private final MetricsProvider metrics;

    private static final Duration CHECK_INTERVAL = Duration.ofSeconds(30);
    private static final int DEGRADED_THRESHOLD = 3; // consecutive failure count

    public void start() {
        scheduler.scheduleAtFixedRate(this::checkAll,
            CHECK_INTERVAL.toSeconds(), CHECK_INTERVAL.toSeconds(), TimeUnit.SECONDS);
    }

    private void checkAll() {
        for (CatalogHandle handle : registry.getAllHandles()) {
            HealthStatus status = handle.checkHealth();

            metrics.recordCatalogHealth(handle.getDescriptor().getName(), status);

            if (!status.isHealthy()) {
                int failCount = incrementFailCount(handle.getDescriptor().getName());
                if (failCount >= DEGRADED_THRESHOLD) {
                    handle.setState(CatalogState.DEGRADED);
                    metrics.recordCatalogDegraded(handle.getDescriptor().getName());
                }
            } else {
                resetFailCount(handle.getDescriptor().getName());
                if (handle.getState() == CatalogState.DEGRADED) {
                    handle.setState(CatalogState.ACTIVE);
                }
            }
        }
    }
}
```

#### 3.4.1 Error Propagation from External Catalogs



When a catalog enters `DEGRADED` state, the behavior for in-flight and new queries is:

| Scenario | Behavior | Rationale |
|----------|----------|-----------|
| `resolveTable()` on DEGRADED catalog | Target behavior: serve a bounded-staleness cache entry; otherwise surface a metadata/catalog backend error. | Avoid silently serving arbitrarily old metadata. |
| `listSchemas()` / `listTables()` on DEGRADED catalog | Same cache-or-fail strategy as `resolveTable()`. | Consistent behavior across all metadata operations. |
| DDL on DEGRADED catalog (`CREATE TABLE`, `ALTER TABLE`) | Fail with a metadata/catalog backend error. DDL requires authoritative state. | DDL against stale metadata risks schema corruption. |
| Connector internal error (non-DEGRADED) | Map to `PangrovaException` with `ErrorCategory.EXTERNAL_ERROR` (see [resilience.md](./resilience.md)). Propagate to query execution layer as query failure. | Connector errors are not retryable at metadata level. |
| External catalog timeout | Count toward DEGRADED threshold. If within threshold, retry once with halved timeout. If exceeded, transition to DEGRADED. | Graceful degradation with bounded retry. |

```java
// CatalogRegistry.getCatalog() — updated to handle DEGRADED state
public CatalogHandle getCatalog(String name) {
    CatalogHandle handle = catalogs.get(name);
    if (handle == null) throw new CatalogNotFoundException(name);
    if (handle.getState() == CatalogState.SUSPENDED) {
        throw new CatalogSuspendedException(name);
    }
    // DEGRADED catalogs remain accessible — MetadataService decides
    // whether to serve from cache or fail based on staleness policy.
    // See MetadataService.resolveTable() cache-or-fail logic.
    return handle;
}
```

MetadataCache staleness tolerance configuration:

| Property | Default | Description |
|----------|---------|-------------|
| `metadata.degraded.max-staleness` | `5m` | Maximum acceptable cache age when serving from DEGRADED catalog |
| `metadata.degraded.ddl-allowed` | `false` | Whether DDL is allowed on DEGRADED catalogs (always false in production) |
| `metadata.cache.async-refresh` | `true` | Non-blocking cache refresh on TTL expiry |

Error category mapping from connector exceptions to Pangrova error model
(see [resilience.md](./resilience.md) for full ErrorCategory definition):

| Connector Exception | Pangrova ErrorCategory | Retryable |
|---------------------|---------------------|-----------|
| `CatalogBackendException` (timeout) | `EXTERNAL_ERROR` | Yes (bounded) |
| `CatalogBackendException` (auth failure) | `PERMISSION_DENIED_ERROR` | No |
| `CatalogBackendException` (not found) | `USER_ERROR` | No |
| `ConnectorException` (internal) | `EXTERNAL_ERROR` | No |
| `UnsupportedOperationException` | `NOT_SUPPORTED_ERROR` | No |


### 3.5 Metadata cache

`MetadataCacheDeployment` selects the Coordinator's L2 provider and creates a bounded Caffeine L1. `PluginFederationHandleFactory` shares this cache with the metadata subsystem. During query planning, a federation handle reads its deployed catalog through `CachingFederatedCatalog`. Synchronization and health checks read the original external catalog. Connector query snapshots and permission checks retain their own authority.

A cache entry identifies the catalog, schema, table and deployment incarnation/revision. Each backend reads a group generation, table generation and serialized value atomically. When a load crosses a table or catalog invalidation, the backend rejects that fill. A replaced deployment has a different variant even if a new catalog reuses its old name. Local L1 eviction and invalidation also remove decoded projections. PostgreSQL's committed invalidation log drives cross-Coordinator L1 eviction. A remote L1 may still serve its prior projection until its poller receives the event or the L1 TTL expires.

| `metadata.cache.l2.provider` | Configuration and ownership |
|---|---|
| `disabled` (default) | Uses only local L1. Provider settings must be absent. |
| `memory` | In-process Caffeine store. Optional `metadata.cache.l2.properties.max-entries` defaults to 50000 and `metadata.cache.l2.properties.max-payload-bytes` defaults to 67108864 (64 MiB). The weighted value cache conservatively charges two bytes per UTF-16 code unit, with a minimum weight to preserve the entry-count cap. Oversized values are not retained. These limits cover serialized payloads, not exact JVM heap usage or decoded L1 objects. Each serialized entry expires after five minutes. |
| `redis` | Requires `metadata.cache.l2.properties.url` and `metadata.cache.l2.properties.namespace`. Use a unique namespace per independent cluster. A standalone Redis server supports `redis://` and TLS `rediss://`. Jedis is packaged with this provider. Startup checks connectivity. Redis errors propagate to the operation. The optional `metadata.cache.l2.properties.max-value-bytes` setting (default 67108864 bytes) bounds a single cached value, not the server memory limit. |

The Java `getStats()` and `getCatalogIndexStats()` methods expose local Caffeine statistics. Redis hit/miss metric exports and a SQL cache statistics system table are pending.

For Redis, `metadata.cache.l2.properties.max-inflight-value-bytes` optionally caps
concurrent value transfers per Coordinator store. Each borrowed connection reserves room
for one maximum-size value. With a 4 MiB value limit and a 10 MiB budget, at most two
connections serve commands. The default uses the Jedis pool limit of eight connections.
Set Redis `maxmemory` and its eviction policy separately on the server. Decoded objects
retained by application callers and JVM overhead have separate lifetimes.

The memory provider serializes a group's lookup, conditional fill and invalidation
on one of 32 locks selected by group name. Different groups can proceed concurrently.
The entry and payload limits apply to the entire store. Closing the store waits for
active operations before discarding generations and values.

A catalog or table invalidation changes its generation. Obsolete serialized values expire under their original TTL. The Metadata subsystem closes the selected store after catalog use and event dispatch have stopped. A Coordinator closes its own Redis client pool and leaves other Coordinators' entries intact.

### 3.6 MetadataSyncService — Metadata Synchronization

Server assembles the table projection reader, projection transaction writer and sync repository
on one PostgreSQL database. The periodic Coordinator schedule supplies the deployment and adapter
from the federation handle. Before the first external read, the service recovers accepted work
and issues a new durable observation epoch under the current deployment row lock.

| Source path | Projection and progress |
|---|---|
| Full enumeration | Adds observed schemas and refreshes positively observed tables by authoritative point lookup. Omitted names are preserved. A missing or failed lookup for a listed table records a partial scan. |
| Incremental batch | Uses events as table references and rereads each current source object. Explicit absence deletes the projection. Only a completely applied, source-certified interval advances the checkpoint. |
| Push callback | Rechecks the named object for every notification, including DELETE. An old delete received after recreation publishes the recreated table. A source failure propagates and retains the projection. |
| Drift sample | Uses the parent batch's epoch for a separate current-source read and any column repair. The sampled check is diagnostic and never advances progress independently. |

A later epoch supersedes an earlier observation across Coordinator processes. Both mutation
and completion reservation verify the epoch under the deployment lock. A pending durable intent
blocks a new epoch until recovery under its original identity. Previously committed operations
remain visible and confirmable by ID. Each projection, tenant impact, invalidation and receipt
share a transaction. Checkpoint and run receipt have their own atomic transaction. A new epoch
can interrupt an incomplete scan, including an empty run awaiting completion.

The serialized projection preserves source creation and update instants at their supplied precision.
A same-name recreation replaces the previous object’s creation time.

A provider certifies point-in-time table existence or absence via `observeTable`. The cache decorator
forwards this operation directly. Unsupported lookup, timeout, access denial and ambiguous absence
cannot authorize deletion. A complete change interval identifies affected keys; it supplies no
per-object version. The current SPI supplies no common read snapshot for a full catalog. Readers
can see committed rows of a partial scan, and external changes after a point lookup remain possible.
Full verification of a catalog at one source revision would require a provider-issued snapshot or
comparable versioned tombstones. External federation providers must supply their own authority;
the repository ships no production Federation backend. Coordinator periodically polls. The push
entry point applies these guarantees when explicitly subscribed; no automatic subscription ships.

### 3.7 SchemaEvolutionValidator — Schema Change Validation

![/**](../../website/static/img/diagrams/generated/metadata-10-7164a01099.svg)


### 3.8 FederatedCatalog SPI — External Catalog Federation Interface

`FederatedCatalog` lives in `pangrova-metadata/pangrova-metadata-api` under
`org.pangrova.metadata.api.catalog`.
It exposes schema/table enumeration, table metadata and statistics, incremental
`readChangesSince(Instant)` returning `MetadataChangeBatch`, and adapter close.
The caching decorator forwards incremental batches and authoritative point lookups directly to the provider.

A complete-through bound must represent every change (including deletions) in the
requested interval and exclude late commits into that interval. A successful SELECT,
an empty result, or the current database time is insufficient. An adapter without
that guarantee explicitly returns an absent bound. Pull-only providers reject a push subscription with an explicit unsupported-operation error. Federation
factory discovery is plugin-based; a configured provider name alone does not establish
an installed implementation or its capabilities.

## 4. Unified Metadata Model

### 4.1 TableMetadata — Cross-Catalog Common Model

```java
/**
 * Unified table metadata model
 *
 * All FederatedCatalogs convert external-backend metadata into this model.
 * This model is the basic unit for Metastore persistence and cache storage.
 *
 * Relationship to ConnectorTableMetadata (connectors.md §1.2):
 * - ConnectorTableMetadata is the Connector SPI internal model, oriented toward query execution
 * - TableMetadata is the metadata-management-layer model, oriented toward federated storage and caching
 * - MetadataService.resolveTable() handles conversion between the two
 */
public record TableMetadata(
    String catalog,
    String schema,
    String table,
    List<ColumnMetadata> columns,
    Map<String, String> partitionSpec,
    List<String> sortOrder,
    Map<String, String> properties,
    Instant createdAt,
    Instant updatedAt
) {
    public String qualifiedName() {
        return catalog + "." + schema + "." + table;
    }
}

public record ColumnMetadata(
    String name,
    ColumnType type,
    boolean nullable,
    String comment,
    Map<String, String> tags    // data-classification tags (see data-governance.md §5)
) {}

/**
 * Column type — supports parameterized types (DECIMAL(p,s), VARCHAR(n))
 */
public record ColumnType(
    String baseType,            // INT, BIGINT, FLOAT, DOUBLE, DECIMAL, VARCHAR, ...
    int precision,              // DECIMAL precision; 0 for other types
    int scale,                  // DECIMAL scale; 0 for other types
    int length                  // VARCHAR length; 0 for other types
) {
    public static ColumnType of(String baseType) {
        return new ColumnType(baseType, 0, 0, 0);
    }

    public static ColumnType decimal(int precision, int scale) {
        return new ColumnType("DECIMAL", precision, scale, 0);
    }

    public static ColumnType varchar(int length) {
        return new ColumnType("VARCHAR", 0, 0, length);
    }

    @Override
    public String toString() {
        if (precision > 0) return baseType + "(" + precision + "," + scale + ")";
        if (length > 0) return baseType + "(" + length + ")";
        return baseType;
    }
}
```


### 4.2 TableMetadata ↔ ConnectorTableMetadata Conversion Contract

`MetadataService.resolveTable()` handles conversion between `TableMetadata` (the metadata-management layer) and `ConnectorTableMetadata` ([connectors.md §1.2](./connectors.md)). The two models serve different purposes, their field sets are not fully aligned, and conversion adds or drops some information.

#### Field Mapping

| TableMetadata Field | ConnectorTableMetadata Field | Direction | Notes |
|---|---|---|---|
| `catalog` | (implicit, from CatalogHandle) | → only | ConnectorTableMetadata has no catalog name; it is provided by the CatalogHandle context |
| `schema` + `table` | `SchemaTableName` | ↔ | lossless in both directions |
| `columns` | `List<ColumnMetadata>` | ↔ | see the type-mapping table below |
| `columns[].tags` | — | → lost | **Information loss**: ConnectorTableMetadata has no data-classification tags; they are dropped during conversion |
| `partitionSpec` | `ConnectorTableLayout.partitioning` | → transform | Map format is converted to the Connector's PartitioningHandle |
| `sortOrder` | `ConnectorTableLayout.sortOrder` | → transform | String list is converted to a SortItem list |
| `properties` | `Map<String, Object> properties` | ↔ | value type is widened from String to Object |
| `createdAt` / `updatedAt` | — | → lost | **Information loss**: ConnectorTableMetadata has no audit timestamps |
| — | `ConnectorTableHandle` | ← only | **Information gain**: created by the Connector; includes runtime state such as snapshot ID and delete-file information |

#### Type Mapping (ColumnType ↔ Connector Type)

| ColumnType | Connector Type | Reversible |
|---|---|---|
| `INT` | `IntegerType` | ✓ |
| `BIGINT` | `BigIntType` | ✓ |
| `FLOAT` | `RealType` | ✓ |
| `DOUBLE` | `DoubleType` | ✓ |
| `DECIMAL(p,s)` | `DecimalType(p,s)` | ✓ |
| `VARCHAR(n)` | `VarcharType(n)` | ✓ |
| `BOOLEAN` | `BooleanType` | ✓ |
| `DATE` | `DateType` | ✓ |
| `TIMESTAMP` | `TimestampType` | ✓ (precision may differ) |
| Nested (STRUCT/ARRAY/MAP) | `RowType/ArrayType/MapType` | ✓ (recursive) |

#### Information Loss and Compensation

Information lost during conversion is compensated by the following mechanisms:

| Lost Field | Compensation | When Needed |
|---|---|---|
| `tags` (data classification) | classification authority must be read from Governance; table projections do not grant policy authority | when RLS/Column Masking needs tag information ([security.md §5](./security.md)) |
| `createdAt/updatedAt` | available as source metadata or local table-projection observations; actual query routing determines freshness | auditing and data-governance scenarios |
| `ConnectorTableHandle` | created by `ConnectorMetadata.getTableHandle()`; includes runtime information such as the Iceberg snapshot ID | required during query execution |

#### Conversion Implementation

```java
/**
 * TableMetadata ↔ ConnectorTableMetadata converter
 *
 * One-way conversion: resolveTable() obtains ConnectorTableMetadata from ConnectorMetadata,
 * then maps the selected source observation. Local projections do not replace current governance or source authority.
 *
 * No reverse conversion is provided: ConnectorTableMetadata → TableMetadata is handled by MetadataSyncService,
 * which builds TableMetadata directly from the external backend via the FederatedCatalog.
 */
public class MetadataModelConverter {

    public static ResolvedTable merge(
            ConnectorTableMetadata connectorMeta,
            ConnectorTableHandle tableHandle,
            Optional<TableMetadata> cachedMeta) {
        // ConnectorTableMetadata provides: schema, columns, properties, partitioning
        // TableMetadata adds: tags, createdAt, updatedAt
        // ConnectorTableHandle provides: snapshot ID, runtime state
        return new ResolvedTable(connectorMeta, tableHandle,
            cachedMeta.map(TableMetadata::columnTags).orElse(Map.of()));
    }
}
```

### 4.3 MetadataChange — Synchronization Change Model

```java
/**
 * A source hint for one table. Optional metadata can diagnose a stale change feed.
 */
public record MetadataChange(MetadataChangeType type, QualifiedTableRef tableRef, TableMetadata metadata) {}

/**
 * Synchronization result
 */
public record SyncResult(
    String catalogName,
    String syncType,
    Instant syncTime,
    int changesApplied,
    int errors,
    List<String> errorMessages,
    long durationMs
) {}
```

### 4.4 TableMetadata JSON Serialization

```java
/**
 * TableMetadata serializer
 *
 * Used for Metastore persistence (PostgreSQL JSONB columns) and Redis caching.
 * Guarantees round-trip: serialize(deserialize(json)) == json
 */
public class TableMetadataSerializer {

    private final ObjectMapper mapper;

    public TableMetadataSerializer() {
        this.mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    public String serialize(TableMetadata metadata) {
        try {
            return mapper.writeValueAsString(metadata);
        } catch (JsonProcessingException e) {
            throw new MetadataSerializationException("Serialize failed", e);
        }
    }

    public TableMetadata deserialize(String json) {
        try {
            return mapper.readValue(json, TableMetadata.class);
        } catch (JsonProcessingException e) {
            throw new MetadataSerializationException(
                "Deserialize failed: " + json.substring(0, Math.min(100, json.length())), e);
        }
    }
}
```

Serialization example:

```json
{
  "catalog": "iceberg_prod",
  "schema": "warehouse",
  "table": "orders",
  "columns": [
    {"name": "order_id", "type": {"baseType": "BIGINT"}, "nullable": false, "comment": "Primary key", "tags": {}},
    {"name": "customer_id", "type": {"baseType": "BIGINT"}, "nullable": false, "comment": null, "tags": {}},
    {"name": "amount", "type": {"baseType": "DECIMAL", "precision": 18, "scale": 2}, "nullable": false, "comment": "Order amount", "tags": {}},
    {"name": "email", "type": {"baseType": "VARCHAR", "length": 255}, "nullable": true, "comment": null, "tags": {"pii_type": "PII_EMAIL"}}
  ],
  "partitionSpec": {"date": "day(created_at)"},
  "sortOrder": ["created_at DESC"],
  "properties": {"format-version": "2", "write.format.default": "parquet"},
  "createdAt": "2024-01-01T00:00:00Z",
  "updatedAt": "2024-06-15T12:30:00Z"
}
```

### 4.7 Table Control Plane (Ownership and Admission)

The Coordinator selects managed Iceberg and Paimon tables from an acknowledged
MetaServer catalog deployment. The provider must match the current internal
owner and the catalog must be active, configured with `type=meta` and serving
the caller's tenant. A missing owner, an unacknowledged revision or a private
retained deployment cannot open a managed SQL write. Table creation and
initial write planning use this same deployment identity. Statistics, policy
bindings and maintenance operations each require their own authority.

The Coordinator acquires the Paimon catalog format from the same artifact as
the installed connector factory. It uses this service to observe, pin and
restore Paimon sources for training datasets in both role layouts. The
Coordinator holds the format lease until its consumers have drained.

Catalog visibility is not ownership. The control plane adds the management state that a
connector cannot answer: who owns a table, which format identity it has, and whether
Pangrova may write, drop, or maintain it.

| Mode | Source | Persisted | Query | Governance | Maintenance | DML / DROP |
|---|---|---|---|---|---|---|
| `OBSERVED` | visible in the catalog, no control record | no | yes | observe only | no | no |
| `LINKED` | explicit adoption of an external table | yes | yes | yes | only policy-authorized non-destructive operations | no |
| `MANAGED` | created or written by Pangrova | yes | yes | yes | yes | yes |

- `table_control_registry` stores only `LINKED` / `MANAGED`; `OBSERVED` is computed on every
  resolve and never written. A connector remains the authority for schemas, snapshots, and
  statistics.
- A control record carries a stable `table_id`, the format UUID (`format_table_uuid`), the
  last observed `version_token`, and a `metadata_revision` that increments on every mutation.
  Drop/recreate under the same name therefore produces a different identity; stale handles
  and write intents cannot silently target the new table.
- Registration and adoption also capture the authoritative catalog incarnation and revision.
  Admission, controlled resolution (including cache hits), governance bindings, statistics,
  observations and rename/drop completion reject a deployment mismatch even when the physical
  table UUID has not changed. A stale local catalog handle is rejected against the durable
  descriptor before control authority can be used. Catalog replacement never rebinds an old
  control record automatically; a newly created table receives a new stable table ID.
  SQL DROP and the trusted Metadata API check the captured deployment before physical
  deletion, including shadow mode; completion retains its revision/deployment checks.
  This is not an atomic Catalog lease across connector I/O.
- Existing records with no catalog binding fail closed. The background observer may backfill
  both missing fields only for an explicitly legacy-write-allowlisted table whose live format
  UUID and location match the identity already recorded. It cannot overwrite an existing or
  partial deployment binding. Operators must confirm the intended current deployment before
  adding an entry to this migration allowlist. A LINKED record can be explicitly unlinked
  and adopted again to obtain a new stable ID without inheriting its previous bindings.
- `CREATE TABLE` registers `MANAGED` in the same DDL path. If the physical table was created
  but registration failed, the record is stored as `ORPHANED_MANAGED` and the DDL fails.
  `DROP TABLE` retires the captured live record (`DROPPED`). `ALTER TABLE ... RENAME`
  persists its original source and operation identity, then reserves both names through
  `table_control_name_reservation`. Registry changes, reservations and invalidations are
  atomic. Both names reject access and CREATE while RENAMING; successful completion
  releases the source name. An ambiguous connector exception retains the intent and
  reservations until the outcome can be proved.
- Ownership is checked before the connector is touched: `DdlExecutor` for DROP/ALTER,
  `CatalogMetadata` for the REST/metadata path, and `QuerySchedulingEngine` for
  distributed DML. Connectors are never asked to infer writability from catalog type.
- Capabilities are a separate, fail-closed contract. A connector returns `TableCapabilities`
  from `getTableCapabilities`; the default (`TableCapabilities.UNSUPPORTED`) declares nothing,
  and undeclared always means unsupported. Ownership admits a write; capabilities then decide
  whether the format can execute it. `INSERT` requires `supportsWrite`, and
  `UPDATE`/`DELETE`/`MERGE` additionally require `supportsDelete`. A missing capability fails
  before connector allocation with `CONNECTOR_UNSUPPORTED_OPERATION`. Iceberg keeps
  `supportsEqualityDeleteRead=false` and fails closed on equality delete files until the read
  path is verified against a reference engine; maintenance operations and system tables are
  likewise declared per format rather than inferred.
- `ALTER TABLE ... ADOPT` creates a `LINKED` record from the connector's live identity and
  version. It fails closed when the connector cannot report a format UUID, when the table is
  already `MANAGED`, or when an existing record's identity no longer matches (drop/recreate).
  Re-adopting the same identity is idempotent. ADOPT never changes the physical table.
- `ALTER TABLE ... UNLINK` retires a `LINKED` record only; the physical table stays and returns
  to `OBSERVED`. It rejects `OBSERVED` (nothing to unlink) and `MANAGED` (use `DROP TABLE`).
- Resolution caches a controlled entry only while its `metadata_revision` and version token
  still match the registry; `OBSERVED` entries use the short-lived local cache.
- `TableVersionObserver` reconciles every live `LINKED`/`MANAGED` record with the connector on
  the leader's metadata-sync cadence. CREATE and ADOPT bind the authenticated tenant to the
  registration in `observation_tenant`. The system principal uses that namespace for each
  lookup after checking current tenant visibility and catalog deployment identity. Loss of
  access records a failed observation and leaves the table state unchanged. A new `version_token` advances `metadata_revision`,
  appends `table_control_version_observation`, writes `invalidation_log`, and emits
  `ExternalCommitObservedEvent`. An observation is not a Pangrova write commit and never enters
  the write commit journal.
- A changed `format_table_uuid` or location transitions the record to `QUARANTINED`; writes and
  maintenance stay blocked until an operator confirms the replacement. A table the catalog no
  longer resolves becomes `STALE`. An unreachable catalog aborts the pass instead: discovery
  failure is never treated as proof of deletion.
- `OBSERVED` tables are never persisted or observed in the background. Resolution captures the
  live version token and its cache entry expires after 30 seconds (or the configured resolution
  TTL if shorter), so a drop/recreate is picked up without writing control state.
- `SHOW TABLE CONTROLS [FROM|IN catalog[.schema[.table]]]` reads the control plane:
  - without a scope it lists persisted `LINKED`/`MANAGED` records across all catalogs;
  - with a catalog/schema scope it merges the live catalog listing in as `OBSERVED` rows;
  - with a single-table scope it additionally resolves that table's live `format_table_uuid`
    and `version_token`.
  Control records missing from the live listing stay visible so `STALE`/`QUARANTINED` state is
  never hidden. This statement never writes control state. Rows also carry the collected
  statistics summary (`stats_version`, `stats_row_count`, `stats_data_size`,
  `stats_computed_at`), with `-1` meaning none are available.
- `ANALYZE TABLE` collects connector statistics only for an `ACTIVE` `LINKED`/`MANAGED` record and
  persists them in `table_control_statistics`, keyed by `table_id` and bound to the version
  token observed during collection. The collection aborts if the version changes mid-run, if the
  connector reports no version token, or if it reports no usable statistics; nothing is stored
  under a fabricated zero. The planner's `PlanningReadBindingResolver` uses a persisted row only
  when its stable ID and version match both the admitted control record and the bound
  connector version. The optimizer otherwise uses the selected source's connector estimates. `UNLINK` and `DROP TABLE` purge the row with the other table-scoped state, so a
  reused name cannot inherit old cardinalities.
- The SQL planner resolves a fully qualified source through the catalog at the root
  before consulting the session's default namespace. The catalog name therefore
  does not trigger a table lookup in the default namespace. Unqualified sources
  still resolve against their session defaults. An admitted Iceberg JDBC query
  checks the exact first-level namespace by name before consulting the schema
  listing. Exact spelling wins when names differ only by case. Names without
  an exact match use case-insensitive resolution. The query reuses each named
  check during compilation. Explicit schema listing still enumerates the catalog.
  The selected source proceeds through ownership, snapshot and split validation.
- `TablePolicyAssignmentService` stores governance artifacts (column tag, column mask, row filter,
  quality rule, lineage) in `table_control_governance_binding`, keyed by `table_id` and the
  artifact reference. Binding requires an `ACTIVE` `LINKED`/`MANAGED` record: an `OBSERVED`
  table has no stable identity, and a `QUARANTINED`/`STALE` record may describe a replaced
  table. `requireCurrentAssignment` re-resolves the live record and rejects a binding
  left over from a dropped/recreated table even though the name matches; callers that
  resolve a binding by name use it instead of trusting the name. Query-time tag and
  mask enforcement is name-keyed, so a recreated table can only inherit over-masking
  (never a policy bypass), and every control-plane operation on it fails until the
  record is `ACTIVE` again.
  `UNLINK` and `DROP TABLE` purge every binding for the retired `table_id`, so a new table
  created under the same name starts without inherited governance.

Staged rollout (system properties):

| Property | Default | Effect |
|---|---|---|
| `pangrova.table-control.enabled` | `true` | Write control records in shadow mode |
| `pangrova.table-control.external-readonly` | `false` | Enforce rejection of DML/DROP on `OBSERVED`/`LINKED` |
| `pangrova.table-control.legacy-write-allowlist` | empty | Comma-separated `catalog.schema.table` names lazily registered as `MANAGED` during migration |

Enforcement must use `JdbcTableControlStore` (wired whenever the metadata datasource exists)
so every coordinator reaches the same ownership decision. The in-memory store is limited to
tests and metadata-less modes.


---

## 5. Metadata Persistence

### 5.1 Canonical PostgreSQL initialization

`pangrova-metastore-migrations` is the sole owner of `db/migration` resources and the
checksum manifest. Server and PostgreSQL tests use that bundle to initialize an empty
database. Repositories never create parallel schemas. The new project does not need
historical data conversion, dual writes, or compatibility stores.

Catalog current/history rows, schema/table projections, and invalidation outbox remain
separate facts. V107 adds synchronization progress and immutable run receipts; V108 adds per-operation projection receipts. Runtime
code no longer reads or writes the historical `sync_history` table. The earlier
MySQL-style schema/full-text examples have been removed; the canonical SQL resources
are the executable PostgreSQL specification.

### 5.2 Independent domain ports and PostgreSQL implementations

| Capability | Contract in Catalog Persistence API | PostgreSQL implementation |
|---|---|---|
| Current deployment and exact revision history | `CatalogDeploymentRepository` | `PostgresCatalogDeploymentRepository` |
| Read rebuildable table projections | `TableProjectionRepository` | `PostgresTableProjectionRepository` |
| Read observed schema names | `SchemaProjectionRepository` | `PostgresSchemaProjectionRepository` |
| Deployment-fenced projection + invalidation + receipt | `MetadataProjectionTransactions` | `PostgresMetadataProjectionTransactions` |
| Source progress, diagnostics and completion receipts | `MetadataSyncRepository` | `PostgresMetadataSyncRepository` |

The projection transaction contract is owned by `pangrova-metastore-workflow-api`,
with the PostgreSQL coordinator in `pangrova-metastore-workflow-postgresql`;
Catalog Persistence retains the deployment, projection-read, and synchronization
ports.

The former composite MetadataStore interface and PostgresMetadataStore implementation have
been removed. Deployment-only consumers do not implement or borrow projection methods.
Server selects providers explicitly; each provider borrows the same externally owned
DataSource and closes only the connections it acquires.

Only `org.pangrova.protocol.catalog` defines how catalog storage interprets
execution messages. Iceberg and Paimon identify a winning writer by the stage
and partition in its original seal. Lance compaction checks the registered
Worker and its process identity together before joining the assigned reply.

For a Lance extent, `LanceBlobExtentAuthority` selects the original query
pin, retained media pin, or append reservation. The catalog owner checks that
authority and loads the selected creator receipts in one transaction. The
protocol validates the original inventory, observer, parent root and exact
pack receipt against those rows. A reference to an ancestor carries no new
read permission. The Worker still verifies page reachability and the page
digest. Aborted pack reclamation requires the independently recorded observer
and the exact version under the existing reclamation claim.

Deployment current/history publication and its invalidation are atomic. Each table
mutation and its invalidation are atomic, including its operation receipt and current deployment check; schema observation batches use the same atomic port. A schema list is an observed upsert batch, not a complete snapshot or a
request to delete omitted schemas. Failed/unknown persistence outcomes must not become
empty results or successful local-cache notifications.

Provider-internal `PostgresCatalogPersistenceBase` shares transaction handling.
Its package is excluded from consumer exports. RuntimeException/Error during rollback
is attached to the original failure, and shared resources are not closed by repositories.
This helper is not a domain SQL callback API. The projection workflow has its own typed
transaction coordinator; package-private SQL participants borrow its connection and
never commit or close it. Table/schema repositories are read-only. Receipt JSON stays
inside the PostgreSQL Provider and has an explicit format version. A replay confirms
past execution, including after deployment replacement; it never grants current authority.
Schema observations do not reconcile omitted schemas. PostgreSQL timestamp-column
precision remains unchanged; operation JSON retains request identity for exact replay.
The schema read port currently has component tests but no production consumer; it is
not evidence that a new end-user schema-list endpoint has been delivered.

The existing table-projection substring search primitive is implemented but currently
has no production caller. It is not a full-text search feature or an advertised SQL
entry point. Inventory search requirements and its eventual endpoint/retirement remain
an explicit capability-review item.

### 5.3 Catalog deployment revision lifecycle

Canonical write tasks bind a catalog name, incarnation ID, revision, provider and
fingerprint. The authenticated deployment endpoint reads the immutable
`catalog_descriptor_revisions` snapshot for that exact identity; it never substitutes
the current `catalog_definitions` row. Current-row compare-and-swap and historical
insert commit in one metadata PostgreSQL transaction. V35 backfills the current row of
every existing catalog; revisions overwritten before V35 cannot be reconstructed and
exact requests for them fail closed.

New connector catalog revisions seal the installed connector's typed storage-routing
contract in the same current/historical transaction. Registration, a new startup
seed and property alteration derive the seal from the Coordinator's installed
plugin, never from a user property. The sealed deployment fingerprint commits
the original declaration plus the provider, contract revision and complete
warehouse route policies. The Worker receives the seal from the immutable
deployment endpoint and requires it to match its installed role before using the
connector. Older unsealed revisions preserve their original wire fingerprint and
remain limited to the original qualified policy; the migration does not rewrite
them. This identity seal does not itself enable a Native backend or storage
operation.

Catalog `DROP` deletes only the current row. `DROP`/re-`CREATE` gets a new incarnation,
so old and new snapshots remain distinguishable. Historical rows are not deleted
automatically; this is intentional capacity debt. Operators should monitor total
historical row count, `pg_total_relation_size(catalog_descriptor_revisions)`, growth
per catalog/incarnation and oldest `recorded_at`. Manual deletion is unsafe until a
durable revision lease/GC protocol exists:

1. Reserve the exact revision in the same transaction that commits a dispatchable
   `TaskRequest`/outbox record; never transmit before that commit.
2. Renew the reservation under the live execution anchor and exact owner fence;
   retain references needed by write-commit reconciliation after a task reply.
3. Mark the reservation terminal only after replay and write-commit paths are
   impossible; unknown owner, deadline or journal outcome retains the revision.
4. GC may delete a non-current revision only when no live or recoverable reference
   exists and the safety horizon has elapsed; a lease/GC race must preserve the
   snapshot or reject dispatch before it leaves the Coordinator.

A missing snapshot remains a hard error; never return a newer revision or use
provider-level defaults as a compatibility path.

The shared `X-Internal-Auth` secret is not tenant-scoped and the endpoint does not
itself require TLS. Any Worker holding that secret can request another tenant's
descriptor, and descriptor properties can contain connector secrets. Workload mTLS,
exact task/tenant/descriptor authorization, and secret references resolved at the
Worker remain required security work.

## 6. SQL DDL Support

### 6.1 Catalog DDL

A foreground SQL session binds the authenticated user and active tenant to the
accepted query. MetaServer publishes a new connector catalog at revision one
after the configured provider has stored and verified the immutable declaration.
`ALTER CATALOG` compares the selected descriptor digest before advancing the
revision. A SQL `NULL` in `SET PROPERTIES` removes that property.

`DROP CATALOG` detaches a serving connector binding belonging exclusively to
the active tenant. The state machine checks the original execution, current
`DROP_CATALOG` privilege, incarnation, revision and descriptor digest in the
same commit. Pending configuration transfers block removal. The current name
disappears together with publication of the receipt and invalidation. Readers
refresh the catalog baseline when an invalidated binding is absent. Retained
revisions and external data remain available to their recovery owners.
A new catalog under the same name receives a distinct incarnation.

```sql
-- register a Connector-backed Catalog
CREATE CATALOG iceberg_prod
USING iceberg
WITH (
    'uri' = 'http://iceberg-rest:8181',
    'warehouse' = 's3://data-lake/warehouse',
    's3.endpoint' = 'http://minio:9000',
    's3.access-key-id' = '${S3_ACCESS_KEY}',
    's3.secret-access-key' = '${S3_SECRET_KEY}'
);

-- register a Federation Catalog (external Metastore)
CREATE CATALOG hive_federation
USING hms
WITH (
    'uri' = 'thrift://hive-metastore:9083'
);

CREATE CATALOG glue_analytics
USING glue
WITH (
    'region' = 'us-east-1',
    'catalog-id' = '123456789012'
);

-- list registered Catalogs
SHOW CATALOGS;
-- output:
-- | name            | type       | provider | state  | last_sync_time       |
-- |-----------------|------------|----------|--------|----------------------|
-- | system          | INTERNAL   | built-in | ACTIVE | -                    |
-- | iceberg_prod    | CONNECTOR  | iceberg  | ACTIVE | 2024-06-15T12:30:00Z |
-- | hive_federation | FEDERATION | hms      | ACTIVE | 2024-06-15T12:29:45Z |
-- | glue_analytics  | FEDERATION | glue     | DEGRADED| 2024-06-15T12:25:00Z |

-- show Catalog details
DESCRIBE CATALOG iceberg_prod;

-- publish revised provider properties; tasks bound to an older revision retain its identity
ALTER CATALOG iceberg_prod SET PROPERTIES ('uri' = 'https://catalog.example.com/api');

-- unload a Catalog
DROP CATALOG hive_federation;

-- force a full sync
CALL system.sync_catalog('hive_federation', 'FULL');

-- view synchronization history
SELECT * FROM system.metadata.sync_history
WHERE catalog_name = 'hive_federation'
ORDER BY sync_time DESC LIMIT 10;
```


### 6.2 Metadata Queries (System Tables)

```sql
-- search tables across Catalogs
SELECT * FROM system.metadata.tables
WHERE table_name LIKE '%orders%';

-- view a table's column information
SELECT * FROM system.metadata.columns
WHERE catalog_name = 'iceberg_prod'
  AND schema_name = 'warehouse'
  AND table_name = 'fact_orders';

-- search by tag (integrates with data classification in data-governance.md §5)
SELECT * FROM system.metadata.columns
WHERE tags['pii_type'] IS NOT NULL;

-- view Catalog health status
SELECT * FROM system.metadata.catalog_health;
-- output:
-- | catalog_name   | state    | last_check_time      | consecutive_failures |
-- |----------------|----------|----------------------|----------------------|
-- | iceberg_prod   | ACTIVE   | 2024-06-15T12:30:00Z | 0                    |
-- | glue_analytics | DEGRADED | 2024-06-15T12:30:00Z | 5                    |

```

### 6.3 Schema Evolution DDL

```sql
-- add a column
ALTER TABLE iceberg_prod.warehouse.orders
ADD COLUMN shipping_address VARCHAR(500) AFTER customer_id;

-- type promotion (safe change)
ALTER TABLE iceberg_prod.warehouse.orders
ALTER COLUMN amount TYPE DECIMAL(20, 4);

-- unsafe change — rejected by SchemaEvolutionValidator
ALTER TABLE iceberg_prod.warehouse.orders
ALTER COLUMN amount TYPE INT;
-- ERROR: Incompatible type change: amount from DECIMAL(18,2) to INT

-- change nullability (only non-nullable → nullable is allowed)
ALTER TABLE iceberg_prod.warehouse.orders
ALTER COLUMN customer_id SET NULL;

-- view schema change history
SELECT * FROM iceberg_prod.warehouse.orders$schema_history;
```


---

## 7. Observability Integration

### 7.1 Metadata Metrics

All metrics are exposed to Prometheus via the MetricsProvider SPI (see [observability.md §2.1](./observability.md)).

| Metric | Type | Description |
|--------|------|------|
| `pangrova.metadata.cache.l1.hits` | Counter | L1 (Caffeine) cache hits |
| `pangrova.metadata.cache.l1.misses` | Counter | L1 cache misses |
| `pangrova.metadata.cache.evictions` | Counter | cache evictions |
| `pangrova.metadata.cache.size` | Gauge | current number of cache entries |
| `pangrova.metadata.catalog.health` | Gauge | Catalog health status (1=ACTIVE, 0.5=DEGRADED, 0=DOWN) |
| `pangrova.metadata.catalog.count` | Gauge | total number of registered Catalogs |
| `pangrova.metadata.sync.duration_ms` | Histogram | distribution of sync durations |
| `pangrova.metadata.sync.changes` | Counter | number of synced changes (by catalog label) |
| `pangrova.metadata.sync.errors` | Counter | number of sync errors (by catalog label) |
| `pangrova.metadata.resolve.latency_ms` | Histogram | resolveTable latency distribution |
| `pangrova.metadata.schema.validation.rejected` | Counter | number of rejected schema changes |


### 7.2 Metadata Operation Tracing

The following decorator is a proposed instrumentation pattern. The current source
tree does not contain this class.

```java
/**
 * Metadata operation tracing
 *
 * Each MetadataService method creates a Span,
 * associated with the query-level Trace (see observability.md §4.1).
 */
public class TracedMetadataService implements MetadataService {

    private final MetadataService delegate;
    private final TracingProvider tracing;

    @Override
    public ResolvedTable resolveTable(SessionContext session, TableRef tableRef) {
        Span span = tracing.startSpan("metadata.resolveTable", SpanKind.INTERNAL);
        try (Scope scope = span.makeCurrent()) {
            span.setAttribute("catalog", tableRef.getCatalog());
            span.setAttribute("schema", tableRef.getSchema());
            span.setAttribute("table", tableRef.getTable());

            ResolvedTable result = delegate.resolveTable(session, tableRef);

            span.setAttribute("cache.hit", result.isFromCache());
            return result;
        } catch (Exception e) {
            span.setStatus(StatusCode.ERROR, e.getMessage());
            span.recordException(e);
            throw e;
        } finally {
            span.end();
        }
    }
}
```

### 7.3 Grafana Dashboard Recommendations

![Metadata Management Dashboard](../../website/static/img/diagrams/generated/metadata-20-37c55d388c.svg)


---

## 8. Configuration Reference

Configuration examples use YAML. Only keys listed in the
[configuration key reference](../configuration/reference.md) are part of the
verified typed runtime surface.

![# metadata-config.yaml](../../website/static/img/diagrams/generated/metadata-21-6760835c35.svg)


---

## 9. Event-Driven Architecture

### 9.1 MetadataEventDispatcher

Metadata changes are broadcast over an event bus, decoupling downstream consumers.

```java
/**
 * Metadata event dispatcher
 *
 * Consumers:
 * - MetadataCache: invalidate the cache
 * - QueryResultCache: invalidate associated query results (see query-optimization.md §3.3)
 * - LineageEventEmitter: record lineage (see data-governance.md §3)
 * - SecurityPolicyRefresher: refresh security policy (see security.md)
 * - StreamingMetadataTracker: update streaming-table metadata (see streaming.md)
 */
public class MetadataEventDispatcher {

    private final List<MetadataEventListener> listeners = new CopyOnWriteArrayList<>();
    private final ExecutorService asyncExecutor;

    public void addListener(MetadataEventListener listener) {
        listeners.add(listener);
    }

    public void dispatch(MetadataEvent event) {
        for (MetadataEventListener listener : listeners) {
            asyncExecutor.submit(() -> {
                try {
                    listener.onEvent(event);
                } catch (Exception e) {
                    // event consumption failures do not affect the main flow
                    log.warn("Event listener failed: {}", listener.getClass().getSimpleName(), e);
                }
            });
        }
    }
}

/**
 * Metadata event types
 */
public sealed interface MetadataEvent {
    record CatalogCreatedEvent(CatalogDescriptor descriptor) implements MetadataEvent {}
    record CatalogDroppedEvent(String catalogName) implements MetadataEvent {}
    record CatalogStateChangedEvent(String catalogName, CatalogState oldState, CatalogState newState) implements MetadataEvent {}
    record TableCreatedEvent(TableRef tableRef, TableMetadata metadata) implements MetadataEvent {}
    record TableDroppedEvent(TableRef tableRef) implements MetadataEvent {}
    record TableAlteredEvent(TableRef tableRef, List<SchemaChange> changes) implements MetadataEvent {}
    record MetadataSyncedEvent(String catalogName, MetadataChange change) implements MetadataEvent {}
}

public interface MetadataEventListener {
    void onEvent(MetadataEvent event);
}
```


---

## 10. Error Handling

### 10.1 Exception Hierarchy

```java
/**
 * Base class for metadata exceptions
 */
public class MetadataException extends RuntimeException {
    public MetadataException(String message) { super(message); }
    public MetadataException(String message, Throwable cause) { super(message, cause); }
}

// Catalog-related
public class CatalogNotFoundException extends MetadataException { ... }
public class CatalogAlreadyExistsException extends MetadataException { ... }
public class CatalogSuspendedException extends MetadataException { ... }
public class CatalogProviderNotFoundException extends MetadataException { ... }
public class CatalogNotEmptyException extends MetadataException { ... }

// Table-related
public class TableNotFoundException extends MetadataException { ... }

// external-backend-related
public class CatalogBackendException extends MetadataException { ... }

// persistence-related
public class MetastoreException extends MetadataException { ... }

// serialization-related
public class MetadataSerializationException extends MetadataException { ... }

// Schema-change-related (not an exception, a structured result)
public record ValidationResult(boolean compatible, List<String> errors, List<String> warnings) {}
```



**Exception → PangrovaErrorCode Mapping**:

| Exception | Error Code | Code | Retryable |
|-----------|-----------|------|-----------|
| CatalogNotFoundException | CATALOG_NOT_FOUND | 1701 | No |
| CatalogAlreadyExistsException | CATALOG_ALREADY_EXISTS | 1702 | No |
| CatalogSuspendedException | CATALOG_SUSPENDED | 1703 | No |
| CatalogProviderNotFoundException | CATALOG_PROVIDER_NOT_FOUND | 1704 | No |
| CatalogBackendException | CATALOG_BACKEND_ERROR | 1705 | Yes (external) |
| MetastoreException | METASTORE_ERROR | 1706 | Yes (transient) |
| MetadataSerializationException | METADATA_SERIALIZATION_ERROR | 1707 | No |
| TableNotFoundException | TABLE_NOT_FOUND | 1101 | No |

> Note: `CatalogBackendException` and `MetastoreException` are retryable because they represent transient external failures. All other metadata errors are user errors (wrong name, already exists, etc.) and should not be retried. Error codes registered in [resilience.md §2](./resilience.md).

### 10.2 Error Handling Strategy

![Error Handling Strategy](../../website/static/img/diagrams/generated/metadata-24-f8f4d3d991.svg)


---

## 11. Module Structure

```text
pangrova-metadata/
  pangrova-metadata-api/       # metadata.api values, public provider contracts and internal Catalog ports
    .../persistence/catalog/api/catalog/          # deployment authority
    .../persistence/catalog/api/projection/       # table and schema projection ports
    .../persistence/catalog/api/synchronization/  # checkpoints and run receipts
    .../persistence/catalog/api/source/           # authoritative snapshot registry
    .../persistence/catalog/api/exception/        # synchronization and metadata errors
    .../persistence/catalog/api/invalidation/     # maintenance port
  pangrova-metadata-codec/     # shared table metadata encoding
  pangrova-metadata-catalog/   # domain orchestration, caches and remaining adapters
pangrova-metastore/
  pangrova-metastore-catalog-postgresql/
    .../postgresql/catalog/
    .../postgresql/projection/
    .../postgresql/synchronization/
    .../postgresql/invalidation/
    .../postgresql/transaction/ # internal, not consumer-exported
  pangrova-metastore-migrations/  # sole canonical initialization resource bundle
```

This is the currently implemented ownership, not a claim that all Metadata adapters,
graph providers or Coordinator assembly have reached their final locations. The
[architecture rules](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/architecture.md) define the ownership constraints;
current tests and `.pangrova/modules.yaml` record the verified state.

## 12. Observability Integration

This section defines the metrics and tracing integration points for the metadata management layer. For the full observability design, see [observability.md](./observability.md).

### 12.1 Metrics

| Metric | Type | Source Component | Description |
|--------|------|-----------------|-------------|
| `pangrova.metadata.catalog.refresh_total` | counter | CatalogRegistry | Catalog refresh operations |
| `pangrova.metadata.catalog.refresh_latency_ms` | histogram | CatalogRegistry | Catalog refresh latency |
| `pangrova.metadata.schema.cache_hit_ratio` | gauge | SchemaCache | Schema cache hit ratio |
| `pangrova.metadata.table.resolve_latency_ms` | histogram | FederatedCatalog | Table resolution latency |
| `pangrova.metadata.event.published_total` | counter | MetadataEventBus | Metadata change events published |

### 12.2 Tracing

Metadata management emits the following spans (see [14 §4](./observability.md) for span schema):

- `metadata.catalog.resolve` — Catalog resolution span
- `metadata.table.get` — Table metadata fetch span
- `metadata.schema.list` — Schema listing span
- `metadata.stats.collect` — Statistics collection span



> **Cross-reference (§3.1 MetadataService):** `MetadataService` resolves tables and
> Planner builds its Calcite root using `MetadataSchemaBuilder`. The registry implements the
> borrowed `CatalogReadAccess` contract. Table ownership checks remain in Table.
> `FederationCatalogHandle` wraps the `FederatedCatalog` SPI described in §3.8.


> **FederatedCatalog Authoritative Location**: FederatedCatalog SPI is defined in §3.8 of this document (07). All former references to "11 §6.2" have been corrected to point here. See also [00 §5.1](./overview.md) SPI summary table.


The production implementation of `MetadataService` is `metadata.catalog.CatalogMetadata`. Planner borrows the public interface to enumerate the visible catalogs for its Calcite schema. The installed registry supplies schemas and selected table handles under the authenticated connector session.

`CatalogTableResolution` owns the read cache and `CatalogTableDdl` owns physical DDL and invalidation. `MetadataQueryScopes` accounts for catalog admission and release under the exact issued query authority. Failed cleanup retains that scope for a retry. `CatalogColumnTags` verifies the column type and stable table identity before passing the operation to the Governance-owned bindings.


### Engine creation declarations

`CatalogMetadata.createTable` forwards typed scalar declarations to connector
schema builders. DECIMAL uses the supplied precision and scale; VARCHAR retains its
optional length. Missing/invalid parameters, unknown types and structured declarations
that the Metadata model cannot represent are rejected before physical creation. The
service does not fabricate format field IDs. This bridge does not establish REST
catalog protocol compatibility, recursive schema/nullability support or field-bound
governance; each requires its own provider contract and qualification.

### Durable synchronization recovery

Catalog Persistence records immutable projection and completion intents before execution.
`MetadataSyncService` resolves them under their original IDs before reading another source batch,
including when the service and providers are recreated. An unresolved intent rejects new IDs;
Pending and OutcomeUnknown errors stop the invocation without a full-sync fallback. Projection,
parent schema observation, invalidation, receipt and terminal intent state commit together;
checkpoint, completion receipt and terminal intent state also commit together. Obsolete deployment
intents are fenced and rejected, never reauthorized with a current descriptor.

The observation epoch and per-operation recovery interact as described in §3.6. Generic cache invalidation is durable.
Process-local schema-evolution event recovery, retention and cancellation of in-flight source calls remain open.
