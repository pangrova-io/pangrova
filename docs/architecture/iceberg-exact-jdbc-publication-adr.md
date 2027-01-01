---
title: "Exact Iceberg JDBC Publication"
description: "Private same-database publication cohort, transaction invariants, and current qualification limits"
---

# Private exact Iceberg JDBC publication

The write commit journal remains the logical operation authority. V192 retains the original
physical SDK PUT reservation, version acknowledgement and independent content verification.
V194 retains only a normalized selection of those same immutable slot IDs and the accepted
metadata transition. It does not create a second write journal or duplicate provider receipts.

The SDK keeps the complete write plan selected for each operation.
Reservation, start, verification and recovery must match that plan,
including the deployment, tenant, control table ID, native UUID,
base snapshot, journal fingerprint and storage scope. A successful PUT
first records its exact provider version against the original slot.
If the plan changes, subsequent verification stops. Recovery can read
and verify the acknowledged version under the original plan without
submitting a second PUT.

## Qualified cohort

A nonempty ordinary INSERT/append on a managed Iceberg v2 Parquet table, with uncompressed
bounded SDK metadata and the exact original
catalog deployment, table incarnation, storage scope and current execution/authorization.
The actual SDK JDBC catalog must use the same PostgreSQL database and matching explicit
schema as the journal. SDK V1 tables are provisioned by the SDK, not by the V194 migration.
Different databases, custom catalog implementations, unqualified routing, and SDK connection
overrides do not have this atomic publication path. Other modes remain on their existing
paths and are not qualified by V194.

The original empty table metadata requires a verified original physical slot before this
private bootstrap can admit the first append. An existing legacy metadata pointer or a
HEAD/listing of the current object must not be retroactively declared an original receipt.
Later appends inherit only the accepted parent closure, not latest-key observations.
The verified SDK traversal reparses exact metadata, manifest lists, live manifests and
Parquet content file identities, checks the original declaration and append ancestry,
and seals the bounded selected closure with the existing membership digest. Historical
snapshot metadata and live parent content must be retained; unsupported branches,
statistics files and format/schema changes are outside this private cohort.

## Pre-issued Worker receipt cohort

V156 already retains the immutable physical task issuance before network dispatch, including
its canonical admission seal and retired-history inventory. For the private unpartitioned
single-Parquet-file Java SDK Worker writer, derive one exact object URI and allocation digest
from that same original network task, connector output handle, table incarnation and storage
scope. No separate pre-journal object ledger is introduced. The task-local permit opens once;
the existing PageSink uses the shared bounded spool, provider-neutral single-submission PUT
and exact historical read-back. A cancelled/empty encoder may finish a bounded local footer
but must not submit it or delete a provider object.

The actual terminal metadata is a bounded versioned opaque envelope containing the original
SDK DataFile fragment, canonical task seal, allocation digest, original provider exact version
and content digest. The canonical TaskReport/proto is unchanged; its existing commit metadata
bytes and the existing logical fingerprint cover the envelope byte-for-byte. The old JSON-only
Iceberg fragment reader rejects the distinct non-JSON prefix. A lost ACK cannot be fabricated
from a latest-key observation.

Only the original elected journal fragments can adopt an already-issued output. V196 associates
that immutable V156 event with the one V192 slot, inserting the actual original ACK directly
as ACKNOWLEDGED (never pretending a post-PUT START was a pre-PUT reservation). The independent
coordinator read-back confirms the exact version/content as VERIFIED using the same filesystem
SPI; the V194 proof checks the original marker, full SDK DataFile descriptor and the adopted
slot. A direct candidate publication cannot skip that association. Losing, unreported,
uncertain, empty or cancelled attempts remain in the V156 inventory; this protocol has no
physical deletion authority. The actual durable terminal report for a live issuance must be
FINISHED, and retired issuance evidence is retained for original journal recovery.

## Transaction

1. On the existing journal/authorization/execution transaction, verify the current SDK
   pointer and load the bounded immutable original and parent slots. Unresolved,
   unverified or undrained slots block the operation. Before closure verification the
   existing logical gate seals physical admission; no new SDK writes may enter.
2. Outside database locks, the private coordinator consumes the exact original winning
   fragment bytes from the existing WriteCommitJournal. It rechecks the fingerprint,
   allocation handle and original DataFile descriptors, and requires each original
   winning Parquet file's verified slot before staging SDK metadata with the shared
   append operation and the existing durable commit marker. It uses a one-operation
   deterministic immutable candidate address, so an already verified candidate is
   recovered without reissuing its PUT. An unknown started/acknowledged slot must first
   reconcile through the existing exact physical receipt protocol. The accepted proof
   independently reparses the candidate marker and the exact live descriptor set,
   including full normalized SDK file metrics for the original winners and retained
   parent content, through the shared exact filesystem SPI. The connector owns SDK
   format parsing and provider modules own transport.
3. Reacquire the same authority, reconstruct the retained inputs, and compare-and-set
   the actual SDK `iceberg_tables` pointer using the pinned SDK V1 predicate. The SDK's ordinary
   `TableOperations.commit` writes a new metadata output and uses an independent connection
   pool; invoking that operation and then separately marking the journal would not be atomic.
   The host instead executes its exact pointer CAS on the journal transaction, after the SDK
   has generated and verified the candidate. Store the selected slot references and update
   the existing compact journal receipt in that transaction. The deferred database constraint
   also checks the actual SDK pointer, selected member count and compact receipt at commit.

Rollback leaves the old pointer and no accepted closure. A same-request replay returns the
accepted historical receipt while the original authorized redo is retained, even after later
appends, without moving the head or reading the current object. Stale or unknown proposals
cannot publish. There is no deletion/GC authority in this protocol.

## Verification and remaining limits

The private component regression uses actual pinned Iceberg SDK metadata/Avro/Parquet and
JDBC catalog registration and loading, a real PostgreSQL transaction, and the exact filesystem
SPI, with original real SDK Parquet winning descriptors in the journal, a deliberately failed
journal commit followed by rollback/retry without new slot reservations, missing original
physical receipt rejection, two accepted snapshots, a competing stale original intent and
historical replay. The production SDK/provider path requires
additional end-to-end integration: the ordinary public DDL and distributed writer must
provide the exact original empty-base and data receipts. The V196 private Worker qualification
uses the actual JVM NativeWriteExecutor, Arrow IPC and Iceberg SDK PageSink to produce the original
provider ACK before the logical winning-fragment intent exists, then exercises V156/V196/V192/V194
with a real local PostgreSQL transaction. It does not yet enable production scheduler selection,
Worker catalog resource assembly, concurrent deployments or the actual compiled Native JNI
execution route. All writer clients must share the same authority. Native reads, actual
versioned S3/OSS cloud lifecycle and reclamation
remain independently qualified work. This change does not enable public routing.
