---
title: "Coordinator"
description: "Coordinator configuration keys and JVM system properties"
---

# Coordinator

All coordinator-side configuration keys, as defined by `CoordinatorOptions`
in the `pangrova-config` module. The bundled defaults ship in
`pangrova-config/src/main/resources/coordinator.yml`.

> **Protocol mapping.** The Coordinator exposes an HTTP (REST) interface
> (control plane). For the full protocol mapping, see
> [System Overview §4.6](../architecture/overview.md#46-canonical-protocol-mapping).


## coordinator

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.id` | string | `"coordinator-1"` | Unique identifier for this coordinator instance. Used in HA leader election |
| `coordinator.host` | string | `"0.0.0.0"` | Bind address for the coordinator HTTP server |
| `coordinator.port` | int | `8080` | Listen port for the coordinator HTTP server |
| `coordinator.role` | string | `"COMBINED"` | Deployment role: `QUERY` (serve reads and writes without background maintenance), `MAINTENANCE` (background tasks only), or `COMBINED` (both). An unrecognized deployment role rejects startup. Writes to generated-column tables still require an active durable materialization owner. |
| `coordinator.internal-auth-secret` | string | — | Shared internal control-plane secret, identical to `worker.internal-auth-secret`. The production process rejects absent, blank or fewer than 32 UTF-8 bytes, independently of client authentication. Inject through the YAML `${PANGROVA_INTERNAL_AUTH_SECRET}` placeholder. |
| `coordinator.query-peer-key` | string | — | Enables live query forwarding through shared HTTP ingress. Use a separate signing key of at least 32 UTF-8 bytes shared by query-serving Coordinators with client authentication enabled. |

| `coordinator.admission.state-directory` | string | `"data/coordinator-admission"` | Persistent local directory for the exclusive Coordinator process identity. Required for enrollment and process fencing. |

Give each query-serving Coordinator a separate persistent directory. Keep the
same directory across process restarts. Only a replacement holding its exclusive
filesystem lock can prove that a prior incarnation released ownership. A
different directory creates a different ownership domain. Preserve each
Coordinator's directory when replacing a container, and never clone it into
another running deployment. After a crash, Coordinator-hosted results remain
unavailable and their execution reservations stay held until the same-domain
replacement publishes exit proof and normal recovery verifies physical drain.

### Durable SQL sessions

Query-serving Coordinators install the [SQL session API](../sql-reference/session.md)
with MetaServer session storage. The service requires
`security.enabled=true` and a non-NOOP client
authenticator, `tenant.enabled=true`, a configured `coordinator.query-peer-key`
and an active exclusive `coordinator.admission.state-directory` process owner.
Use the same authority and signed peer key across query-serving
Coordinators, with independent persistent process directories.
The Coordinator obtains catalog permissions and tenant membership from MetaServer.
It does not load a local grant database or an in-memory tenant list.
The Rust service owns session state, tenant reservations and
the acceptance and terminal events of authenticated HTTP queries, with
or without an explicit SQL session.
Catalog REST and dataset requests check the same active Meta membership
without opening a SQL session or reserving a query slot. A conflicting
tenant claim fails the request. Worker placement uses the shared pool.
A tenant name does not select a dedicated pool.

Provision a single active membership for each query and SQL session user
in the signed Meta tenant roster. Query admission and each
`/v1/sql-sessions` request resolve the authenticated principal through
this roster. Generate a new signed roster and scope policy with all
[four tenant limits](../architecture/metadata.md) before deployment.
If the authenticator supplies a `tenant_id` identity attribute, it must
match the selected tenant. The built-in OAuth2 and LDAP authenticators
do not populate this attribute. The lookup uses the Ready Coordinator's
mTLS connection. The dedicated AuthenticationIssuer channel
performs the session operation under the remaining request budget.
Missing Meta credentials or durable admission prerequisites prevent startup.


### Meta mode

Coordinator startup requires an explicit `meta.client.host`, a complete mTLS
identity and the exact initial root route. MetaServer owns registration,
discovery, execution grants and catalog deployment revisions. The server
does not create an internal JDBC pool from the launch configuration.
A missing endpoint or invalid identity stops startup before enrollment.
Before a Coordinator can accept queries, it must have a MetaServer session
authority, Worker discovery and a durable query journal. Query startup uses
these services directly. It does not open a JDBC connection for a health check.

### Dedicated query service without JDBC

For authenticated sessions and catalog discovery, select Meta mode above
and set the following keys on a dedicated Coordinator. These are role
settings only. Configure the mTLS identities, object routes, enrollment,
authenticator, tenant roster and peer key separately.

```yaml
coordinator.role: QUERY
security.enabled: true
tenant.enabled: true
governance.enabled: true
streaming.enabled: false
indexing.enabled: false
embedding.enabled: false
coordinator.ha.ddl-leader-routing: false
```

Coordinator startup rejects `metadata.enabled` and all `metadata.jdbc-*` settings.
Remove those keys from the launch configuration. The `metadata.cache.*` settings
configure connector caches independently of MetaServer. Omit the catalog seed
directory and the `pangrova.coordination.lease.backend` system property. The dedicated
process serves queries under its registered Meta identity and cannot
elect itself as control leader. It resolves tenant membership and catalog
privileges through Meta. `SHOW CATALOGS` requires a published baseline even
for an empty result. Before the Coordinator becomes ready, it opens one
local connector registry and populates it from the verified MetaServer
baseline. Each update reconciles the affected catalog handles and invalidates
their cache entries. Private retained declarations never become serving
handles. Deployment changes cannot authorize a statement. SQL planning,
DDL and table reads still check the session, tenant and current MetaServer
permissions. Qualified maintenance additionally requires the original
deployment revision, authorized Worker roles and a live execution grant.
For managed Lance tables, create the schema with `CREATE SCHEMA catalog.schema`.
An initial table declaration may also create an absent schema if its holder
has both `CREATE_SCHEMA` on the catalog and `CREATE_TABLE` on the schema.
A previously dropped schema requires explicit creation. Each statement binds
the observed namespace generation. Dropping an empty table checks its original
physical identity, schema digest and unchanged initial head together. It
does not delete external files. Published tables require separate retirement
of their retained versions.

For a managed Lance `INSERT`, enroll the Worker process and its certificate
in the Coordinator's private custody roster. The Worker receives the current
catalog revision with secret references. Use separate references for the S3
or OSS access key and secret key. External registration requires its own
release and cannot authorize a managed write. To inspect the original data
files after publication, the original writer needs current `SELECT` and
`INSERT` grants. The operation checks the physical table identity,
head version, commit fingerprint and authorization revision against the
recorded publications. A failed check returns no partial inventory.

An authorized Lance maintenance run reads the exact original data files under
its live table term and execution owner. The maintenance principal needs both
`SELECT` and `ALTER`. Planning occupies its own task window. Only the assigned
Worker can open the original request, and its exit receipt releases the
planning credit without publishing a rewrite. Nonempty plans require a
separately qualified publisher. The Blob qualification reader checks its
authenticated principal and current `SELECT` grant against the accepted original
execution, manifest and table generation before returning the SDK field ID.

For signed managed Iceberg snapshots, see
[data quality](../architecture/data-governance.md#dedicated-meta-query).

An authenticated Meta SQL session can use `ALTER CATALOG` to update
properties on an installed catalog. It requires a current catalog-level
`ALTER_CATALOG` grant or an implying privilege, the dedicated configuration
provider identity and the versioned storage route described below. It cannot
switch the connector or the native format owner. An unconfirmed publication
requires reconciliation against the original transfer before further action.
This path does not create or drop catalogs.

Only enable roles that have a complete MetaServer execution path. A workload
that still needs internal SQL storage cannot be deployed on this configuration.

With `governance.enabled: true`, the default `LOG` lineage provider publishes
events in the `pangrova` namespace. Query history and dataset lineage reads
use the authenticated subject and tenant. An unauthenticated caller receives
HTTP 401. An authenticated caller without active tenant membership receives
HTTP 403. A missing immutable terminal object fails the read with HTTP 503.

### Combined query and maintenance host

Set `coordinator.role` to `COMBINED` to serve queries and run maintenance in
one process. Configure the versioned catalog configuration read route and the
source frame route before enrollment. The process rejects the dedicated
CatalogConfigProvider and SemanticDefinitionProvider write identities.
It acquires a separate maintenance term. Worker task attempts use the Meta
execution route epoch even when DDL leader routing is off. A standalone
`MAINTENANCE` process cannot serve this configuration.

### Scheduled quality checks without JDBC

Use the dedicated query settings above and explicitly set
`coordinator.role: COMBINED`. Leave unrelated background services disabled.
The maintenance term determines scheduling authority. The governance
switch controls the lineage publisher. Supply the following in
addition to the query credentials and journal route.

- Grant the Coordinator read access to the selected versions of the catalog
  configuration objects through `meta.catalog-config-provider.storage.*`.
  Omit both the CatalogConfigProvider and SemanticDefinitionProvider
  client identities. This role rejects either write identity.
- Enroll a separate QualityResultProvider and grant purpose bit `64` on
  `meta.source-frame-provider.storage.*`. The host checks its enrollment
  before starting maintenance. A missing provider or object route blocks
  startup.
- Provide a Ready Worker with a matching Native runtime and a signed
  managed Iceberg snapshot for the rule owner. Discovery alone grants no
  access to the table or its files.

The Ready Coordinator competes for the Meta `maintenance-control` term
after query admission is available. The holder runs scheduled quality
checks and reconciles pending admissions. This mode does not elect a
control leader, open the JDBC governance store, run its outbox or install
a write gate. Use `QUERY` for manual checks without timers. A standalone
`MAINTENANCE` role cannot execute these queries. See
[schedule discovery and outcomes](../architecture/data-governance.md#maintenance-discovery-on-meta).

### Meta enrollment and readiness

Coordinator readiness requires a live Ready lease, an active Worker and at
least one serving catalog in the published Meta roster. The health endpoint
reports `hasCatalogs` as a boolean. Pending updates, suspended catalogs and
archived revisions do not count. The check uses the local projection without
opening a database connection or requesting a remote catalog listing.

On startup the Coordinator validates the configured initial root route, resolves
its own `system/coordinator-registry/v1` scope and uses the dedicated
AuthenticationIssuer and QueryJournalProvider identities to resolve
`system/security-source-publication/v1` and `system/execution-owner/v1`.
Once `Register` is acknowledged, the Coordinator starts lease renewal
before fetching the initial catalog and Worker views. The lease lasts 30
seconds, renewals are scheduled every 10 seconds, and each operation has
a 10-second budget. The Coordinator reads a complete fixed catalog baseline,
verifies its configuration policy, prepares local handles and rechecks the
policy before sending `MarkReady`. Only the original acknowledgement can
publish the read-only deployment projection. Local admission also requires
a live confirmed Ready lease and successful initial discovery under
`system/worker-registry/v1`. An unresolved renewal suspends admission.
A tenant read can wait for the in-flight renewal of its original registration
within both the remaining request budget and the original lease lifetime.
It rechecks readiness before using the observation. An unresolved outcome,
interruption, shutdown or deadline expiry prevents admission. The wait does
not initiate another renewal or tenant read.

A write or terminal journal step for an existing execution can wait for
the original member's in-flight drain or renewal. The wait uses the remaining
request and lease budgets. Only confirmation of the same process in Draining
allows that step to continue during shutdown. New admissions stay closed.

On shutdown, the Coordinator drains and retires its exact member. If the
lease task has already confirmed the original drain, shutdown proceeds to
retirement. Once renewal has stopped, a lost final drain or retirement
acknowledgement can trigger one lookup of the exact operation within its
remaining budget. This never replays the mutation. An unresolved outcome
fails shutdown.

The launcher validates all object routes before opening providers at
startup. If startup fails, it closes the providers it has acquired.
After query and membership processing stop, shutdown closes each distinct
provider once. If a provider fails to close, shutdown reports failure and
retains the process lock. Resolve the cause and call shutdown again on
the same host. A replacement must wait until the lock is released.

Before each launch, retire the old Coordinator or wait for its lease to
expire. A Draining member can still renew its lease. Keep the existing
`coordinator.admission.state-directory` and provision a fresh Coordinator
leaf certificate and private key. The previous certificate is bound to
the previous process.

1. Set `meta.client.coordinator.enrollment-ready-directory` to the canonical
   path of an existing local directory. Deny group and other users write
   access to both this directory and the signal file.
2. Start the Coordinator. It locks its admission directory and publishes
   a fresh process UUID. Read `admissionDomainId`, `incarnationId` and
   `leafSha256` from the `meta_enrollment_wait` event. Check the domain
   against the deployment and verify the lowercase SHA-256 digest of the
   DER-encoded leaf against the intended certificate.
3. Have the Root administrator enroll the Coordinator ID, that incarnation
   and that certificate with the Coordinator role, current registry
   authority epoch and the required scopes for Coordinator membership,
   Worker discovery, source permissions and execution ownership. Confirm
   the committed enrollment before signaling readiness.
4. In the configured directory create an empty regular file named
   `<admission-domain-uuid>.<incarnation-uuid>.<leaf-sha256>.ready`.
   The file and directory must have the same owner.

Run the enrollment command from an administrator host using the Java
server bootstrap classpath. Use a separate `admin.yml` containing the exact
initial root route, endpoint, CA, pin and the Root administrator's own
`meta.client.certificate-chain` and `meta.client.private-key`. Never put
the administrator's key on the process awaiting enrollment. Supply the
administrator's current enrollment revision. The command loads this file
directly without role defaults or environment overrides.

```bash
command=org.pangrova.server.bootstrap.MetaEnrollmentCommand
java -cp "$SERVER_CP" "$command" admin.yml "$ADMIN_REVISION" inspect-role coordinator
java -cp "$SERVER_CP" "$command" admin.yml "$ADMIN_REVISION" enroll coordinator \
  "$OPERATION_UUID" "$DEADLINE" "$REGISTRY_EPOCH" "$LEAF_SHA256" "$COORDINATOR_ID" "$PROCESS_UUID"
```

Use a fresh lowercase operation UUID and a UTC ISO-8601 deadline with at most
microsecond precision, at most ten seconds ahead. Record all arguments before
submission. The command checks the current administrator, checks the four
active scopes and compares the registry authority epoch before submitting.
`inspect-role` reads the registry's current archive role slot with no pending
recovery expected. This diagnostic grants no privileges.

If the response is lost, replace only `enroll` with `resolve-enrollment`.
Keep the original deadline even after expiry. Resolution uses its own bounded
read budget. A missing receipt or unavailable service leaves the outcome
unknown. Never signal readiness or submit a new operation on that basis.
The `meta_enrollment_receipt` log records the operation, revision, leaf and
intent digest. A receipt proves the original commit. The starting process
must still confirm current membership with Meta.

The Coordinator waits up to ten minutes before its first Meta route
request. A marker for a previous launch cannot release it. An invalid
signal for this launch, interruption, timeout or a change of the selected
client certificate stops startup. The marker only synchronizes startup.
MetaServer checks the actual channel identity and Root enrollment.

The enrollment read also selects the current member for the Coordinator ID.
An explicit
`member_absent` permits registration without a predecessor. Otherwise the
client supplies the exact previous process fence, including after the
previous member expires or retires. MetaServer verifies the member and
its lease again when applying the registration.

An incomplete lookup, a matching process incarnation or a competing
registration that changes the selected fence fails startup. The client
never retries with a different fence. Registration, baseline, readiness
or route failures never fall back to PostgreSQL registration. Replacing
a member does not confirm the previous process has stopped its work.

A PostgreSQL catalog seed directory is refused in Meta mode. When the verified
baseline contains catalogs, the operator must configure the exact versioned
catalog config provider route under `meta.catalog-config-provider.storage.*`;
a missing or unsupported provider fails startup before `MarkReady`.

Creating immutable Semantic View definitions requires a separately enrolled
`SemanticDefinitionProvider` (role 9) on a dedicated Meta QUERY host with
the MetaServer deployment settings. Set both
`meta.client.semantic-definition-provider.certificate-chain` and
`meta.client.semantic-definition-provider.private-key`. The key pair must
differ from the Coordinator, Worker, AuthenticationIssuer, QueryJournalProvider
and CatalogConfigProvider identities. The host verifies the provider leaf,
enrollment and selected source route before startup completes.

Configure the versioned `meta.source-frame-provider.storage.*` route and
authorize the semantic definition purpose in its source policy (mask `31`).
Mask `15` covers only the four original frame purposes. Immutable definitions
use the `semantic/definitions/` prefix on this route. A status listing reads
only Meta. Reading a definition for publication requires the exact stored
provider version and a matching content digest. A missing route, mismatched
namespace or missing original version blocks the operation.

For immutable quality results, enroll a dedicated
`QualityResultProvider` (role 10). Configure the certificate chain and
private key together on an explicitly selected Meta `QUERY` or `COMBINED` host with
the MetaServer deployment settings and an explicit versioned
`meta.source-frame-provider.storage.*` route. Use a separate identity from
the other clients and providers, including the SemanticDefinitionProvider.
Grant the quality result purpose (bit `64`) on that route. This identity
can transfer result objects. It grants no table access or permission to
run a scheduled query.

Catalog configuration writes require a separately enrolled
`CatalogConfigProvider` (role 7). Configure this write identity only on
the dedicated Meta QUERY host with the MetaServer deployment settings. Set both
`meta.client.catalog-config-provider.certificate-chain` and
`meta.client.catalog-config-provider.private-key` together with the explicit
`meta.catalog-config-provider.storage.*` route. Use a distinct key pair from
the Coordinator, Worker, AuthenticationIssuer and QueryJournalProvider.
The provider shares the selected Meta endpoint, CA and server certificate pin.
Startup verifies its actual client certificate, source route and current Root
enrollment. A partial identity, a different route or an unverified role stops startup.
A storage route alone supports descriptor reads. Omitting the provider identity
leaves catalog configuration writes disabled.

The Coordinator polls the catalog invalidation journal independently of
lease renewal, with a one-second delay between polls. An empty interval
leaves the cursor unchanged. A nonempty interval must be contiguous and the
updated projection must fit the configured record bound. An unverifiable
read suspends admission. A subsequent valid observation is required to
resume. A resynchronization request or a superseded installation requires
a fresh baseline. If a membership mutation has an unknown outcome, the
Coordinator resolves its original receipt before attempting another change.


In explicit Meta mode, SQL metadata visibility (`SHOW CATALOGS`, `SHOW SCHEMAS`,
`SHOW TABLES` and `DESCRIBE CATALOG`) reads the typed
`SourceAuthorityService.ReadSourceCatalogAcl` observation on the same selected
mTLS channel using the authenticated SQL session tenant and principal. The
server returns the exact committed active tenant membership, direct roles,
complete role grants, authorization revision and tenant-filtered serving catalog
roster for the enrolled Coordinator actor; missing or inactive tenant/membership,
absent role grants, a stale expected authorization revision, a foreign tenant
scope, an inactive actor or an unavailable authority is denied rather than
defaulted to empty or allowed. The Coordinator applies the original privilege
hierarchy and wildcard coverage rules from that snapshot and verifies every
visible catalog still matches the installed read-only catalog baseline
projection. These metadata reads never consult PostgreSQL grants and never fall
back to local catalog names when the Meta authority is unavailable.
`DESCRIBE TABLE` and table-control listings also enforce the Meta
visibility decision; their existing configured policy authority still evaluates
row/column policy and other SQL objects. DML, row filters, column masks and REST
catalog DDL retain their existing configured authority until their separate Meta
cutover.

For a serving Iceberg catalog whose verified Meta baseline descriptor records
internal Meta native ownership and whose configuration selects `type=meta`, the
Coordinator binds the managed table-catalog authority on the same selected mTLS
channel for namespace/table bindings and current metadata-location
compare-and-set operations. The typed mutating command carries the expected
namespace revision or table UUID/head revision/current metadata location and
returns an exact operation receipt; unknown acknowledgements are reconciled by
the original operation id, without a cache, retry that reissues the mutation, or
PostgreSQL `iceberg_tables` lookup. External Iceberg JDBC/REST/Hadoop catalogs
keep their existing catalog authority. Baseline materialization rejects a
management-owner/config-type mismatch. If either `type` or `catalog-type`
selects `meta`, both settings must agree when present. Combining `meta`
with a custom `catalog-impl` is rejected.

Managed Iceberg DDL uses the current tenant scope and namespace-wide grants.
Creating a schema requires catalog-wide `CREATE_SCHEMA` and a target name
within the tenant's allowed schemas. Renaming a table stays in the same
catalog and requires `RENAME_TABLE` on both namespaces and `CREATE_TABLE`
on the destination. Meta checks the current grants again at apply time.
An exact table-name grant cannot authorize a replacement with a different
UUID. Both direct namespace reads and listings enforce tenant scope.

On the dedicated QUERY endpoint, `SHOW SCHEMAS` selects the requested
catalog and calls `ReadManagedIcebergCatalog` with the authorization revision
from that selection. Meta checks the revision and filters the namespace
records in one consistent view. The response contains only authorized
names. The internal materialization schema and namespace properties stay
out of the response. The Coordinator verifies the catalog incarnation,
deployment revision and observation expiry before returning rows. The
current limit is 1,024 namespace records per catalog before filtering.
Exceeding the scan or response budget fails the request without returning
a partial list.

`SHOW TABLES` on the same endpoint uses the selected catalog and schema
with the same authorization and deployment checks. Meta verifies the
namespace, current table bindings and their identity indexes in one read
view. The response carries the authorized names, parent namespace and
authorization revision. It omits physical locations, UUIDs, current
heads and reserved materialization names. The limit is 1,024 scanned
tables per namespace. Exceeding a read budget fails the entire listing.

Worker discovery in Meta mode starts with a complete `ListWorkers` at one
revision. The Coordinator follows the returned cursor with `WatchWorkers`
and publishes each complete update to `WorkerManager`. A fresh observation
with no changes can extend the view lifetime. It cannot renew a Worker lease.
Only Workers with a live Ready lease, matching shuffle deployment and an
unfenced transport become active. An expired view requires a fresh List.
A failed Watch or invalid cursor clears the active roster until the next
scheduled refresh obtains a complete List. For each
active Ready Worker the Coordinator also reads the current bounded soft
telemetry sample from Meta through the same selected channel and validates the
exact identity, fence, static record digest, current lease, live read cut,
sample bounds and freshness before populating the Worker's pressure, CPU,
in-flight, available-memory and cache summary. Absence, expiry, a stale or
foreign observation, or an unavailable telemetry read keeps the fail-closed
empty sample; the Coordinator retains no local soft sample cache or per-sample
history. The Coordinator exposes no HTTP Worker registration, refresh,
heartbeat or withdrawal routes.

Meta mode requires a durable `coordinator.admission.state-directory` and the
operator-provisioned enrolled Coordinator identity and catalog baseline on the
selected MetaServer. A metadata database alone cannot serve durable SQL sessions.
The Coordinator installs `MetaSqlSessionStore` as the sole SQL session authority
for `/v1/sql-sessions` and requires authenticated tenancy, an active tenant
membership in Meta, durable statement ownership and a durable query journal
owner. Explicit Meta mode also always requires the dedicated AuthenticationIssuer
TLS channel (`meta.client.authentication-issuer.certificate-chain` and
`meta.client.authentication-issuer.private-key`), the dedicated
QueryJournalProvider TLS channel
(`meta.client.query-journal-provider.certificate-chain` and
`meta.client.query-journal-provider.private-key`), and the exact versioned
immutable object route under `meta.query-journal-provider.storage.*`. Missing,
partial or malformed values for these required Meta mode settings fail startup;
the endpoint is never silently disabled or backed by PostgreSQL.

For a tenant-limited query the Coordinator first requests a new execution
grant with the resolved tenant and its concurrency ceiling. The selected
tenant must be active. Meta applies the lower of the requested limit and
the signed concurrency limit. The MetaServer refuses a new tenant grant
when any signed limit is zero, including the queue, daily query count
or daily scan limit. The Coordinator checks local concurrency and queue
occupancy before requesting a slot. These limits leave exact receipt
replay and SQL session management available to an active member. Positive daily limits do not provide
daily usage accounting. The queue check covers this Coordinator only.
An owner losing its lease does not release a slot. The original grant or
its fenced successor must retire after the work has drained.

An ordinary HTTP submission needs a proof from the configured authentication
manager. The Coordinator binds it to the parsed query ID, principal and
request fingerprint and then to the resolved tenant. An accepted retry
keeps the original query ID. An explicit key can retrieve that acceptance
when the tenant is already at capacity. A request admitted without a
session cannot be used for a session assignment.

For both foreground origins the Coordinator commits an
`OriginalQueryAdmission` through the dedicated AuthenticationIssuer channel and
then drives the original `QueryJournalService` reserve/START/ACK/VERIFY/commit
sequence. The Coordinator channel handles reserve and commit. The
AuthenticationIssuer channel reads retained acceptance. The dedicated
QueryJournalProvider channel handles START, ACK and VERIFY. The Coordinator
process uploads and reads immutable events through the
configured versioned object route. Terminal events use the same sequence
with a distinct event identifier. The local query state retains the
redacted admission and the exact terminal fact for cleanup. Meta is the
only durable journal for these two events.

For ordinary authenticated requests with an explicit idempotency key,
the Coordinator checks the original tenant-bound receipt before reserving
another execution anchor. A replay must match the principal, key digest
and scoped request fingerprint. Membership must remain current through
receipt delivery. A lookup miss proceeds through normal admission and
the final journal check, so concurrent submissions cannot both publish
the same request. An unavailable authority cannot establish a miss.

When a different Coordinator receives a retry, it requests the original
process's HTTP address from MetaServer. One registry read must confirm
both Ready leases and match the original incarnation, certificate digest
and enrollment revision. A changed credential or an expired lease prevents
redirection. The ingress cannot substitute its own HTTP address or submit
the statement again.

Coordinators that serve receipt recovery must share the same query peer
signing key and have access to the original versioned journal route. Retain
both immutable object versions throughout the receipt window. Rotation that
invalidates an outstanding ticket prevents recovery with that ticket. The
Coordinator stores a digest of the route ticket and omits stack traces and
Flight endpoints from the terminal frame. A missing or damaged version
prevents recovery even if the recorded state is still available.

For a selected SET, the Coordinator derives the assignment commitment from
the original statement. Execution reads the original admission with the current issuer and
checks its query identity, deadline and commitment. It never freezes that
query a second time. An acceptance replay identifies the previously
accepted query and does not authorize another execution.

The upload has only the time remaining on the original START grant. Once
the provider returns an exact version, the Coordinator records that version
with ACK before attempting a readback. If local admission closes during
the upload, ACK can preserve the known version but grants no permission
to perform more I/O. Verification requires a fresh live-owner observation
of the acknowledged revision, original START, version and provider policy.
A readback failure leaves the acknowledged version available for recovery.
Replaying the receipt does not authorize a second upload.

`SET` through
`MetaSqlSessionStore` requires the same original query execution anchor,
Coordinator enrollment/Ready lease, `FreezeQuery` admission, accepted query
journal record bound to its idempotency index and the qualified journal provider
policy. A missing prerequisite prevents the operation. An explicit
idempotency-key retry can recover the original acceptance after the session
head advances or the live projection is lost. The current process must
still prove the original Coordinator identity, incarnation, certificate,
enrollment revision and Ready lease. A different process cannot supply
its own address for that receipt. A changed SQL statement or session
scope conflicts with the original request.

In Meta mode, a local statement such as `SET` uses the Meta execution
anchor for its one-time reservation. For both ordinary SQL and session
SQL, waiting for a bulk takeover consumes the original admission window.
A longer execution lease cannot extend that window. The Coordinator records physical exit
only after local work and result resources have drained. A terminal event
alone cannot release a live reservation. Lease expiry alone cannot confirm
physical exit. If one reservation or exit has an unknown outcome, the
Coordinator continues renewing its other live queries. It reconciles the
original operation before attempting cleanup. At an unchanged grant version,
an expired lease and a missing receipt still require an acknowledged
membership heartbeat covering the original deadline. Keep membership
renewals running during drain. A lost acquisition or takeover reply can
delay other renewals until the original receipt is recovered or the
server proves absence after the deadline. Check the membership heartbeat
and receipt archive availability before retrying cleanup. When a takeover
committed but never reached its caller, the Coordinator verifies it across
renewals before yielding the lease. Recovery still has to verify the
predecessor's work and tenant charge.

A failed terminal publication allows drained work to record its exit,
but the tenant slot remains charged
until the terminal event and retirement are confirmed. A process that
dies before confirming exit leaves the slot occupied.

If cancellation wins while the reservation is in flight, the Coordinator
does not start the local operation when the reply arrives. If work has
already started, cleanup waits for the operation to finish, including a
failure during asynchronous execution.

New admissions and retained submissions require Ready. After a confirmed
transition to Draining, the same enrolled Coordinator may finish an accepted
query's terminal event while its hard lease and original grant remain live.
An unconfirmed drain or a lost enrollment prevents new provider I/O.

Cleanup uses the exact terminal event and the original grant. Once all
local work has drained, a failed release keeps that drain result. The
next release attempt skips cancellation and connector cleanup. The query
reports `drained=true` only after durable retirement is confirmed. Local
cancellation before RPC dispatch leaves the reservation available for the
next cleanup attempt. After dispatch, cleanup can only confirm the
retained terminal pair without repeating the upload. A pending or unconfirmed terminal
event holds its slot. A lost process with unfinished work still requires
recovery. A quality check borrows its parent grant for one fenced child
read at a time. The parent cannot retire while that child still holds its slot.

Meta Worker task dispatch uses the production original SourceAuthority task
selection registrar on the same selected mTLS channel. Before any HTTP task
submission, the Coordinator validates the canonical task-admission seal, exact
Worker execution identity, current process owner fence, execution-route control
epoch, exact retained issued task request, and deadline. For an original eager
INSERT write task it resolves the admitted unissued write binding, exact eager
INSERT authorization receipt and complete issued partition roster from the
Coordinator write/task trackers, and requires the exact versioned source frame
provider route under `meta.source-frame-provider.storage.*` (provider, scope,
and key prefix must match the signed source qualification frame provider
policy, and the route must support reserved writes plus exact versioned reads).
It uploads the unissued write binding (`logical`) and canonical task request
(`request`) as immutable frames to deterministic keys on that route and submits
them, with the exact canonical request/seal bytes, through
`SourceAuthorityService.RegisterOriginalSourceTask` on the selected channel.
MetaServer independently verifies the canonical bytes, current source head,
catalog, ACL, admission, subject, execution anchor, Worker qualification and
frame provider policy, then persists the original task plan, logical/request
frames, issued partition and task records through the original SourceAuthority
task command. An exact duplicate returns the original receipt without mutation
only after rechecking the current owner, Worker and intent. This applies to both
hot and archived receipts. Conflicting records, stale or mismatched owner/Worker/control epoch,
unavailable/denied responses, missing provider route, read/other write shapes
and failed frame readback all fail closed before dispatch. No legacy path,
synthetic record or fallback provider is used.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `meta.client.host` | string | — | Required MetaServer dial address |
| `meta.client.port` | int | — | Selected Meta TLS port |
| `meta.client.tls-server-name` | string | — | Required TLS authority for certificate verification and SNI. For example, dial `10.0.0.8` with the certificate name `meta.example.org`. Set it explicitly even when it matches the dial address. The CA and leaf pin are also required. |
| `meta.client.cluster-incarnation` | hex | — | Exact opaque cluster incarnation |
| `meta.client.group-id` | hex | — | Exact selected physical group |
| `meta.client.scope-id` | hex | — | Exact current root scope, `system/root-directory/v1` encoded as bytes |
| `meta.client.owner-epoch` | decimal | — | Exact nonzero route owner epoch |
| `meta.client.directory-revision` | decimal | — | Exact nonzero route directory revision |
| `meta.client.authority-epoch` | decimal | — | Exact nonzero scope authority epoch |
| `meta.client.root-ca` | path | — | Operator PEM CA |
| `meta.client.coordinator.enrollment-ready-directory` | path | — | Required local directory for per-process enrollment signals in Meta mode |
| `meta.client.certificate-chain` | path | — | Enrolled Coordinator service PEM leaf and chain |
| `meta.client.private-key` | path | — | Enrolled Coordinator service PEM private key |
| `meta.client.peer-certificate-sha256` | hex | — | Pinned Meta server leaf SHA-256 |
| `meta.client.authentication-issuer.certificate-chain` | path | — | Enrolled AuthenticationIssuer service PEM leaf and chain on the selected Meta endpoint; required in Meta mode for SQL session admission |
| `meta.client.authentication-issuer.private-key` | path | — | Enrolled AuthenticationIssuer PEM private key; required in Meta mode for SQL session admission |
| `meta.client.query-journal-provider.certificate-chain` | path | — | Enrolled QueryJournalProvider service PEM leaf and chain on the selected Meta endpoint; required in Meta mode for accepted query assignments |
| `meta.client.query-journal-provider.private-key` | path | — | Enrolled QueryJournalProvider PEM private key; required in Meta mode for accepted query assignments |
| `meta.client.semantic-definition-provider.certificate-chain` | path | — | Dedicated SemanticDefinitionProvider PEM leaf and chain for immutable definition creation |
| `meta.client.semantic-definition-provider.private-key` | path | — | Dedicated SemanticDefinitionProvider PEM private key required with its certificate chain |
| `meta.client.quality-result-provider.certificate-chain` | path | — | Dedicated QualityResultProvider PEM leaf and chain for immutable quality results |
| `meta.client.quality-result-provider.private-key` | path | — | Dedicated QualityResultProvider PEM private key required with its certificate chain |
| `meta.client.catalog-config-provider.certificate-chain` | path | — | Optional dedicated CatalogConfigProvider PEM leaf and chain for catalog configuration writes |
| `meta.client.catalog-config-provider.private-key` | path | — | Dedicated CatalogConfigProvider PEM private key required with its certificate chain |
| `meta.query-journal-provider.storage.*` | — | Exact versioned S3/OSS route (provider, credentials, HTTPS endpoint, region, root URI, scope name, path style, SSE, S3 expected owner) used with the dedicated QueryJournalProvider channel and configured accessor to store and verify immutable accepted query journal events; required in Meta mode |
| `meta.catalog-config-provider.storage.*` | — | Exact versioned S3/OSS route (provider, credentials, HTTPS endpoint, region, root URI, scope name, path style, SSE, S3 expected owner) used to materialize verified catalog descriptors |
| `meta.source-frame-provider.storage.*` | — | Exact versioned S3/OSS route (provider, credentials, HTTPS endpoint, region, root URI, scope name, path style, SSE, S3 expected owner) used to upload immutable original SourceAuthority logical/request task frames; required before original task dispatch |


## Exact Stage imports

The Coordinator keeps exact managed FILE preparation private by default.
To enable the existing [Stage import lifecycle](../getting-started/catalogs/volumes-stages-files.md#stage-import-source-selection)
on the signed deployment, set the Coordinator JVM option
`-Dpangrova.stage-import.exact-client-enabled=true`. Supply the trust key,
release bundle and enrollment settings through
`--exact-stage-coordinator-trust-key`, `--exact-stage-coordinator-release`
and `--exact-stage-coordinator-settings`. The bundle must independently
qualify preparation, frozen reads and Native publication on the same
artifacts. The Worker identity and the destination are bound to that release.

Startup rejects client enablement without the qualified writer. Leave
`pangrova.stage-import.managed-backend-sha256` unset on this deployment.
That property selects the separate governed import runtime.
Clients use their own tenant and table permissions. Enabling imports never
grants raw object access or physical reclamation.

## Signed Dataset deployment

To serve physical pages for a qualified S3 snapshot with multiple sources,
the deployment owner supplies two separate arguments to the installed
Coordinator process. Leave both out to start without Dataset release grants.

```text
--dataset-trust-key /etc/pangrova/acceptance.der --dataset-release /etc/pangrova/datasets.json
```

The first file is the independently provisioned Ed25519 public key in X.509
SubjectPublicKeyInfo DER format. Keep the key under operator control, separate
from the acceptance report. Use absolute paths. Neither SQL nor ordinary
configuration can choose a key. The key and deployment files are each limited
to 128 KiB.

The second file is an operator-provisioned JSON object. Use the following
fields and preserve the exact values from the installation and acceptance.

| Field | Value |
|---|---|
| `version` | Integer `1` |
| `release` | Object with strings `sourceCommit`, `releaseTag`, `classifier`, `ciRunId` and `ciRunAttempt` |
| `workerArtifact` | Absolute path to the installed Worker role JAR |
| `nativeLibrary` | Absolute path to the installed JNI library |
| `registeredWorkerInventory` | Absolute path to the serialized capability inventory observed at Worker registration |
| `proofs` | One entry per accepted role, with `acceptance`, `signature` and `report` |

Each proof includes the absolute path to its independent report and the
Base64 detached Ed25519 signature of `TrustedReleaseEvidence.Acceptance.canonicalPayload()`.
The acceptance object contains `role`, `release`, `artifacts`, `acceptanceName`,
`acceptanceSha256` and `cohorts`. Supply SHA-256 hex digests in `artifacts` for
`coordinatorSha256`, `workerSha256`, `nativeSha256` and `inventorySha256`.
The Coordinator hashes its own running JAR and verifies the other installed
files and report before opening services. Missing, duplicate, mismatched or
invalid grants fail startup.

`DATASET_PHYSICAL_VECTOR` applies to exact source sets such as `ICEBERG:LANCE`
or `LANCE:PAIMON`. Write format names in sorted order separated by a colon.
The published version must still have retained sources, a matching live Worker
and current read authorization. Terminal export, compute export and public
materialized reads require separate `DATASET_TERMINAL_EXPORT`,
`DATASET_COMPUTE_EXPORT` and `DATASET_PUBLIC_MATERIALIZED` evidence.
A physical grant never permits an unqualified export.

`DATASET_PHYSICAL_SINGLETON` separately qualifies published, retained one-source
snapshot reads on S3. Each accepted cohort is one format token: `ICEBERG`,
`PAIMON`, or `LANCE`. A vector proof, even for a single format, is not a
singleton proof. With a matching live Native inventory and current read
authorization, a description can advertise the page contract without creating
a read lease or a physical manifest. Member discovery seals the plan; page
open rechecks the original snapshot, exact manifest and selected Worker.
This role does not qualify any OSS source, export, or private Dataset read.

Public retained Lance Blob windows additionally require
`DATASET_PUBLIC_LANCE_S3_BLOB_READ` with cohort `LANCE`. Install a distinct
acceptance report for the same Coordinator artifact and Native inventory as the
Lance singleton grant. The selected Worker must match that inventory and stay
the same incarnation for manifest lookup and byte reads. Neither grant opens
the private OSS qualification or adds permissions to the Dataset.

Use `DATASET_SINGLETON_TERMINAL_EXPORT` to admit a single retained S3 input
to an ordered materialized Dataset export. Supply separate signed evidence
for each supported source format and match the running Coordinator, Worker,
Native library and registered inventory. The original source hold and exact
object receipts are rechecked at dispatch. This proof grants neither shuffle
execution nor multi-source or public physical reads. For large outputs,
configure the [verified multipart receipt channel](security.md#verified-multipart-training-exports)
and enroll the original Worker before publication.

An independently accepted `LANCE_OSS_SELECTED_PARTITION_READ` proof can be
loaded into the private selected-partition route. Its cohort is
`LANCE:OSS:SELECTED_PARTITION_V1:<exact cohort SHA-256>`. Use the cohort
recorded in the independent acceptance report. It binds the original catalog,
table generation and storage scope to the accepted Worker identity.
It does not enable public Dataset serving or qualify a Worker. A matching
independently qualified live Worker and the original retained read authorization
are still required.

`PAIMON_OSS_LOGICAL_READ` is a separate private role for exact Paimon 2.1.1
fixed-primary-key OSS input. Use the `PAIMON211:OSS:FIXED_PK_LOGICAL_V1:`
cohort from its independent acceptance report. The original read scope and
a matching qualified Worker are required. Neither this role nor the Lance OSS
role enables public Dataset serving.

The independent `PAIMON_SNAPSHOT_HISTORY` role uses between 1 and 32
signed cohorts from the acceptance report. The digest binds the catalog
deployment, tenant, original S3 root, relation, Worker ID and admission domain.

- `PAIMON211:S3:ACCEPTED_HISTORY_V2:<lowercase SHA-256>` names a metadata
  relation such as `$snapshots`.
- `PAIMON211:S3:LOOKUP_MOR_READ_V1:<lowercase SHA-256>` names the base table
  for [LOOKUP row reads](../getting-started/connectors/paimon.md#reading-an-accepted-lookup-snapshot-on-s3).

Each purpose uses a separate digest. A metadata or compaction proof cannot
authorize a LOOKUP row read. The Coordinator and Worker verify the Native
inventory and current Worker identity. An OSS read proof cannot qualify
either S3 route. Storage and table permissions remain necessary.

For a sealed managed Lance Blob on OSS, supply a separate
`OSS_RETAINED_BLOB_READ` proof with exactly one cohort
`LANCE:OSS:RETAINED_BLOB_V1:<worker.id>`. Use the exact identifier of the
[Worker](worker.md) provisioned with that proof. Enable authenticated tenants,
durable metadata, internal authentication and the
[private receipt channel](security.md#private-native-file-receipts).
The peer roster must contain exactly one certificate enrollment for that ID.
The Coordinator will only send a read to the enrolled admission domain and
process incarnation with the verified inventory. Refresh the roster when
replacing that process. A missing or ambiguous enrollment prevents startup.

This role permits routing [current-version Blob reads](../getting-started/connectors/lance.md#reading-a-sealed-oss-publication)
after checking the caller and publication. It grants no writes, general OSS
scans or public Dataset exports.

For a [format-owned B-tree](../getting-started/connectors/lance.md#publishing-a-format-owned-b-tree)
on versioned S3 or OSS, provision both accepted publication roles in the same signed
manifest. Each proof must cover the same release, role artifacts and inventory.

| Role | Exact signed cohort |
|---|---|
| `OFFICIAL_SCALAR_INDEX_BUILD` | `LANCE15:S3:STABLE_ID:BTREE:<producer worker.id>` |
| `OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE` | `LANCE15:S3:STABLE_ID:BTREE:<observer worker.id>` |
| `OFFICIAL_SCALAR_INDEX_BUILD` on OSS | `LANCE15:OSS:STABLE_ID:BTREE:<producer worker.id>` |
| `OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE` on OSS | `LANCE15:OSS:STABLE_ID:BTREE:<observer worker.id>` |

Choose one pair matching the original table provider. Both Workers must
name the same provider in their signed cohorts. The OSS pair covers one
reserved segment on an ordinary table. Keep the original object versions
and the catalog's encryption settings available to both Workers.

Enable the authenticated query service, durable catalog and private receipt
channel described above. Enroll two distinct processes in the peer roster.
A partial pair or reused ID is rejected. The operation checks both live
registrations and their Native inventories before issuing the build.
Publication and selected reads are separately authorized. For exact BIGINT
equality reads, sign `OFFICIAL_SCALAR_INDEX_SELECTED_READ` with the matching
provider cohort and enroll that reader in the authenticated peer roster.

| Provider | Single-segment reader cohort |
|---|---|
| S3 | `LANCE15:S3:STABLE_ID:BTREE:EQUALITY:<reader worker.id>` |
| OSS | `LANCE15:OSS:STABLE_ID:BTREE:EQUALITY:<reader worker.id>` |

The OSS reader requires the original versioned objects and the catalog's
encryption settings. A reader can be deployed
without either publication role. Selection requires the original observed
publication, matching field, live Worker incarnation and signed inventory.
The Coordinator pins that exact publication until the query drains.

The original publication cohort above builds one segment. Lance 15 owns the
physical UUID for fragment-scoped BTree builds, so the Coordinator does not
issue new builds under the historical `BTREE_TWO` preassigned-UUID profile.
Previously joined commands retain their recorded identity and require the
matching signed pair for recovery. Historical two-segment BIGINT equality
reads retain a separate `LANCE15:S3:STABLE_ID:BTREE:EQUALITY_TWO:<reader worker.id>`
qualification and require an accepted observation covering both segments.
These profiles do not enable a wider
multi-segment, incremental index or cross-format deployment.

For [format-owned search indexes](../getting-started/connectors/lance.md#publishing-format-owned-search-indexes),
sign `OFFICIAL_INDEX_BUILD` and `OFFICIAL_INDEX_INDEPENDENT_OBSERVE` for
distinct Workers in the same release and authenticated roster. Use the
same set of profiles for each role. Append the respective Worker ID as shown.

- `LANCE15:S3:STABLE_ID:UTF8_BM25:SIMPLE_ENGLISH_15:<worker.id>`
- `LANCE15:S3:STABLE_ID:IVF_FLAT_L2:F32:4:<worker.id>`

The final number before the Worker ID is the exact FLOAT vector width.
Use canonical decimal digits from 1 to 4096, without leading zeros.
Enroll only widths independently verified on that release. The example
above authorizes four components.

The roles require matching Native inventories. A Worker restart requires
fresh enrollment before a new publication. To authorize
[ranked reads](../getting-started/connectors/lance.md#reading-a-ranked-index),
sign `OFFICIAL_INDEX_SELECTED_READ` separately with the exact profile and
reader ID. The Coordinator checks the live registered process and holds
the publication until query tasks have drained.

## CDC checkpoint ordering

Use the Meta stream incarnation and committed execution ID to identify a
batch. The accepted source publication and the partition checkpoint must
advance in one conditional write. A conflict leaves the original offset
unchanged. Replaying the same command must preserve the original receipt.
Neither wall-clock time nor offsets in different Kafka partitions establish
the latest commit.

[Retained event reads](../sql-reference/streaming.md#read-the-latest-committed-event-batch)
require the signed history role, authenticated tenancy, protected source
objects and the original journal and Dataset services. If these services
are absent, the Coordinator rejects the role at startup. A history-only
Worker cannot stage files or acknowledge ordinary writes. The private
listener checks the live registered certificate, original task seal and
snapshot lease for each proof.

The initialization object's key, version, size and digest must match
the accepted manifest. The Worker must return that
exact transaction in its physical inventory. A newer version at the same
key cannot replace it. Keep the original transaction under the same
retention policy as the manifest and the event data.

The same receipt binds the original base membership, predecessor commit,
stage count, matched rows and staged Arrow bytes. The first data commit
for a stream generation and base has no predecessor. A control-only
commit advances the source position without adding merge inputs. Range
materialization checks every later data commit against its predecessor.
An explicit interval may start partway through the chain. These fields
identify the inputs to a base merge. They do not indicate that the merge
has run or permit deletion of retained objects.

## Authoritative Iceberg writes

To enable original Iceberg SDK writes on a serving JDBC catalog, configure
`--iceberg-write-trust-key`, `--iceberg-write-release` and
`--iceberg-write-drafts` on the Coordinator and each participating Worker.
Use absolute paths and an existing writable draft directory dedicated to
each process and format. Allow 1 GiB per task for the draft spool.
The Coordinator processes manifests serially within each original SDK
commit. An overwrite can replace files from multiple prior appends
without reserving a second full spool for the same commit. Retained scans
and Worker compaction also process manifests on the calling thread to
stay within the granted read streams. The
deployment requires isolated connectors, durable metadata, authenticated
tenancy, HA and registered file custody over mTLS.

Sign only the `ICEBERG_ORIGINAL_SDK_WRITE` role in this release. Supply
1–32 scopes from `OriginalSdkWriteQualification.cohort` using the Iceberg
catalog name, incarnation, revision, configuration fingerprint and tenant.
Reissue the evidence when a scope changes. A Paimon proof cannot authorize
Iceberg writes. Each task also requires its own durable admission. This
role leaves CDC disabled. Missing all role arguments leaves the writer
disabled. Partial arguments prevent startup.

The original writer accepts unpartitioned Iceberg v2 Parquet tables.
Before publication the Coordinator reconstructs the issued task allocation
for each append or whole-table overwrite. A different table, base snapshot,
tenant, operation or object allocation invalidates the selected receipt.
An empty append must carry the exact issued empty receipt. Each writer
reserves 68 MiB of the admitted task memory for the SDK metadata decoder
and four read windows. The remaining budget must cover the Native writer
and the serialized output queue.

A query that selected the empty table before its first append keeps that
empty view only while the original CREATE reservation and table identity
are retained. New reads select the published snapshot. The retained empty
view cannot be used as the current parent of another append.

## Authoritative Paimon writes

To enable issued SDK writes on an active Paimon serving catalog with
`type=meta`, provision the Coordinator and each participating Worker
with separate absolute path arguments `--paimon-write-trust-key`,
`--paimon-write-release` and `--paimon-write-drafts`. The directory must already
exist, be writable and belong to that process. Provision authenticated tenancy,
durable metadata, HA, isolated connectors and the registered file custody mTLS
roster before startup. A partial deployment fails startup. Omitting all three
arguments leaves this role disabled.

The release must contain only the independently signed
`PAIMON_ORIGINAL_SDK_WRITE` proof. Its 1–32 scopes use
`OriginalSdkWriteQualification.cohort` over the exact catalog name,
incarnation, revision, configuration fingerprint and tenant. Issue fresh
evidence after changing any of those values. Both processes verify their
artifacts. Each SQL write still needs authorization and the original query's
durable task admission. For `INSERT`, `DELETE` and `MERGE`, the Coordinator
reopens the selected task's original output allocation before accepting its
receipt. It rejects mismatched table, mode, tenant, slot or attempt identities.
For matched-row `DELETE` and ordered-action `MERGE`, the read stages open
the selected file revisions under their own Worker leases. The single write
task consumes the gathered rows through exchange inputs. It does not open
those source files under the output allocation.
Compaction and snapshot history require separate roles.

## External Iceberg reads on OSS

The connector API defines the inventory format in `ExternalIcebergReadClosure`.
The Coordinator checks the signed inventory against the authorized registration,
including the deployment, tenant, table, snapshot and storage scope. Encoding
an inventory alone grants no access to its objects.

For a registered Iceberg v2 Parquet snapshot with mixed position and equality
deletes, configure all three release proofs before issuing a SQL `SELECT`.

* The Coordinator uses `--external-metadata-trust-key`, `--external-metadata-release`,
  `--external-metadata-observation-budget` and `--external-iceberg-inventory-directory`
  for registration. Keep the signed object inventory in a protected directory.
* Supply `--external-iceberg-planning-release` under the same trust key. The
  `ICEBERG_V161_OSS_READ_PLANNING` proof binds the registration digest and isolated
  planner to separate declaration and planning byte limits. The footer limit
  counts against the planning limit.
* Install matching `ICEBERG_RETAINED_MIXED_READ` evidence for the external
  registration and Worker identity using `--dataset-release` and
  `--dataset-trust-key` on both roles. The Worker also checks
  `--dataset-coordinator-artifact` against the signed release.

Use authenticated tenancy and the internal mutual TLS file control listener.
The Worker confirms the original task seal with the Coordinator before resolving
OSS credentials. This outbound check works with the Worker's inbound
`worker.copy.task-tls-port` disabled. A changed registration, expired attempt, mismatched inventory
or missing proof fails the read. Registration alone grants no execution rights.
The external proof applies only to the original bounded READ task.

During registration, the Coordinator reserves the readback budget for the
entire inventory before opening storage objects. It verifies each original
path, size and immutable version ID before hashing the content in ranges of
at most 8 MiB. A different version fails verification even if the bytes match.
The range size does not increase the configured observation budget.

## Qualified Paimon compaction

The distributed Paimon COMPACT deployment is opt-in through the Coordinator role
classpath. Keep this configuration disabled until the deployment has qualified its
exact catalog revisions, Worker incarnations, storage access and physical resource
envelopes. A configured provider that cannot be discovered or prepared prevents
startup; it does not fall back silently.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.compaction.deployment-provider` | string | `disabled` | Selects an installed deployment provider. Use `paimon-static` or `iceberg-static` for a single format. Use `mixed-static` for a shared Iceberg and Paimon fleet. Use `lance-static` for recorded Lance planning and finalization. |
| `coordinator.compaction.deployment.properties.manifest-file` | string | — | Absolute path to the static deployment's versioned JSON manifest. Only the selected provider receives these scoped properties. |

For `mixed-static`, supply a version 1 JSON object with `version`, `iceberg`
and `paimon`. Each format section is its complete version 1 static manifest.
Use identical `listener`, `run` and ordered `workers` values in both sections.
Set `worker.compaction.stage.roles=iceberg-ordinary,paimon` on those Workers. The
Coordinator binds one authenticated listener and enforces a single concurrent
run limit. Catalog names must be disjoint. Each format checks its own catalog
revision, configuration digest, tenant and resource limits. Only explicitly
listed Paimon catalogs qualify for prepared recovery. Iceberg sort and delete
handling still require their own peer declarations. Startup fails if a required
format role is missing.

The static providers are available to `QUERY` and `COMBINED` roles. The Paimon manifest
uses version `1` and requires each of the following top-level entries:

| Entry | Required fields |
|-------|-----------------|
| `version` | `1` |
| `listener` | `host`, `port`, `certificateChain`, `privateKey`, `rootCa`, `backlog`, `threads`, `queue`, `drainTimeoutMs` |
| `run` | `maxActiveRuns`, `leaseTtlMs`, `runTimeoutMs`, `pagesPerVisit`, `workerActionsPerVisit`, `visitTimeoutMs`, `pollIntervalMs`, `budget` |
| `run.budget` | `maxGroupsPerPage`, `maxReferenceBytesPerPage`, `maxInputFilesPerGroup`, `maxInputBytesPerGroup`, `maxWorkingSetBytesPerGroup`, `maxOutputFilesPerGroup`, `maxOutputBytesPerGroup` |
| `catalogs[]` | `name`, `incarnation`, `revision`, `configurationSha256`, `tenant` |
| `workers[]` | `workerId`, `admissionDomainId`, `incarnationId`, `credentialFile`, `tenants`, `cpuSlots`, `heapBytes`, `spoolBytes`, `readBytes`, `writeBytes` |

For ordinary fixed primary keys, plan for the complete bucket. The working set
is the greater of physical input bytes and the number of input files times
the SDK target file size. Two small files at a 256 MiB target therefore need
at least 512 MiB in both `maxWorkingSetBytesPerGroup` and the Worker
`heapBytes` grant. Leave JVM headroom beyond that grant. Provision the
object-store read budget separately for input and metadata. An undersized
group budget rejects the plan before dispatch.

For `lance-static`, set `coordinatorCredentialFile` to a protected file
containing the internal authentication secret accepted by the Workers'
private task listener. The Coordinator uses that credential with mutual
TLS for recorded planning and finalization. Each Worker needs a distinct
credential for its callbacks to the Coordinator. The callback listener
requires a client certificate issued by the configured CA. The leaf
certificate must match the enrolled Worker for that credential.
Reusing a callback credential for the task listener causes deployment
validation to fail.

The Lance rewrite profile must fit the configured per-group working set.
Placement checks that the Worker can hold the JVM heap grant and the
Native allocation at the same time. The Native allocation covers the
profile's metadata and decoded bytes, an 8 MiB read window and two
64 KiB transfer buffers. Finalization memory must also fit the per-group
working set. For signed BTree rewrites, set `indexedProducerSpillBytes`
to a positive value within both the group output limit and the 64 MiB
index limit. The Coordinator rejects incompatible grants at startup.

For ordinary Lance compaction, MetaServer binds each rewrite to the original
table version, maintenance term and Worker attempt. The producer reserves a
transaction and a manifest, each limited to 8 MiB. Only a fresh grant permits
a write. If a reply is lost, look up the original operation before proceeding.
A receipt or a repeated request cannot grant a second write.

A different Worker verifies the output. Both Workers must drain before
MetaServer can publish the next version, its DATA membership and the terminal
maintenance record together. Retained and newly produced DATA files share
a limit of 256 per version. The ordinary path rejects an indexed input.
A BTree rewrite requires separate authorization and receipts for the complete
replacement index, including the original spill grant.

For fixed-bucket Paimon merge-on-write compaction, set `mowCatalogs` in the
Paimon manifest. In a mixed deployment, use `paimon.mowCatalogs`. Each entry
contains a `catalog` copied exactly from `catalogs` and a nonempty `workers`
array. Each selected Worker must repeat its provisioned `workerId`,
`admissionDomainId` and `incarnationId` and serve that catalog's tenant.
Duplicate entries, unknown deployments and stale peers fail startup. Omission
keeps merge-on-write compaction disabled. Provision the selected Workers with
the `paimon-fixed-mow` stage role. Only the current publication can be compacted.
A time-travel selection remains read-only even if it names the latest snapshot.
The original Worker budgets, physical layout checks and separate recovery
permissions still apply.

Optionally set `preparedRecoveryCatalogs` to a list of exact entries from
`catalogs` to allow a successor to publish an **already prepared** COMPACT on
those deployments. Each entry repeats the catalog name, incarnation, revision,
configuration digest and tenant. For example, if only catalog A is qualified
for recovery, list A here even if both A and B can run Worker stages. Omit the
list or leave it empty to keep prepared publications deferred. The successor
still needs the original durable preparation, matching catalog binding, current
table policy and its own maintenance lease; it does not rerun the Worker.

For `iceberg-static`, provide the same listener, run limits, catalog identities
and Worker grants. Add `metadata` with an absolute spool `directory`,
`fileBytes`, `spoolBytes`, `windowBytes` and `readStreams`. The provider
validates these limits against the planning budget. Ordinary unsorted rewrites
use the Worker's `iceberg-ordinary` role. The optional `nativeSort` array binds a
sort budget to a specific Worker incarnation. The optional `deleteAware` array
binds a Worker incarnation and catalog scope to delete-aware unsorted rewrites.

TLS files and peer credential files are independently provisioned by the
deployment owner. The manifest references their paths, not secret values.
Each peer credential belongs to one exact Worker incarnation and must be
different from the ordinary cluster HTTP credential. A restarted Worker is not
automatically granted its predecessor's identity. Requalify the deployment with
its new incarnation before further dispatch.

The run's `workerActionsPerVisit` bounds actual pending-group observations as well
as their possible Worker transport operations. This budget spans all pages in
the visit. Pending groups rotate in canonical page order; receipts already
observed with durable drain evidence are retained only for the current page.
The page's original durable authority separately verifies every drain and
receipt before settlement. A restarted visitor reopens that authority rather
than depending on the in-memory cursor or inventing replacement work.

The Worker uses the `worker.compaction.stage.*` settings and the dedicated HTTPS
control origin. The configured budget must fit every selected Worker's actual
stage resource capacity; the Coordinator still requires the Worker's independent
request-level preflight and the existing durable authority before dispatch.
On the Coordinator, check `event=compaction_stage_rejected` for the route,
status, exception class and failing code location. HTTP 400 indicates an
invalid control frame. HTTP 409 indicates that the original operation failed.
Neither response permits replaying a write. Error bodies are empty.

For Iceberg and Lance, the Coordinator reads the settled pages and
receipts before locking the maintenance lease for publication. It then
rechecks the ordered pages, receipts and physical evidence in PostgreSQL.
The two sequences must match. This lets the reader renew its lease without
waiting on its own publication transaction. Both processes serialize the
result reference in the same field order (`sha256`, `uri`, `version`) so that
the receipt matches byte for byte across JVMs.

Publication and physical drain are separate from stage completion. The Worker
retains the exact completed stage inventory before retiring its execution handle.
Both ordinary completion and explicit successful retirement acknowledge that
original inventory before publishing the independently joined drain; a lost
acknowledgement retries the same original envelope and sequence.

This is the static deployment contract, not a production acceptance claim.
Cross-node SDK execution, recovery and capacity qualification must be established
for the actual deployment.


## coordinator.transport

These keys configure bounded statement acknowledgements, not relational query
execution. Query rows are served directly by Native Workers.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.transport.port` | int | `0` | Acknowledgement listen port, in `0..65535`; zero selects an ephemeral port |
| `coordinator.transport.advertised-host` | string | `"localhost"` | Client-routable endpoint address; must not be a wildcard and must match the server certificate SAN when TLS is enabled |
| `coordinator.transport.allocator-limit-bytes` | long | `268435456` | Positive acknowledgement transport memory limit |
| `coordinator.transport.tls.enabled` | bool | `false` | Require mutual TLS for the acknowledgement server and outbound control-plane clients |
| `coordinator.transport.tls.certificate-chain-path` | string | `""` | Readable Coordinator PEM certificate chain |
| `coordinator.transport.tls.private-key-path` | string | `""` | Readable Coordinator PEM private key |
| `coordinator.transport.tls.root-ca-path` | string | `""` | Readable root CA for peer verification; the acknowledgement server requires client certificates |
| `coordinator.shuffle.tls.server-identity` | string | `""` | Certificate DNS/IP identity expected from shuffle servers |

TLS requires all four material/identity settings. Material supplied with TLS
disabled is rejected. `coordinator.host` is passed through bootstrap to the actual HTTP listener. It does not
set the advertised result address. Configure the advertised host explicitly for
clients on other machines; the loopback default is only locally reachable.

The Coordinator uses the same transport TLS certificate, private key, and root CA
for ticket-bearing private COPY task submissions. It dials the Worker's registered
HTTPS task-control port and verifies the certificate against the registered Worker
hostname. A missing TLS configuration, secure port, or internal service secret
rejects the submission before the bearer ticket is serialized or sent. The
ordinary task HTTP route remains for tasks without a COPY ticket. URI-source
`COPY INTO` SQL is still rejected until the source and commit chain is completed.

Ordered training exports can use the [verified multipart receipt channel](security.md#verified-multipart-training-exports).
Configure `coordinator.task.file-custody.peer-roster` with the original Worker registration and reserve
read capacity for independent version checks as well as source scans.

## coordinator.speculation

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.speculation.enabled` | bool | `false` | Enable the existing straggler detector and speculative task launcher. Copies use issued task authority, winner election and exact-attempt drain receipts; external Shuffle additionally requires explicit winning-producer attempt isolation. The current Pangrova remote lifecycle rejects this combination at startup. |

## coordinator.ha

MetaServer owns Coordinator membership and execution grants. A dedicated
QUERY process has no separate control election.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.ha.enabled` | bool | `false` | Declared in `CoordinatorOptions`; not read by the current production bootstrap |
| `coordinator.ha.ddl-leader-routing` | bool | `false` | On a `COMBINED` host, elect a MetaServer control leader after registration. A standby rejects leader-only DDL and reports the live leader endpoint when confirmed. A dedicated `QUERY` host rejects this setting at startup when enabled. |

A rejected statement can include the leader address only if the same holder
and epoch remain active before and after the registration lookup. Where the
control provider also owns registration, the Coordinator reads only the
lease holder's record. Another process can still advertise `LEADER` after
losing its lease. That record cannot supply or obscure the redirect address.

The holder must report `LEADER` for the selected epoch with a heartbeat
less than 30 seconds old. After confirming the term, the Coordinator checks
the same record again. A change to the process incarnation, registration
time, host or port leaves the rejection without an address. Heartbeats and
invalidation progress can advance during the lookup.

The durable execution authority uses both the Coordinator ID and the process
incarnation as its lease holder. Treat `holder_id` as an opaque process
identity. A restart with the same logical ID obtains a new incarnation and
cannot renew or release the previous incarnation's term. A heartbeat,
change of role, invalidation checkpoint or removal must likewise identify
the registered process. Keep `process:` reserved for encoded holders when
using standalone election without a bound execution authority.

When Meta owns membership in a mixed deployment, the control lease selects
the exact leader ID and process incarnation. The Coordinator requests its
HTTP address from Meta over the registered mTLS channel. Both processes
must have current enrollment and live Ready leases. If either process
starts draining, the observation expires, or Meta cannot confirm the
endpoint, the statement remains rejected without an address. There is no
second registration or address lookup through the SQL coordination provider.
A Meta query host without JDBC has no control lease and rejects this option
at startup, including when it holds the separate maintenance term.

### Distributed lease backend (JVM system properties)

MetaServer owns membership and lease decisions. Remove the
`pangrova.coordination.lease.backend` property before launch. An explicit
backend selector fails startup. A missing or unconfirmed MetaServer
identity prevents admission.

## coordinator.query

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.query.timeout` | duration | `"5m"` | Maximum query execution time before timeout |
| `coordinator.query.placement-provider` | string | `load-balanced` | Installed worker placement strategy ID |
| `coordinator.query.max-concurrent` | int | `100` | Maximum number of concurrently executing queries |
| `coordinator.query.adaptive.enabled` | boolean | `true` | Enables adaptive query execution (partition coalescing, skew handling, broadcast switching). Disable to compare results against a no-optimization baseline. |
| `coordinator.task.spill.max-bytes` | long | `8589934592` (8 GiB) | Per-task spill ceiling. The shipped `coordinator.yml` sets this to zero. Native physical writes require a positive value and a Worker-local spill directory. |

Task spill budgets are signed 64-bit non-negative byte counts. Invalid, negative,
or overflowing values fail configuration before startup. The grant applies to
**each task**, not the sum of tasks in a query. A positive grant does not reserve
disk space: the Worker must configure its own `worker.spill.directory`, and Native
uses the smaller positive task and node limit when a node cap exists. A zero task
grant disables task spilling even if the Worker has a directory. The Coordinator
never supplies a filesystem path for another machine. These settings also apply
to Standalone, which uses the same Coordinator configuration loader.

## coordinator.shuffle

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.shuffle.mode` | enum | `NATIVE` | `NATIVE` serves shuffle from each Worker's own Flight server. `REMOTE` uses the selected external provider. Consumers require a committed partition receipt. The Pangrova provider declares blocking partition reads and rejects speculative-attempt isolation. |
| `coordinator.shuffle.provider` | string | `pangrova` | Selects the external control provider in REMOTE mode. Scope its options under `coordinator.shuffle.provider.<id>.*`. Startup checks the installed factory, configuration and required capabilities. Worker registration, refresh and recovery admit only a matching mode and external provider ID. |
| `coordinator.shuffle.endpoints` | string (comma-separated `host:port`) | `""` | Pangrova service addresses. Set this or `coordinator.shuffle.provider.pangrova.endpoints` once for REMOTE mode with the Pangrova provider. |

The Coordinator and Shuffle service must use the same MetaServer group for
execution ownership and Shuffle custody. Configure Coordinator transport TLS,
`coordinator.shuffle.tls.server-identity`, matching `worker.shuffle.mode=REMOTE`
and a nonzero `worker.copy.task-tls-port` on every participating Worker.
The [Shuffle service](shuffle-service.md) requires an S3 bucket and a capability
secret. `BROADCAST` exchange is not supported in `REMOTE` mode.

## coordinator.worker

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.worker.heartbeat-timeout` | duration | `"30s"` | Duration after which a worker is considered dead if no heartbeat received |
| `coordinator.worker.max-retry` | int | `3` | Maximum number of task dispatch retries to a worker |

---

## Metadata (`metadata`)

Use the MetaServer endpoint and role credentials described under
[Meta enrollment and readiness](#meta-enrollment-and-readiness).
The Coordinator no longer loads internal database URLs, passwords or
catalog seeds. JDBC properties of external catalogs belong to their
respective connectors.

## Feature Flags

Feature flags control which subsystem modules are active. They are shared
between `coordinator.yml` and `worker.yml` where noted. All default to `true`
except `security.enabled`, `tenant.enabled`, `embedding.enabled` and `indexing.enabled`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `governance.enabled` | bool | `true` | Enable the governance module |
| `resilience.enabled` | bool | `true` | Enable the resilience module (circuit breaker, retry) |
| `streaming.enabled` | bool | `true` | Enable the streaming module |
| `tenant.enabled` | bool | `false` | Enable the multi-tenant module; requires authenticated user identities |
| `embedding.enabled` | bool | `false` | Enable the durable SQL embedding model catalog. Requires metadata and PostgreSQL. |
| `indexing.enabled` | bool | `false` | Enable the indexing module; configure `indexing.base-path` before enabling it |
| `indexing.base-path` | string | — (required when indexing is enabled) | Durable scalar `.idx` and Native artifact staging root; PostgreSQL stores only descriptors, mappings and manifests |
| `indexing.build.thread-pool-size` / `parallelism` / `batch-flush-size` | int | `4` / `4` / `500` | Scalar builder threads, per-index file concurrency and mapping batch size |
| `indexing.build.max-concurrent-per-tenant` | int | `2` | Maximum admitted scalar builds for one tenant |
| `indexing.build.max-pending` | int | `64` | Maximum scalar builds deferred while dispatch is paused or at capacity; a tenant may retain at most `max-concurrent-per-tenant` of them, and any further submission is rejected instead of being retained |
| `indexing.cache.size-bytes` | long | `-1` | Coordinator scalar evaluation cache; negative selects `min(256 MiB, 12.5% of max heap)` |
| `indexing.eval.parallelism` / `timeout-ms` | int / long | `8` / `5000` | Scalar split evaluation concurrency and timeout |
| `indexing.gc.interval-minutes` / `grace-period-minutes` | int | `60` / `1440` | Index GC interval and dropped-index grace period; each invocation visits at most 16 pages of 1024 mapping rows and 16 pages of 100 dropped descriptors; both scans resume durable cursors on subsequent invocations; each dropped descriptor retires at most 256 mapping rows per visit and waits for pending physical retirements |
| `indexing.commit-listener.enabled` / `poll-batch-size` | bool / int | `false` / `64` | Durable commit-driven maintenance and poll batch; enable only after lifecycle qualification |
| `indexing.consistency.check-interval-minutes` / `rebuild-threshold` | int / double | `30` / `0.8` | Coverage check interval and refresh threshold |
| `indexing.consistency.auto-rebuild-enabled` | bool | `false` | Automatic replacement; enable only after lifecycle qualification |
| `indexing.consistency.stuck-detection-multiplier` | int | `2` | Stuck-generation threshold multiplier |
| `indexing.artifact.dispatch-lease` / `dispatch-retry-delay` | duration | `2m` / `5s` | Native build-page lease and retry backoff |
| `indexing.artifact.dispatch-max-in-flight` | int | `32` | Maximum Native build pages leased by one Coordinator |
| `indexing.artifact.publish-claim-ttl` / `publish-retry-delay` | duration | `30s` / `15s` | Atomic generation publication lease and retry backoff |
| `indexing.artifact.publish-poll-interval` / `publish-batch-size` | duration / int | `1s` / `64` | Native publication polling and batch bound |
| `operations.enabled` | bool | `true` | Construct the Coordinator recovery playbook for explicitly dispatched incidents |
| `observability.enabled` | bool | `true` | Enable the observability module |
| `security.enabled` | bool | `false` | Enable the security module. Requires a configured `security.auth.type` and either [dedicated Meta authorization](#dedicated-query-service-without-jdbc) or an authoritative PostgreSQL metadata datasource; missing/unavailable stores fail startup. |
| `security.auth.type` | string | — | Authenticator type when security is enabled: `OAUTH2`, `LDAP`, or `NOOP` (development only) |
| `security.auth.properties.*` | backend settings | — | OAuth2 requires `issuer-uri` and optionally `audience`; signatures are always verified. LDAP requires `ldap-url`, with kebab-case backend bind/search properties. Unknown keys, signature-bypass settings and properties for a different authenticator are rejected. |

Roles, user-role assignments, explicit identity-group-to-role mappings and grants
must be provisioned in the shared PostgreSQL authority (`pangrova_roles`,
`pangrova_user_roles`, `pangrova_group_roles`, `security_grants`). Identity groups
never implicitly confer a role. `security.grants` configuration is unsupported
and rejected, so restarting a coordinator cannot restore revoked permissions.
Every access check reads current roles and grants; unavailable SQL state fails
closed instead of reusing an earlier permission. RLS and column masking match
the independently resolved role set while retaining the authenticated identity's
original groups and attributes. SQL privilege administration is available with OAuth2/LDAP and PostgreSQL.
Provision initial roles, memberships and root authority explicitly; no administrator
role name is automatically trusted. NOOP/bypass cannot administer SQL privileges.
For storage profiles, provision `VIEW_STORAGE_PROFILE`,
`MANAGE_STORAGE_PROFILE`, or `READ_STORAGE_PROFILE` in `security_grants` with
`object_type = 'STORAGE_PROFILE'`, `catalog_name` equal to the exact profile
name (or `*` for a deliberate account-wide grant), and schema/table/column
scope columns set to `NULL`. Bind the grant's `role_name` through
`pangrova_roles` and `pangrova_user_roles` or `pangrova_group_roles`.
`MANAGE_STORAGE_PROFILE` also permits viewing the same profile. Reading source
object bytes requires a separate `READ_STORAGE_PROFILE` grant; viewing or managing
a profile does not imply it. Trusted provisioning can establish initial authority; subsequent grants can use
`GRANT READ_STORAGE_PROFILE ON STORAGE PROFILE profile_name TO ROLE role_name`
with current OWNER or WITH GRANT OPTION. See the [SQL privilege contract](../architecture/security.md#sql-privilege-administration).
Profile definitions are stored in the metadata PostgreSQL authority with immutable
incarnation and revision history. An unavailable authority fails profile operations;
there is no coordinator-local profile fallback.
Exact-name `VIEW_STORAGE_PROFILE`, `READ_STORAGE_PROFILE`, `ALL`, and `OWNER`
grants require an existing profile. Dropping it atomically revokes those grants,
so a later profile with the same name cannot inherit earlier metadata or
object-read permission.
`MANAGE_STORAGE_PROFILE` is a namespace permission and may be pre-granted for
profile creation; it remains after a drop.
An explicit `*` grant remains account-wide and applies to future names.
For governed AI models, provision `USAGE_MODEL` or `MANAGE_MODEL` in `security_grants`
with `object_type = 'MODEL'`, `catalog_name` equal to the exact model name (or `*` for
a deliberate account-wide grant), and the schema/table/column scope columns set to
`NULL`; the same rows may instead be issued with
`GRANT USAGE_MODEL ON MODEL model_name TO ROLE role_name`. Model grants authorize only
model placement: `MANAGE_MODEL` does not confer `USAGE_MODEL`, and neither is satisfied
by a catalog, schema, table, volume, stage or storage-profile grant. See
[Governed AI model authority](../architecture/security.md#governed-ai-model-authority).

Query admission resolves the tenant from the authenticated user's membership when
`tenant.enabled=true`; it requires `security.enabled=true` with an authenticator
other than `NOOP`, and an absent identity
or membership is rejected. The client
cannot select a tenant through `sessionProperties.tenant_id`. With the tenant
module disabled, queries use the explicit `default` tenant identity so task
requests and distributed-write commits still carry a complete canonical owner.
Per-tenant throttling runs after this resolution. Relational queries require an
available Native Worker; when none is available, submission returns HTTP 503
(`COORDINATOR-0001`) instead of executing rows in the Coordinator.

---

## Coordinator JVM System Properties

Additional coordinator behavior is tuned via JVM system properties
(`-D...` on the coordinator launch):

| System property | Default | Description |
|-----------------|---------|-------------|
| `pangrova.http.max-requests-per-minute` | `100` | Public HTTP requests per actual transport-peer IP per fixed one-minute window |

`indexing.base-path` is YAML-backed and may also be supplied through
`PANGROVA_INDEX_BASE_PATH`. The legacy
`-Dpangrova.index.basePath` property remains a process-level fallback for existing
standalone launch scripts; new deployments should use the YAML key. Indexing
stays disabled until the root and Worker artifact-cache prerequisites are
configured. The root must be readable and writable at the same path by every
Coordinator and Worker that builds or reads scalar artifacts; Native Workers
write artifact objects directly to that root. Automatic commit-driven refresh
and consistency rebuild remain disabled until lifecycle qualification passes;
fenced stuck-build recovery remains available as a fail-safe.

The server captures the actual connection peer before authentication. Caller-supplied
`X-Forwarded-For` is not trusted for authentication, brute-force tracking or this
request budget; no trusted-proxy address policy is currently configured. Behind a
reverse proxy, this limit therefore applies to the proxy's actual peer address.
Only a server-authenticated internal-service identity on its dedicated control
routes is excluded from the public budget, so user saturation cannot starve Worker
heartbeats, terminal receipts or deregistration. Internal credentials cannot access
user query routes. The request-body limit still applies to authenticated control:
exactly the configured limit is allowed; an additional byte, including in a chunked
request, returns structured HTTP 413 rather than HTTP 500.

---

## Example

Starter coordinator.yml fragment. Provision the issuer, database and privileges; it is not a production qualification profile. Enable indexes only with an explicitly authorized shared artifact root and Worker cache. Native writes require an explicitly provisioned positive spill budget.

```yaml
coordinator:
  id: "${HOSTNAME:-coordinator-1}"
  host: "0.0.0.0"
  port: 8080
  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"
  # Coordination uses the metadata DataSource.
  query:
    timeout: "10m"
    max-concurrent: 200
  worker:
    heartbeat-timeout: "30s"
    max-retry: 3


metadata:
  cache:
    l1-max-size: 10000
    l1-ttl: "60s"

governance:
  enabled: true
resilience:
  enabled: true
streaming:
  enabled: true
tenant:
  enabled: false
indexing:
  enabled: false
operations:
  enabled: true
observability:
  enabled: true
security:
  enabled: true
  auth:
    type: OAUTH2
    properties:
      issuer-uri: "${PANGROVA_OIDC_ISSUER}"
      audience: "pangrova"
```

Authentication always verifies JWT signatures. Backend health never routes a
matching request to a different authenticator. Rejected credentials are tracked
separately from backend-health failures. `NOOP` is an explicit unsecured development
choice, not an availability fallback.

Deferred Native artifact work persists the authenticated principal, exact source
columns, target `ALTER` action, and actual security expressions observed during
compilation. It never persists bearer tokens or identity groups. Replay, page
claim/renewal, and publication read current direct roles, grants and the metadata
database's active tenant/membership authority. Raw index reads reject applicable
RLS/masks; securely transformed exports require identical current policy content,
otherwise they must be cancelled and securely recompiled. Group-only authority or
policies needing ephemeral identity attributes cannot authorize deferred work
without a trusted current identity-context resolver.

Publication reads authority and commits its manifest, active pointer and job CAS
on one PostgreSQL connection/transaction. Authority table mutation triggers share
the transaction gate, including direct SQL provisioning and revocation. Deleting
a role also removes its grants and assignments; recreating its name does not
restore authority. Authority tables disallow `TRUNCATE`; use gated `DELETE`.
Ordinary metadata reads remain readable after a builder is revoked; use of a
published artifact is authorized for the current query actor, not its old builder.

Each dispatched Native task's canonical deadline is the earlier of its initial
page lease expiry and configured task timeout. Database lease renewal does not
renew already dispatched Native credentials. Revocation stops new dispatch,
renewal and publication; cancellation of in-flight execution is best-effort,
bounded by that initial deadline. The current two-minute page lease is not a
validated large-page execution guarantee. Longer pages require generic fenced
execution-lease renewal acknowledged atomically by Native, not a widened timeout.

**See Also:** [Configuration model](index.md), [Worker](worker.md), [Quick Reference](reference.md)

### External connector plugins

`connector.plugin-directory` is an optional local path. Each immediate subdirectory
contains the provider JAR and its dependency JARs. The role discovers these
alongside its bundled providers at startup. Install the matching plugin version
in each role that will execute the connector. [Plugin layout and lifecycle](../architecture/connectors.md#23-connector-plugin-deployment-and-lifetime)

### Realtime event publication

A verified realtime publication release requires the event I/O budget and the authenticated Worker roster.
Publishing uses a different authority from staging. The publisher must match the pending CDC write,
the current maintenance owner, the exact accepted table and the completed Worker attempt.
MetaServer records the selected publisher and Native request before admitting the shard write.
A missing acknowledgement leaves that request pending. Retain the original stage and request identity
for reconciliation. A completed request can reopen only its recorded shard version and writer epoch.
An initialization release grants no publication or history access.
