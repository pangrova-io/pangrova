# Query host qualification

The membership scenario also registers an authenticated CDC consumer, checks malformed keys and tenant denial, and renews the original stream from a separate JVM after MetaServer restart.

This standalone check starts the Rust MetaServer, an authenticated Java query Coordinator and a versioned MinIO bucket. It uses the registry interop fixture to sign and activate the tenant, its query limits, the session roster and the original four ACL records. The default and Native Worker modes start with an empty catalog. The fixture enrolls the exact Worker admission domain and incarnation from an exclusive local ledger. It starts the production `WorkerMetaMembership` against Rust over mTLS. A separate connection checks the original and automatically renewed Ready leases. A valid task seal bound to this Worker but never selected by the Coordinator must receive an explicit denial from Rust. The Coordinator must discover the same execution identity. After the Rust restart the Worker stops admitting tasks, drains and retires with the same fence. The registry inventory and service addresses are test fixtures. These local statements exercise membership without starting Native or dispatching Worker tasks.

The writer must reach Ready without a JDBC data source or the legacy Coordinator registry. The check exercises authenticated SQL sessions and submits an ordinary `SHOW CATALOGS` with an explicit key. A synchronous submission observer attaches a state listener before the asynchronous dispatch starts. While planning is paused, the original HTTP receipt must resolve to status 503 and `QUERY_RECOVERY_PENDING`, history must show only `QUEUED`, and the single accepted object version must remain unchanged. After releasing the listener the check consumes the Flight result, observes terminal drain and replays the same key. Both sides of the Rust restart require a signed-in issuer and provider, an explicit conflict on a different SQL statement, the original journal acceptance and terminal record, and a byte-for-byte read of both exact version IDs. A second query issues a session-scoped `SET`. The writer consumes its Flight row, checks one revision advance, replays the same key and recovers the assignment after closing the session. The two queries create exactly four distinct immutable versions.

A second Coordinator starts in a separate JVM with a distinct enrollment, certificate and local state directory. The parent enrolls the actual published reader identity. A private process pipe supplies startup settings and the original query IDs, signed endpoints and session ID. No journal record, result data or terminal outcome crosses the pipe. It checks access denial, absence and the exact diagnostic history of the query without creating a local query projection.

Both Coordinators share a fresh peer key for this run. The check compares the exact stored frames with the original HTTP ticket and the terminal outcome recorded by the submitting Coordinator. The new Coordinator must reject an unauthenticated request, a missing or invalid ticket, a request from another principal, and a valid ticket issued with the same peer key for the same query and principal at a different endpoint. Each original ticket must twice return a drained `FINISHED` receipt with result disposition `UNAVAILABLE`. The reader also retrieves the original SET revision and schema after restart. These reads leave the version inventory and local query projection unchanged.

After the reader verifies the original receipts, the parent removes only the exact SHOW terminal version from its fresh test bucket. It verifies the other three versions before and after the reader checks the original ticket again. Recovery must report HTTP 503 with `COORDINATOR-0002`, without terminal or drain evidence. Diagnostic history must still return the original query ID and `FINISHED`. The version loss step never accepts an existing bucket.

## Managed generated declarations

Run `--generated-create` with the same Worker and provider settings as
`--embedding`. This mode registers the Worker’s model, creates a managed
Iceberg table with a deferred vector column and checks duplicate rejection.
A model manager must see the reference-specific DROP refusal. The independent
reader checks the table after restart. The warehouse must retain a single
metadata object and the provider must receive no inference call.

Run `--generated-append` to sign a separate grant over the exact declaration,
insert one row through the Worker, and check the two journal originals and
the initial and committed metadata after restart. The warehouse must contain
one data file, one manifest, one manifest list and both metadata versions.
The deferred vector remains null until a separate ASYNC execution publishes it.

## Materialization declarations

Pass `--materialization` to exercise authenticated Dynamic Table SQL on a
managed Iceberg source. The first host creates a definition, encounters a
duplicate name, drops and recreates it, then suspends the new incarnation.
The qualification checks both exact protected objects and the source UUID,
enrollment revocation and the absence of a published generation. A new JVM
reads the suspended declaration with `SHOW MATERIALIZATIONS`, resumes it,
checks its revision, drops it and confirms absence. It also confirms that
`DESCRIBE DYNAMIC TABLE` and `SHOW DYNAMIC TABLES` do not expose an object
without a published generation. Original tickets must replay without another transfer.

With a matched Native Worker, pass `--materialization-refresh` to create
a materialized view and refresh it from one managed Iceberg split. Check
the original write receipt, the native task window, the five published
rows and their source. Repeat DESCRIBE in a fresh JVM and compare the
generation with the original refresh execution. The owner replays each
accepted request. Anonymous and foreign-session submissions must fail.

## Durable lineage delivery

Pass `--lineage` to the runner below to check the HTTP emitter against the Rust
outbox in a dedicated QUERY process. A loopback receiver inspects the production
SDK payload and controls HTTP acceptance. The test abandons a claim after HTTP
acceptance, rejects stale acknowledgements, blocks an entered send during shutdown,
then drains two batches of 32 retained START and terminal pairs through
successor emitters per authority. Eight isolated authorities exercise 1,024 SDK
deliveries cumulatively. The first pair is replayed after the final batch and
must remain acknowledged. Each scope reserves 64 stream identities, 32 ready
rows and six operation receipts per pair. This
checks transport and delivery state independently of the external Marquez suite.

## Managed Iceberg creation

Run `--iceberg-create` with the same QUERY host classpath. The catalog seed
creates only an empty namespace. An authenticated SQL session must publish a
new table through the Iceberg SDK, reject duplicate creation and replay the
first receipt. A second Coordinator lists the recovered binding after restart.
The warehouse must still contain exactly one initial metadata version.

Run with `--sql-sessions` to exercise two independently enrolled QUERY hosts sharing one Rust authority. The clients fill the eight active sessions for one owner, replay an accepted OPEN, close one session and admit a replacement. They reject stateless SET, non-text literals and stale revisions, then verify a quoted assignment through Flight. After the original host drains and exits, the other host must recover the signed terminal and the exact assignment receipt. A new submission cannot borrow the retired process. No additional journal commit or statement reservation is allowed during recovery.

Run with `--peer-routing` to enroll two authenticated QUERY Coordinators with distinct keys and process identities on the same MetaServer. Each host must read the other's exact Ready endpoint. A second signed member in the same tenant has no access to the owner's queries. Both hosts share the original eight source request slots with four concurrent HTTP/2 streams per connection. The test submits 32 concurrent HTTP reads and requires every response with no extra journal lookup. The ingress relays signed waits, profiles and cancellation. The scenario counts journal commits, coordinator work reservations and receipt lookups on both channels. It checks duplicate waits, cross-user and forged-ticket rejection, replay of the same submission key, pending recovery while planning is paused, Flight drain and exact terminal recovery after the owner exits.

## Run

Use JDK 17, the workspace Rust toolchain, Python 3.11 or newer and Docker. Build the client, Worker, Coordinator, S3 provider and Rust executable at the same revision. Keep the dependency classpath and all class directories unchanged until the command finishes. Run from the repository root in a shell with `JAVA_HOME` and `PATH` set for JDK 17.

```bash
set -euo pipefail
store=pangrova-metastore/pangrova-metastore-server
cargo build --locked --manifest-path "$store/Cargo.toml" -p meta-server --bin meta-server
export META_SERVER_BIN="$PWD/$store/target/debug/meta-server"
export PANGROVA_REQUIRE_META_INTEROP=1
mvn -B -pl pangrova-server/pangrova-server-coordinator,pangrova-server/pangrova-server-worker -am test \
  -Dtest=RustMetaServerWorkerRegistryWatchInteropTest,CoordinatorMetaRuntimeTlsTest,WorkerMetaStartupTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Dpangrova.meta.server.bin="$META_SERVER_BIN"

export META_TEST_CLASSPATH_FILE="$(mktemp)"
trap 'rm -f -- "$META_TEST_CLASSPATH_FILE"' EXIT
"${PYTHON:-python3}" -B - > "$META_TEST_CLASSPATH_FILE" <<'PY'
import os
from pathlib import Path
import xml.etree.ElementTree as xml

def test_path(module, name):
    root = Path(module, "target")
    report, = (root / "surefire-reports").glob(f"TEST-*.{name}.xml")
    suite = xml.parse(report).getroot()
    if int(suite.attrib["tests"]) < 1 or any(int(suite.attrib[k]) for k in ("errors", "failures", "skipped")):
        raise SystemExit(f"Expected a complete passing report for {name}")
    return suite.find("properties/property[@name='java.class.path']").attrib["value"]

host = test_path("pangrova-server/pangrova-server-coordinator", "CoordinatorMetaRuntimeTlsTest")
client = test_path("pangrova-metastore/pangrova-metastore-client", "RustMetaServerWorkerRegistryWatchInteropTest")
provider = Path("pangrova-filesystem/pangrova-filesystem-s3/target/test-classes").resolve(strict=True)
worker = test_path("pangrova-server/pangrova-server-worker", "WorkerMetaStartupTest")
worker_runtime = [item for item in worker.split(os.pathsep) if item and Path(item).name != "test-classes"]
print(os.pathsep.join([str(provider), host, client, *worker_runtime]))
PY
bash .pangrova/metastore-v17/qualification/query-host/run.sh
```

`query_classpath.py` selects a dedicated runtime from the reactor classpath. It removes the metastore PostgreSQL providers, JDBC API and support, migrations, PostgreSQL driver, HikariCP, Flyway and JDBC test containers. It then checks the remaining directories and archives for embedded database classes and the migration manifest. Before starting containers, the check verifies that the Semantic JDBC provider is absent and calls the production store selector without a data source. Both Coordinator processes use this same restricted classpath. The combined Coordinator build still includes database-backed services.

The script compiles only the standalone qualification sources, creates a private working directory and exits on any assertion failure. It does not edit reactor outputs. The original registry test keeps its full catalog, scope, watch, lease and recovery checks. The optional host qualification runs separately from that test.

### Catalog configuration publication

Run `bash .pangrova/metastore-v17/qualification/query-host/run.sh --catalog-alter`
with the same environment to exercise a dedicated catalog writer. This mode
and `--native-worker` run separately. Each run starts with a fresh cluster.

The catalog run creates a second versioned MinIO bucket. A separately
enrolled Coordinator uses the SDK to create the first `lake` revision.
The SQL host gets its own Coordinator identity and a distinct enrolled
CatalogConfigProvider certificate. It must see the catalog in `SHOW CATALOGS`.
After `SET`, a nonmember must receive HTTP 403. The active member submits
`ALTER CATALOG lake SET PROPERTIES ('client.note' = 'edition-two')` against
that session revision and resubmits the same idempotency key. The same query
receipt must return, with six journal objects in all.

After Rust restarts, an independently enrolled Coordinator checks the
revision, deployment fingerprint, exact object version and digest in its
baseline. The bucket must contain exactly the two original configurations
with their canonical bytes. The history reader still verifies the original
session, query history and receipt in its own JVM. It receives the catalog
read location and has no catalog publication identity.

### Embedding model registry

Use the production Worker runtime classpath including the `pangrova-ai-worker` service provider,
its configured OpenAI-compatible transport and the matching JNI library. Keep the QUERY classpath
from the Native Worker check. Prepare the local Ollama fixture with `.pangrova/scripts/prepare-e2e-ai-image.py`, then pass its immutable image ID to
the launcher. Run in a full checkout with the integration test sources present.

```bash
JAVA_TOOL_OPTIONS="-Dpangrova.e2e.ai.image-id=$IMAGE_ID" \
  bash .pangrova/metastore-v17/qualification/query-host/run.sh --embedding
```

The launcher owns a fresh Testcontainers deployment and advertises its exact model binding
through the production Worker. The signed roster grants `lake-owner` management and use of
`local_all_minilm` only. HTTP submissions check authentication, tenant membership, duplicate
creation and a stale ALTER. A real `AI_EMBED` query must return all 384 coordinates of the
direct Ollama reference vector over Flight. Replaying the HTTP key must leave a single provider
call, one embedding window and a distinct literal SELECT window. DROP requires a current grant even when the name is absent. Without
a durable proof of the generated-column dependencies, authorized DROP must reject the operation.
The second Coordinator reads the surviving model over Flight after the Rust restart.

### Native Worker process

Pass `--native-worker` to `run.sh` and set `META_WORKER_CLASSPATH_FILE` to
the absolute path of a separate Worker runtime classpath file with the
matching JNI library. This mode starts the standard Worker, enrolls its
durable identity and waits for Native readiness. The constant SELECT must
return one value of 3 at that Worker's registered Flight endpoint. The
query must finish and drain. Explicit replay must leave the six original
journal versions intact before the isolated version-loss check. Worker
shutdown must retire that exact durable identity. The check requires an
orderly process exit and observes Meta unregistration, Native shutdown
and Worker shutdown completion in that order. Reacquiring the local
admission lock alone cannot establish a successful drain. Run the membership
scenario separately to exercise denial of an unselected task.

Use `--stream` to verify authenticated SQL creation, suspension, description,
resumption and listing on QUERY. A separate maintenance holder discovers the
stream, reads its protected MinIO definition and observes both partitions from
the Kafka test broker. The scenario checks initial positions and explicit
watermark policy enrollment, duplicate submission, physical identity conflict
and refusal after leadership release. A new reader checks the same enrollment
and absence of publication progress after MetaServer restarts. A second JVM
lists and drops the original stream. The test also checks the single protected
MinIO version, denied callers and repeated SQL submission keys. This mode
does not dispatch a CDC write or claim event-time progress.

Run the same command with `--semantic` to start a dedicated definition provider and a versioned
FRAMES bucket. This mode checks authenticated CREATE, PUBLISH and SHOW, same-key replay,
two publishers racing on one epoch, independent restart, and the exact retained definition.
The catalog seed remains at revision one. The `--catalog-alter` and `--native-worker` modes
exercise their own deployments independently.

The Native Worker run uses a separate versioned source-frame bucket. It checks
the selected Worker identity and live capacity before one remote query. The
test reads back exactly one canonical roster and one physically drained Native
report, checks their immutable versions against the original Open and Complete
records, and verifies the same attempt and checksum through Reserve and Dispatch.

Run `bash .pangrova/metastore-v17/qualification/query-host/run.sh --native-worker-lost-replies`
with the same Native Worker environment to exercise lost task window receipts.
The isolated qualification JVM withholds each decoded Rust OK for Open,
Reserve, Dispatch and Complete and delivers gRPC UNAVAILABLE to the Coordinator.
Each submission must be followed by exactly one ResolveTaskWindow for the saved
original, with the same deadline and an identical recovered receipt. A duplicate
submission, different operation identity, or missing receipt fails the check.

Run with `--native-worker-unresolved` to lose both the Dispatch reply and
the reply to the Coordinator's single ResolveTaskWindow. Rust still holds
one charged slot. The SELECT must fail without a result endpoint and
without reporting physical drain. The check compares each request with
its saved original and checks that no Complete, Cancel or output report
appears. The Coordinator's normal shutdown must refuse to retire and
must retain the original admission lock. The standalone qualification JVM
then exits after closing the external fixtures. Process termination does
not prove recovery, takeover or release of the unresolved slot.

Run with `--maintenance` to check maintenance leadership, query admission
and retirement without a Native Worker. Docker provides an isolated
versioned MinIO bucket. Two Coordinators register over mTLS, install a
catalog baseline and become Ready. A standalone test interceptor withholds
the real Rust mutation reply and then the first status reply for each of
acquire, renew and release. The actual election must recover the exact
receipt without resubmitting. The fixture also checks that an expired
original cannot displace a successor and that unrelated lease keys fail
before any mutation.

The same run registers three Workers on the authenticated registry. During
control handoff the successor must list the same registrations and the
former owner must see its peer's current Ready address. A fourth Worker
joins before one drains and retires. Losing the channel must invalidate
discovery. A fresh client verifies the surviving identities and leases
after MetaServer restart and observes a new Worker joining. Reentrant acquisition must renew the exact
control term before activating leader work.

An accepted ordinary query can hold one quality read while its Coordinator
work is active. The check rejects a stale parent token, a different tenant,
a second child and nested borrowing. Even after a terminal event and work
exit, the parent must wait for the child to retire. The child returns no
tenant capacity on its own. Fresh clients check the original grant, work
and retirement receipts after restarting Rust.

The same run checks the first journal event for a scheduled quality read
using the actual issuer, journal provider and execution group. One read
passes QUEUED under a renewed term, reaches a verified terminal event and
retires. For the second read the provider has already acknowledged and
verified the immutable object when the same process releases and reacquires
the lease. Its new epoch cannot commit the old draft. The original remains
pending, the bytes remain intact and the occupied tenant slot blocks a
contender. These checks use test-local versioned objects and do not run SQL.

Recovery first rejects the old maintenance epoch and checks that an early
scan leaves no durable close receipt. The test waits for the actual
60-second execution lease to expire. A new term must close the exact
verified draft, with matching event ID, digest, revision and status receipt.
The original key then reports NOT_ACCEPTED, while a different fingerprint
reports a conflict. Closing alone does not release capacity. Only a fenced
claim and retirement make the tenant slot available again.
After a Rust process restart, fresh mTLS clients resolve the original
closure receipt and confirm both key outcomes and the retired owner.

The final cutover checks use the Coordinator journal publisher and anchor
store against the live execution group. A test interceptor pauses an
encoded request while the first Coordinator releases leadership and the
second takes over. A scheduled parent cannot lend a child, even with live
Coordinator work. The attempted child must remain absent and the parent
must be unchanged. An ordinary parent under a five-second admission can
lend one child with its own thirty-second lease. The parent cannot retire
until its child drains.

For the delayed initial COMMIT, MinIO already holds the verified original.
Rust must reject the old term without publishing QUEUED or dispatching work.
The pending reservation and its tenant charge are intentionally retained.
Fresh clients verify the same pending key, execution grant, absent child
and exact MinIO version after a Rust restart. These checks exercise journal
admission and cancellation, without executing the generated SQL.

Run `--lance-quality` for the signed Lance import. It uses the original
accepted source history and a separate, catalog-wide owner within its
authorized tenant. It writes the configuration to an exact MinIO version
and verifies the imported catalog before and after restart. SQL creates,
lists, drops and recreates a rule. Duplicate creation, missing credentials
and a foreign principal must all fail. The replacement keeps the stable
Lance ID, receives a higher rule ID and survives a fresh Coordinator JVM.
Both processes must also list only the authorized schema and table. This
mode covers rule management, catalog discovery and receipt recovery. It
does not execute Lance row checks, schedule a scan or publish a write.

It also exercises external snapshot registration through a separate
authenticated tenant administrator. The ordinary catalog owner cannot
declare or list snapshots. Registration checks include ordered versions,
exact replay, rejection of each conflicting field, independent datasets
and point reads before and after a Meta and Coordinator restart.

Run with `--quality` to exercise caller-owned rule definitions without a JDBC
data source. The test publishes a managed Iceberg catalog using the source
authority, writes actual Iceberg table metadata to a separate versioned MinIO
bucket and checks the table by UUID. Authenticated SQL creates a rule, attempts
a duplicate, lists and drops the original, then creates a replacement under
the same name. The Flight rows must carry the native Iceberg UUID and a new
rule ID after recreation. Anonymous and non-member submissions are denied.

After restarting the Rust server the fixture reads the saved definition,
revokes the audit Coordinator's enrollment and checks the same read is denied.
A separately enrolled JVM then lists the replacement through SQL. This covers
Coordinator revocation and persistence of rule definitions. It does not
measure row checks, change a user's ACL, or exercise scheduled execution.

The same run exercises maintenance discovery separately through the SDK.
With an authenticated foreground request and a live Coordinator work grant,
it creates a scheduled rule, captures the scan bound and verifies the page
skips the ordinary definition. After a change of term the previous holder
loses access. The new holder reads the same rule by ID and confirms its
absence after DROP. The four additional immutable journal versions are
checked separately against the accepted requests and terminal events.
The definition-only fixture has no Worker or quality result provider.

Use `--quality-worker` for a manual RUN on a signed Iceberg snapshot with a
Native Worker and a separate result provider. The five input rows produce two
rule measurements with two and three failing rows. After restarting Meta,
both reads must point to the same immutable result. Dropping one member
invalidates access to the original group.

Use `--scheduled-quality` to start the combined Coordinator without JDBC.
It must discover the SQL rule, run it on its UTC timer and drain the original
execution before shutdown. Check the accepted occurrence, Worker output and
immutable result across restart before deleting the rule. Allow time for a
discovery pass and the next minute boundary.

Use `--quality-write-warning` and `--quality-write-error` separately with the
same Native Worker and versioned object stores. Both perform COUNT, CREATE
and an INSERT against five real rows with two violations. The warning case
withholds the confirmed head change and its first status reply. Recovery
must prove exactly one publication, the two original journal frames and an
Iceberg snapshot with six rows. The error case requires a failed execution,
no publication frames, no head change and no committed write receipt.
The gate original must retain the elected Worker's exact versioned receipt.
After confirmed failure and task drain only the five original object versions
may remain. The host grants the production task spill budget for the bounded
Parquet writer and configures a Worker spill directory.
Both modes read one authorized measurement before and after restart. The
fixture reads the private object separately and checks its exact key, owner,
rule definition, source snapshot and counts.
