---
title: "Connector Design"
description: "Connector SPI, plugin isolation, Substrait mapping, and Iceberg/Paimon/Lance boundaries"
sidebar_label: "Connector Design"
---

# Pangrova — Connector Design

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

> **Summary.** The Trino-style connector SPI, the Substrait plan abstraction, and federated queries across Iceberg and Paimon.

## 1. Trino-Style Plugin Architecture

### 1.1 Overall Architecture

![Connector Plugin Architecture](../../website/static/img/diagrams/generated/connectors-01-7ad796f0cc.svg)

### 1.2 Core SPI Interfaces

All Connector contracts are owned by **`pangrova-connector-api`**. The artifact
contains caller values and implementation contracts under `org.pangrova.connector.api`. `Connector` and `ConnectorFactory` are in `.api.plugin`;
`ConnectorContext` is in `.api.plugin`. Provider JARs register
`META-INF/services/org.pangrova.connector.api.plugin.ConnectorFactory`.
The old `org.pangrova.spi.connector` classes are removed, without forwarding wrappers.

The API artifact depends only on Common, Types and Batch API. Engine types and scalar
values belong to `org.pangrova.types`; pages, blocks and `RowPageConverter` belong to
`org.pangrova.batch.api`. SDK types and complex codecs do not enter the contract signatures.
`ConnectorSplitSource.fixed(splits)` is a JDK-only convenience factory in Connector
API. `ConnectorBinaryPageCodec` lives in Batch (`org.pangrova.batch.codec`), with
no Connector Runtime or Arrow SDK dependency. Iceberg and Paimon use these helpers
without depending on the plugin host. The former partition-discovery cache, connector
exception translator, split converter and index predicate codec prototypes were retired
because they had no production caller.

The shared distributed write commit fingerprint also belongs to Connector API's
`commit` package. The Coordinator creates the durable write intent, and both the
execution host and the format plugin use the same canonical fingerprint to verify
the exact target, binding, authority, and output fragments before publication.
Metastore owns the journal, transaction, and recovery state; plugins receive only
the existing typed commit context or format-specific immutable evidence. Their
production classpaths do not contain Metastore artifacts. Tests that exercise a
real publication can still assemble PostgreSQL-backed fixtures outside the plugin.

The connector API owns the canonical table formats and their provider IDs in
`ConnectorFormat`. A retained Dataset split must match the exact format recorded
at enrollment and the corresponding provider ID. For example, a source enrolled
as `PAIMON` requires provider `paimon`, the original catalog digest and the exact
source proof. Unknown or mixed-case format names fail validation. Lance splits
also require the original catalog. Iceberg checks the catalog digest whenever a
catalog is attached.

Durable compaction pages preserve the exact plan, lease epoch, resource budgets,
ordered groups and continuation cursor. The JSON codec uses concrete field records
and a fixed strict reader: fractional or overflowed counters, scalar coercion,
missing fields and trailing JSON values are rejected rather than changing admission.
Contract classes remain loadable without a Jackson runtime; serialization executes
through Common, whose Java time module is a required transitive dependency.

A Native write descriptor uses a separate physical encoding. The connector
PageSink accepts explicit `PARQUET` and `ORC` encodings. Lance writes use the
allocated Native output and its external-file commit metadata. A read-only
metadata encoding cannot open a PageSink.

Published archives and Docker images install Iceberg, Paimon and Lance
under `lib/<role>/plugins/<provider>`. Each Coordinator, Worker and Standalone
launcher uses its own ordered host classpath. The provider JARs and private
dependencies load from the role's plugin directory. The assembled flat JAR
inventory is reserved for regression tooling. The Maven development classpath
can still exercise bundled factories.

The stager verifies the server entry points, factory discovery, SDK origin
and classloader shutdown against the installed directories. A published
archive must identify all three private providers in its provenance and
pass the same checks after extraction. Manual qualification builds may
exercise individual providers.

The Lance module also records its own Maven-resolved runtime closure at package
time. To qualify an isolated candidate against the actual staged Standalone
role, run the existing stager with `--qualify-isolated-lance` after packaging
and installing the Maven cohort. This creates a temporary independent plugin
installation, removes only the original Lance provider JAR from the candidate
host classpath, and uses the real NARROW inventory for both roles. A positive
Coordinator catalog metadata callback and role creation verify the host SPI
identity, the private Jackson dependency and the exact artifact origin. The
Worker has no managed catalog authority. Both roles verify that file, S3 and OSS
warehouses require the standard storage binding. For each warehouse they create
a connector, initialize the output codec and split manager, and close the
connector in its original loader context. The temporary probe leaves the
packaged role inventory unchanged.

The Paimon module independently records its Maven runtime closure as well.
The stager's `--qualify-isolated-paimon` option exercises separate staged
Coordinator, Worker and Standalone candidate inventories with the pinned
official Paimon SDK. The Coordinator creates a schema and table in a
temporary local filesystem catalog; the Worker and both Standalone roles
reopen that same declaration through the normal connector metadata SPI.
The probe also checks artifact-owned internal format service discovery and an
SDK-authored initial schema, shared API identity, private SDK class origin,
restored thread context and physical classloader shutdown. Durable publication
and Native execution require separate end-to-end checks.
The Iceberg module uses the same independent role qualification with
`--qualify-isolated-iceberg`, verifying every required staged Iceberg SDK
artifact against the publisher checksum lock rather than the host inventory.
The isolated Coordinator creates the local schema and table with official
Iceberg Hadoop catalog support, and the independent Worker and Standalone
inventories reopen the same persisted declaration and close their own loaders.
The host and isolated connectors share the `CanonicalConnectorSplit` interface
and the generated `DataSplit` message. For each staged Iceberg data split the
qualification probe calls the host conversion used by Coordinator scheduling
and checks the data file against the plugin's split before reading its rows.
For Lance, the host supplies separate source-definition interfaces for ordinary
append, managed Blob definitions and realtime initialization. The connector can
reopen the accepted append snapshot and exact manifest receipt. The host retains
physical slot allocation, worker issuance and publication finalization.

The Worker and the connector independently match each durable Lance write
binding to the output handle's schema profile, ordinary file plan and vector
declarations. The connector checks this again before accepting winner
fragments, including commits reopened after a Coordinator restart.

For realtime CREATE, the Coordinator task tracker confirms when the initial
Worker write has physically drained. Query cancellation or expiry releases
the pending wait. Completing a caller's copy of the wait cannot authorize
the next publication step.

For an admitted original-input INSERT, Calcite validates the target columns
against the definition held by that query, tenant and table. If the statement
also scans the table as a source, the planner must independently bind the
source read to an authorized publication.

An admitted retained-media INSERT selects one Blob field from the accepted
parent snapshot. The Coordinator checks the SELECT policy during planning
and rechecks permission to read the physical field in the write authorization
transaction. Row filters and column masks preclude this physical read. At
commit and recovery, the Coordinator verifies the held selection against
the original execution, connector allocation, parent snapshot and field.

The combined `--qualify-isolated-catalogs` option stages both independent
closures within the same role inventory. Both catalogs are active together;
the probe checks the shared typed declaration and distinct private Hadoop
class identity, closes one catalog and verifies that the other still reopens
its persisted metadata, then closes both installed classloaders. All three
options qualify the actual declared Java module closure, not remote
object-store data or the full Native production path.

The standard Docker build installs all three providers.

```bash
docker buildx bake -f deploy/docker/docker-bake.hcl pangrova
```

The image's configuration under `/opt/pangrova/config` selects
`/opt/pangrova/lib/<role>/plugins`. The Compose and Helm defaults mount
role configurations with the same paths. When replacing the complete role
configuration, set `connector.plugin-directory` to that role's installation.
For example, the Coordinator on the standard image uses the following setting.

```yaml
connector:
  plugin-directory: /opt/pangrova/lib/coordinator/plugins
```

After installing private connectors and when verifying a relocated release,
the packager reopens the final ordered `classpath.list` for each role in a fresh JVM.
It checks that the host still supplies both the FILE and object-store services
for S3 and OSS. Worker and Standalone also require the local filesystem.
These checks use service discovery and configuration without contacting a bucket.

The separate test executable
`org.pangrova.testing.integration.catalog.PaimonScopedServiceQualification`
extends this qualification to the authoritative catalog's actual private
format-service callbacks. Launch it in the candidate Coordinator role with
the original bundled Paimon provider artifact removed, the compiled
integration-test support on the host classpath, and the complete independently
resolved Paimon plugin runtime directory (including the official
`paimon-core` and its `paimon-codegen-loader` dependency of the pinned release).
The qualification requires the original official core to load from that
private directory, not from the host or a substitute assembly.

For a disposable local PostgreSQL endpoint, configure
`PANGROVA_TEST_PG_URL`, `PANGROVA_TEST_PG_USER`, and
`PANGROVA_TEST_PG_PASSWORD`. The qualification creates and migrates a new
isolated test schema. Without an endpoint it uses the existing Testcontainers
PostgreSQL fixture. Never provide production database or cloud credentials.

```sh
java --add-opens=java.base/java.nio=ALL-UNNAMED \
  -cp "$QUALIFIED_COORDINATOR_TEST_CLASSPATH" \
  org.pangrova.testing.integration.catalog.PaimonScopedServiceQualification \
  "$QUALIFIED_PLUGIN_ROOT" /tmp/pangrova-new-qualification-directory
```

The test uses a real official OSS client against the isolated versioned TLS
fixture, the actual PostgreSQL journal/registration transactions and two
independent plugin inventories. It creates a table and publishes an append,
reopens the original retained data, closes the loader, restores the persisted
publication with a new loader, publishes a second append, and proves both
historical and current values and retained file metadata. The narrow shared
contract includes the public `PaimonAcceptedRequestKind` enum used in the
retained request signature; the Paimon implementation and its SDK stay
private. This probe checks SDK publication independently of Native execution.

To qualify the original issued Worker append adapter in the same controlled
local test JVM, supply the installed Worker plugin root as the third argument.
Use a **separate fresh disposable PostgreSQL database** for this invocation;
the original two-argument qualification remains independent. Neither host
classpath may contain the Paimon implementation or its SDK. This exercises
the existing durable task issuance, real catalog deployment endpoint, scoped
Worker and Coordinator loaders, JVM Arrow batches, SDK-written object receipts,
two original append publications and historical replay. It does not execute
the full Native engine or change the ordinary Worker admission.

`ConnectorQueryAuthority` owns operation admission and drain evidence without
depending on metadata. `.api.metadata.ConnectorMetadataScope` adds retained metadata
and cleanup to the same state-bound query owner. Metadata consumers require that
capability from the exact session authority; they cannot derive it from a query ID
or a raw task-issuance authority. Cleanup retains failed resources for retry and
continues to require closed admission and physical operation drain.

External commit receipts and declarations belong to `.api.commit`. Query-owned
`WriteCommitJournal`, `WriteCommitOutbox`, `WriteCommitEntry`, `WriteCommitFingerprint`
and `JournalWriteException` belong to `persistence-query-api`. The same-connection
`ExecutionTransactionFence` is in `persistence-jdbc-api`, not the Connector API.
`SourceCatalogDeployment`, `SourceTableKey`, `SourceTableState` and `SourceSnapshot`
are standalone API values; the `ManagedSourceCatalog` extension consumes them.
This split preserves the original validation, authority checks and SQL transaction owners.

`ManagedSourceCatalog` reads schema and table names as bounded keyset pages. Every listing
call takes an exclusive cursor plus a page bound, the port fixes `MAX_LISTING_PAGE` and
rejects a bound outside `1..MAX_LISTING_PAGE` before any statement is prepared, and
`schemaExists` is a dedicated single-row read rather than a listing. The PostgreSQL
implementation orders by the stored primary key using the column's own collation, so the
cursor predicate and the `ORDER BY` can never disagree, and it pushes a schema filter into
SQL instead of filtering a materialized list. `LanceCatalogStore` is the only owner that
loops those pages, so a catalog read holds at most one page of names; the SQL-facing
`ConnectorMetadata.listTables` still returns the complete name list to Calcite.

`ConnectorSplitSource.fixed(splits)` snapshots its input, returns at most the positive requested batch
size, and supports idempotent close. `ConnectorBinaryPageCodec` uses **CUSTOM_BINARY**,
not Arrow IPC. It supports null/string/int/long/double/boolean; unsupported values
fail explicitly instead of becoming strings. Decoding rejects wrong format, dimensions,
version, truncation, excessive counts/lengths, invalid UTF-8/booleans and trailing bytes.
Nonempty rows require at least one distinct column name. It borrows the input page; its caller closes that page. Columnar row conversion preserves
binary values as typed array entries because an untyped slice cannot distinguish bytes
from strings. General Arrow encoding remains in Batch Arrow.

Factory compatibility/role negotiation and generic Plugin Runtime extraction remain
separate work. The design diagrams below are conceptual; their version/conflict-management
boxes do not constitute evidence that those target capabilities are implemented.

![// ConnectorFactory - connector factory](../../website/static/img/diagrams/generated/connectors-02-a5448245bc.svg)

For planning, a named table lookup calls the connector's `getTableHandle` and
`getTableMetadata` for that table only. Calcite table-name enumeration calls
`listTables` without loading each table's columns; the name cache is invalidated
after local DDL and expires for changes made by other coordinators. A failed
connector metadata call propagates as a resolution error rather than being
reported as a missing table. Iceberg table-handle lookup loads current catalog
state so an external drop or recreation is visible immediately.

Snapshot selection uses an opaque string token at the Connector SPI boundary.
`ConnectorTableHandle.withTimeTravelSnapshot`, `SnapshotAwareMetadata`, and
`SnapshotPinProvider` all carry that token unchanged; the Coordinator does not
parse or order it. SQL `FOR SYSTEM_TIME` / `FOR SYSTEM_VERSION` remains a numeric
user syntax and converts to the connector token at the handle boundary. Iceberg
and Paimon currently issue canonical decimal snapshot IDs, while Lance uses its
canonical decimal version; each connector validates its own syntax. Snapshot-pin
tag components are hex-encoded so opaque UTF-8 tokens remain delimiter-safe and
safe as Paimon tag file names.

---

## 2. ClassLoader Isolation Design

### 2.1 ClassLoader Hierarchy

![ClassLoader Hierarchy](../../website/static/img/diagrams/generated/connectors-03-38480fcbc0.svg)

### 2.2 PluginClassLoader Implementation

The connector runtime owns class loading, connector factory discovery and plugin
lifecycle. `PluginClassLoader` delegates public contract packages and selected
signature types to the host. `SharedPackagePolicy` in
`org.pangrova.connector.runtime.enums` lists these boundaries. The same
`ConnectorFactoryRegistry` validates providers for the Coordinator and Worker.
Factory API version 4 requires the mandatory `publicQuerySettings` declaration of typed, nonsecret settings
from the installed connector role. Old API 3 plugins must be rebuilt; there is no implicit arbitrary-property or
empty declaration fallback. Iceberg and Paimon can explicitly declare the real native DWIO eager first-stripe
threshold when the selected qualified operator bound covers its original 1 MiB default. Lance declares no such
setting. Each current catalog records its own complete declaration commitment; session requests may select only
exactly authorized, declared rules through their structured catalog setting key. The former unscoped
`connector.eager_first_stripe_threshold_bytes` user key is rejected. A scoped value of `0` disables eager loading.

Factory API version 4 also retains the immutable `ConnectorStorageContract` declaration
before catalog creation. Its route matrix describes validation and binding requirements,
not Native backend availability; the current dispatch and persistent catalog identity
remain unchanged until the deployment-level contract integration is qualified.

The host owns engine `types`, batch, connector, function and streaming contracts.
Protocol sharing covers the AI task lifecycle port, generated v2 wire messages,
their Protobuf runtime and the explicit types in catalog service signatures.
Paimon logical read selections and Lance planning and finalization records must
resolve to the same classes in the plugin and host. Staging checks these
identities on both roles before accepting the isolated artifacts. The compaction
HTTP frame codec stays outside the shared signatures. Query exposes its execution identity, trace context and the
governance column derivation enum. Those types retain host identity when a plugin
bundles its own copy. Shared Common classes are limited to API annotations, the
types used by contract signatures, and their causal exceptions. Common algorithms,
HTTP DTOs and persistence implementations retain plugin-first resolution.

`BROAD`, `NARROW` and `CUSTOM` select additional packages searched on the host
first. `NARROW` includes the data-plane and logging packages. `BROAD` also shares
Guava, Hadoop, Parquet, ORC and Jackson. Package matching honors Java package
boundaries. Private classes resolve from the plugin JARs; only JDK platform classes are available as fallback.

### 2.3 Connector plugin deployment and lifetime

Both server roles read the optional `connector.plugin-directory` setting from their
own deployment configuration. The shipped templates set this path for each role.
A source build without a directory discovers factories on its development classpath. Each immediate child of the configured root is a plugin
installation. Place its provider JAR and its private dependency JARs directly in
that directory. A plugin JAR declares its factory in
`META-INF/services/org.pangrova.connector.api.plugin.ConnectorFactory`.
Deploy only administrator-trusted JARs. External installations currently use the
NARROW shared-package policy and must ship their SDK dependencies.
Recompile external plugins against the same Pangrova release and deploy them with
the Coordinator and Worker. The shared Common concurrency annotations now live
under `org.pangrova.common.concurrency`; private Common classes such as
`org.pangrova.common.validation.Preconditions` remain plugin-local.

At startup, each role builds its own `ConnectorPluginInventory`. The inventory
sorts the installation directories and JARs, allocates one classloader per
installation, and resolves the factory class from that installation. Factory
construction, validation and catalog creation run with the plugin's thread
context classloader. Connector instances can use their defining classloader for
lazy resource lookup. A factory declares its supported process roles. Conflicting
names for a role, incompatible factories, unreadable roots and installations
without a factory abort discovery and close the acquired loaders. To deploy a
connector update, restart the role with its new installation.

Coordinator closes the catalog registry after query drain, then releases the
inventory. Worker closes admission, drains connector leases and shuts down
connectors before releasing the loaders. A Worker close with an active lease
reports the owner still in use. Release that lease and retry shutdown. Standalone
constructs independent inventories through the two role entry points.
Artifact-owned services resolved through the role's leased service API retain
their role inventory until all calls and physical drains have completed, for
both bundled and isolated providers. Closing admission does not release an
active or unsuccessfully drained service; retry shutdown after its original
lease has joined. Isolated providers also retain their private loader.
The explicitly composed issued-Paimon Worker runtime now holds its original
bundled format lease until the catalog declarations and nested page sinks have
drained. Its returned PageSink provider uses the existing invocation scope, so
the columnar capability, physical finish and retryable close retain the
artifact context. Deferred reads of borrowed host authority restore the host
context. Ordinary Worker discovery still does not admit this private format
service, and this change does not qualify an isolated Paimon deployment.
The Coordinator's explicitly installed authoritative Paimon SPI is likewise
owned by a counted bundled-service lease. The existing invocation scope applies
to the exact acquired format interface, including checked SDK errors and
deferred verifier calls. Original append, publication, member, row and
checkpoint callbacks execute in their captured host context. Shutdown closes
the service after the query, module and metadata drains and before the role
inventory; failed drain remains retryable. The host remains responsible for the
existing durable publication and retention decisions.
The run-owned original planning lease follows the same rule in the opposite
direction: its retirement is committed before the plugin join. A format traversal
whose release fails, and one the host abandoned, still retires the counted service
grant, so a broken SDK join cannot pin the connector artifact or leave the
maintenance run unretirable. The ordering violation is reported to that host after
the grant is retired, and an entry still in flight continues to reject close.
The Worker's original Lance planning session applies the same ordering to its
three pins: the Native read owner, the counted format service and the catalog
declaration are all attempted on every close, so a Native owner that has not
joined its SDK read cannot strand the service grant or the declaration. The
session reports that join failure and stays retryable until all three have
joined.

Worker's bounded access-ordered catalog cache retires only idle connector owners.
If an idle retirement returns a retryable runtime failure, a later cache miss
may claim one joined retry of that same owner outside the cache lock. No new
connector is admitted until that retirement actually succeeds; an in-flight
retirement is not entered again or counted as released. Existing catalog leases
continue to use their own retained connectors. Fatal errors and process shutdown
retain the existing explicit drain semantics.

### 2.4 CatalogRegistry Implementation



> **Authoritative definition**: The full `CatalogRegistry` implementation (PostgreSQL persistence, ZooKeeper synchronization, health monitoring, dynamic catalog lifecycle management) is defined in [metadata.md §3.2](./metadata.md). This section describes only the Connector-side integration points.

Note: Catalog registration and lifecycle management are handled uniformly by `MetadataService`/`CatalogRegistry` (see [metadata.md §3.2](./metadata.md)). This section describes the target-state implementation of the Connector-side Catalog registration, table-reference resolution, and plugin loading.

Iceberg table-handle lookup reads the current catalog state for each resolution. A
process-wide time-based table cache cannot make `DROP TABLE` followed immediately by
`CREATE TABLE IF NOT EXISTS` correct when another catalog owner changes the table:
the cached handle could outlive the drop and suppress the create. A selected read
still pins its own immutable metadata and source identity through the query lifecycle.

```java
/**
 * Catalog manager — Connector-side view
 *
 * Note: the Catalog here is Pangrova's Catalog abstraction, not the Iceberg/Paimon Catalog.
 * - Pangrova Catalog: holds a Connector reference, used for SQL three-part table name routing
 * - Iceberg Catalog: org.apache.iceberg.catalog.Catalog, used for Iceberg table management
 *
 * The authoritative CatalogRegistry (07 §3.2) manages:
 *   - Catalog persistence (PostgreSQL) and cross-Coordinator sync (ZooKeeper Watch)
 *   - Catalog lifecycle (CREATING → ACTIVE → DEGRADED → SUSPENDED → DROPPING)
 *   - Health monitoring and dynamic load/unload
 *
 * This Connector-side view shows how ConnectorPluginInventory loads ConnectorFactory
 * instances and how table references are resolved through the Connector SPI.
 * At runtime, CatalogRegistry (07 §3.2) uses its ConnectorHandleFactory (§2.3)
 * for Connector-backed catalogs via loadConnectorCatalog().
 */
// See metadata.md §3.2 for the full CatalogRegistry implementation.
// The config-file-based loadCatalogs() below is the bootstrap path;
// runtime CREATE/DROP CATALOG goes through MetadataService (07 §3.1).
```

---

## 3. Substrait Protocol Abstraction Design

### 3.1 Design Goals

![Protocol Abstraction Goals](../../website/static/img/diagrams/generated/connectors-05-e4151d28e6.svg)

### 3.2 Protocol Layer Architecture

![Protocol Layer Architecture](../../website/static/img/diagrams/generated/connectors-06-2512adf421.svg)

### 3.3 Responsibility Boundary Between the Read Extension and DataSplit

Pangrova's read protocol is split into two layers:

| Layer | Proto Message | Definition Location | Responsibility | Consumer |
|---|---|---|---|---|
| Substrait extension layer | read-extension descriptor (conceptual) | This section (connectors.md) | Table-level read description within the Substrait Plan, used by the Planner for optimization | Calcite Planner → Substrait Converter |
| JNI transport layer | `DataSplit` | canonical v2 `task.proto` (single authority) | Snapshot-pinned generic execution input for one source range, executed directly by Native | Java SplitManager → canonical TaskRequest → Native task parser |

Conversion flow:
![PangrovaReadExtension (table-level, Planner phase)](../../website/static/img/diagrams/generated/connectors-07-599361ec6d.svg)

The following read-extension sketch illustrates an intermediate Planner representation and is not
passed directly to Native. Native receives only canonical `DataSplit` values;
Iceberg/Paimon split fields use the canonical typed DataSplit.file_detail (FileSplitDetail); connector_detail is reserved. The following planner message is conceptual, not the canonical wire schema.

The Coordinator prepares one catalog deployment fingerprint per Paimon or Lance
split enumeration. Each split checks that the deployment is still active
and carries that exact fingerprint into Native.

Java and Native frame exact source identities in the same order. For an external
Iceberg mixed-delete descriptor, the original registration fields precede the
partition count and values. The descriptor still requires its separately admitted
Worker and read lease; a matching digest alone never grants a reader.

```protobuf
/**
 * PangrovaReadExtension — table-level read extension within the Substrait Plan
 *
 * Purpose: in the Planner phase, describes "which version of which table to read"; contains no file-level details
 * Conversion: Java SplitManager expands it into repeated DataSplit
 */
message PangrovaReadExtension {
    string source_id = 1;                    // data source identifier
    string source_type = 2;                  // "iceberg", "paimon"

    // Version info (abstract)
    string version_id = 3;                   // Iceberg: snapshot_id, Paimon: commit_id
    int64 version_timestamp_ms = 4;          // version timestamp

    // Incremental read
    string from_version_id = 5;              // incremental read start (exclusive)
    string to_version_id = 6;               // incremental read end (inclusive, default = version_id)

    // Schema
    int32 schema_version = 7;
    bytes arrow_schema = 8;                  // Schema required by the query

    // Read config
    ReadMode read_mode = 9;
    map<string, string> properties = 10;     // format-specific properties (iceberg.*, paimon.*)
}

enum ReadMode {
    READ_MODE_SNAPSHOT = 0;                  // snapshot read (default)
    READ_MODE_TIME_TRAVEL = 1;              // Time Travel
    READ_MODE_INCREMENTAL = 2;              // incremental read
    READ_MODE_CHANGELOG = 3;                // Changelog read (Paimon)
}
```

### 3.4 Storage Adapter Mapping

The conversion from PangrovaReadExtension (Planner layer) → SplitInfo (execution layer) is performed by the Java SplitManager:

![PangrovaReadExtension → SplitInfo Conversion Mapping](../../website/static/img/diagrams/generated/connectors-09-0523c1826f.svg)

### 3.5 Java SplitManager Conversion Interface

![/**](../../website/static/img/diagrams/generated/connectors-10-09efff5393.svg)

---

## 4. Iceberg Connector Implementation

### 4.1 Module Structure

![pangrova-connector/pangrova-connector-iceberg/](../../website/static/img/diagrams/generated/connectors-11-0c220e0261.svg)

### 4.2 Core Implementation

```java
public class IcebergConnectorFactory implements ConnectorFactory {
    @Override public int apiVersion() { return ConnectorFactoryContract.CURRENT_API_VERSION; }
    @Override public Map<String, PublicQuerySettingSchema.Rule> publicQuerySettings(
            PublicQuerySettingSchema.CatalogResourceBounds selectedOperatorBounds) {
        return selectedOperatorBounds.eagerFirstStripeDeclaration();
    }
    @Override public Set<ConnectorRole> roles() { return Set.of(ConnectorRole.COORDINATOR, ConnectorRole.WORKER); }
    @Override public ConnectorStorageContract storageContract() {
        return new ConnectorStorageContract(getName(), 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.VALIDATE_ONLY,
                WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY));
    }
    @Override public void validateConfiguration(Map<String, String> config) { normalizeCatalogProperties(config); }

    @Override
    public String getName() { return "iceberg"; }

    @Override
    public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
        Configuration hadoopConf = new Configuration();
        config.forEach(hadoopConf::set);
        Catalog catalog = CatalogUtil.loadCatalog(config.get("catalog-impl"), catalogName, config, hadoopConf);
        return new IcebergConnector(catalog, config, context);
    }
}

public class IcebergSplitManager implements ConnectorSplitManager {
    @Override
    public ConnectorSplitSource getSplits(
            ConnectorTransactionHandle transaction, ConnectorSession session,
            ConnectorTableHandle tableHandle, DynamicFilter dynamicFilter, Constraint constraint) {

        IcebergTableHandle icebergTable = (IcebergTableHandle) tableHandle;
        Table table = catalog.loadTable(icebergTable.getTableIdentifier());

        TableScan scan = table.newScan();
        if (constraint.getSummary() != TupleDomain.all()) {
            Expression filter = convertToIcebergExpression(constraint.getSummary());
            scan = scan.filter(filter);
        }
        scan = scan.select(icebergTable.getProjectedColumns());

        if (icebergTable.getSnapshotId().isPresent()) {
            scan = scan.useSnapshot(icebergTable.getSnapshotId().get());
        }

        List<IcebergSplit> splits = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                splits.add(new IcebergSplit(
                    task.file().path().toString(), task.start(), task.length(),
                    task.file().format(), task.residual(), task.deletes()));
            }
        }
        return ConnectorSplitSource.fixed(splits);
    }
}
```

Each Iceberg scan prepares column mappings once against its selected schema.
The immutable mappings include historical names and UNKNOWN fields that the
Native reader must materialize as NULL. File scan tasks share those mappings
alongside their own residual predicate and delete receipts.

---

### 4.3 Managed Lance connector

`pangrova-connector-lance` serves managed Lance datasets from a connector-owned warehouse
(local `file:///` or `s3://`). It records catalog identity, tenant scope, table UUID,
revision, schema fingerprint, and publication evidence in the shared metadata authority and
never opens a JDBC connection. Reads are snapshot-pinned and verified against the Native
manifest; writes use the Native publication barrier with abort and format/base-version
fencing. `UPDATE`, `DELETE`, `MERGE`, column DDL, views, system tables, and maintenance are
not declared. Configuration and the full capability matrix are in
[Lance](../getting-started/connectors/lance.md).

Recorded maintenance selects storage from its original admitted table identity.
Local `file:///` and S3 selections are not OSS requests; only canonical OSS
selections use the qualified original OSS maintenance authority. No scheme is
translated, and this routing does not expand the declared capability matrix.

## 5. Extension Point Design

### 5.1 Extension Point Overview

| Extension Point | Location | Responsibility | Extension Method |
|--------|------|------|----------|
| Storage Adapter (Java) | pangrova-connector-{format}/ | Maps storage-specific metadata to PangrovaReadExtension | Implement the StorageAdapter interface |
| File Format Reader (C++) | pangrova-velox/src/engine/ | Reads Parquet and Lance data files and Iceberg Avro manifests | Implement the format-specific Native reader |
| Delete Handler (C++) | pangrova-velox/src/engine/delete/ | Handles different types of delete files | Implement the DeleteHandler interface |
| TableMaintenance (Java, internal) | pangrova-table / Coordinator | Async compaction, orphan cleanup, snapshot expiration | Coordinator adapts the existing connector maintenance procedures; see [streaming.md §2.9](./streaming.md) |
| Properties Handler | properties map in protocol | Passes format-specific metadata | Convention-based key prefix |

**Write SPI boundary.**

`ConnectorPageSinkProvider` and `ConnectorPageSink` are the canonical connector write SPI.
The Worker `NativeWriteExecutor` appends columnar batches and obtains a staged metadata
fragment with `finishWithMetadata()`; the Coordinator publishes it with
`ConnectorMetadata.finishDistributedWrite()`. CDC stages admitted ranges using
`BoundCdcPageSinkWriter` and publishes their fragments through the same connector commit
contract and the durable write journal.

Connector implementations import `RowMutationAction` and `NativeDatasetSchemaProfile`
from `org.pangrova.connector.api.enums`. Use `RowMutationAction.code()` for the row action
carried by a write. `NativeDatasetSchemaProfile` identifies the declared schema semantics.
The same package owns `DeleteMutationMode` and `MergeMutationMode`. The planner and
coordinator use the table handle’s declared modes to choose the physical input for each write.
The shared `org.pangrova.common.enums.CdcTargetKind` interprets the `cdc.target.kind`
property for stream definitions and event tables. The catalog proxy exposes
`RealtimeCdcTableInitialization` and `RealtimeCdcWriteMetadata` independently
when the connector implements them. The same scoped metadata instance
allocates and publishes each batch. The Coordinator persists source and
stream properties as JSON objects with string values and sorted keys.
This preserves the source identity across lifecycle changes and lets the
PostgreSQL file custody check verify the exact event declaration.

**Relationship between ClassLoader isolation and the Native layer**: Java ClassLoader isolation applies only to Java-layer Connector plugins (metadata, Split planning, transaction management). The Native-layer DataSourceFactory is registered by the `connector_type` string (such as `"iceberg"`, `"paimon"`); it is a global, stateless format reader and is not affected by Java ClassLoader isolation. When multiple Connectors need to read the Parquet format, the Native layer shares the same `ParquetFormatReader` instance and distinguishes the semantics of different lakehouse formats via `SplitInfo.connector_info` (oneof) (such as Iceberg Delete File handling vs Paimon LSM Merge). Therefore, Java-layer ClassLoader isolation and Native-layer DataSourceFactory registration are two independent dimensions that do not interfere with each other.

### 5.2 Properties Key Specification

#### 5.2.1 Naming Conventions

All Properties Keys must follow the `{namespace}.{category}.{name}` three-part naming scheme:

```
• iceberg.* : Iceberg-specific properties
• paimon.*  : Paimon-specific properties
• hudi.*    : reserved for the planned Hudi Connector
• pangrova.*  : Pangrova internal properties
```

#### 5.2.2 SplitInfo.extensions Key Specification

`SplitInfo.extensions` (defined in native-execution.md §5.3) is used to pass Connector-specific extension metadata. Keys must use a Connector prefix; bare keys without a prefix are forbidden.

| Key Format | Value Type | Description | Example |
|----------|--------|------|------|
| `{connector}.encryption.key_id` | bytes | encryption key ID | `iceberg.encryption.key_id` |
| `{connector}.compression.codec` | bytes (UTF-8) | compression codec | `paimon.compression.codec` |
| `{connector}.cache.hint` | bytes (UTF-8) | cache hint | `iceberg.cache.hint` = `"hot"` |
| `pangrova.io.coalesce_threshold` | bytes (int64 LE) | I/O coalesce threshold | overrides the default coalescing policy |
| `pangrova.io.prefetch_size` | bytes (int64 LE) | prefetch size | overrides the default prefetch policy |

Rules:
- A Key must be prefixed with a registered Connector name or `pangrova`
- The value type is uniformly `bytes`; the encoding is determined by the Key semantics (UTF-8 string / int64 LE / raw bytes)
- New Keys must be registered in this table; Connector implementations must not define unregistered Keys on their own
- When the Native layer encounters an unrecognized Key, it ignores it (without erroring), ensuring forward compatibility

#### 5.2.3 Read-Extension Properties Key Specification

The read-extension properties map (defined in §3.3 of this document) passes format-specific properties during the Planner phase.

| Key | Value | Consumer | Description |
|-----|-----|--------|------|
| `iceberg.merge_on_read` | `"true"` / `"false"` | IcebergSplitConverter | whether to enable MOR reads |
| `paimon.merge.engine` | `"deduplicate"` / `"partial_update"` / `"aggregation"` | PaimonSplitConverter | Merge Engine type |
| `paimon.changelog.producer` | `"none"` / `"input"` / `"lookup"` / `"full_compaction"` | PaimonSplitConverter | Changelog Producer type |
| `pangrova.read.sample_ratio` | `"0.01"` ~ `"1.0"` | SplitManager | sampling read ratio |

Rules:
- A Key must be prefixed with a Connector name or `pangrova`
- The value type is uniformly `string` (map<string, string>)
- New Keys must be registered in this table

### 5.4 Extension point status

Every extension family must end in one explicit state: **wired** (a production
`ServiceLoader` site or explicit construction on a reachable path), **test-only**,
**descriptor-only**, **zero-provider**, **zero-impl**, or **unwired**.
`.pangrova/modules.yaml` declares providers per artifact and
`ModuleDependencyPropertyTest` fails when descriptors and declared families diverge.
"Future extension" is not an acceptable resting state: a descriptor with no
production loader must be wired or deleted, and a registered provider that no
production caller reaches must not be described as supported.

---

## 6. Federated Query Design

### 6.1 Federation Query Architecture

![Federation Query Architecture](../../website/static/img/diagrams/generated/connectors-14-174ddd2c7d.svg)

### 6.2 Connector Type Classification

![Connector Type Classification](../../website/static/img/diagrams/generated/connectors-15-b18cd8e136.svg)

### 6.3 Cross-Source Join Optimization

![Cross-Source Join Optimization](../../website/static/img/diagrams/generated/connectors-16-74332bf683.svg)

### 6.4 Federation Query Execution Flow

![Federation Query Execution Flow](../../website/static/img/diagrams/generated/connectors-17-3e8b960cef.svg)

---



## 7. Observability Integration

This section defines the metrics and tracing integration points for the connector layer. For the full observability design, see [observability.md](./observability.md).

### 7.1 Metrics

| Metric | Source Component | Description |
|--------|-----------------|-------------|
| `pangrova.connector.splits.generated` | ConnectorSplitManager | Splits generated per query |
| `pangrova.connector.metadata.latency` | ConnectorMetadata | Metadata operation latency |
| `pangrova.connector.pagesource.bytes` | ConnectorPageSource | Bytes read through page source |
| `pangrova.connector.pagesink.bytes` | ConnectorPageSink | Bytes written through page sink |

### 7.2 Tracing Spans

Connector operations are children of the `query.optimize` and `task.execute` spans defined in [14 §8.2](./observability.md):

- `connector.getSplits` — Split generation (child of `query.schedule`)
- `connector.getMetadata` — Metadata resolution (child of `query.optimize`)
- `connector.readPage` — Page source read (child of `native.execute`)

### 7.3 Log Events

- Plugin load/unload events (INFO)
- Connector health check failures (WARN)
- ClassLoader isolation violations (ERROR)

See [14 §7](./observability.md) for structured logging format.

---

## REST Catalog API (v1)

Pangrova serves a read and browse surface of the open table format REST Catalog
specification (v1). A table whose connector publishes an Iceberg metadata document is
served in the Iceberg shape, so the official Iceberg REST client can load it and read its
metadata file; table commits are not served, so write-oriented REST catalog clients
cannot use this API as their catalog. See
[REST Catalog API](../getting-started/clients/rest-catalog-api.md) for the response
shapes and the advertised endpoint list.

### Endpoints

| Path | Method | Description |
|------|--------|-------------|
| `/v1/config` | GET | Catalog configuration and the advertised endpoint list |
| `/v1/oauth/tokens` | POST | Rejected: Pangrova mints no catalog access tokens |
| `/v1/namespaces` | GET/POST | List/Create namespaces |
| `/v1/namespaces/{ns}` | GET/HEAD/DELETE | Namespace CRUD |
| `/v1/namespaces/{ns}/properties` | POST | Update namespace properties |
| `/v1/namespaces/{ns}/tables` | GET/POST | List/Create tables |
| `/v1/namespaces/{ns}/tables/{t}` | GET/HEAD/DELETE | Table read/existence/drop |
| `/v1/namespaces/{ns}/views` | GET | List views |

Table commit, rename, register, credential vending, metrics reporting and scan planning
are not served and are therefore absent from the advertised endpoint list.

### Authentication

Callers present a bearer token issued by the configured identity provider. The
Coordinator verifies those tokens and holds no signing authority, so
`/v1/oauth/tokens` answers `501` rather than issuing a token no request could use.

### Namespace Mapping

| REST Catalog | Pangrova |
|-------------|--------|
| Top-level namespace | Catalog |
| Second-level namespace | Schema |
| Table within namespace | Table within catalog.schema |

### Client Configuration

An official Iceberg REST client configured with a static token reads this API:

```
type: rest
uri: http://coordinator:8080
token: <bearer token from the identity provider>
```

---

## 8. Connector query lifetime and admission

Connector reads are admitted through the authority issued by the Coordinator query
creation owner. The authority binds the query state machine to one
`TaskIdentityRegistry.Scope`; session copies preserve that object. A query identifier
or session property cannot create a read lifetime.

- The authority is indexed before compilation. A selected catalog lookup retains an
  operation permit, retains the original authenticated metadata instance before
  `BEGIN`, and keeps a failed `BEGIN` instance for cleanup. Catalog `BEGIN` is
  single-flight. Schema discovery without an issued query stays metadata-only and
  registers no splits or readers.
- Cleanup requires closed admission plus drain of the exact Scope's issued tasks and
  operations. The drain check claims cleanup and is not a read-only status query.
  Metadata cleanup traverses retained instances outside locks; successful instances
  are released once, failed instances stay retryable. Pending terminal transitions
  reject new operations but are not physical-drain evidence.
- Paimon retains selected SDK tables, splits, and readers in the same query Scope.
  A reader owns its operation permit until the SDK reader close succeeds. The first
  read binding is frozen per table; changing an explicit snapshot or schema selector
  fails instead of silently repinning. Reusing the exact historical bound handle,
  including its historical schema, remains valid; limit-only variation preserves the
  source. Multiple historical occurrences of one table in a single query remain
  unsupported.
- Connector shutdown seals admission before checking readers and incomplete SDK
  binding resolutions. A rejected close retains ownership and leaves the catalog open
  for retry after real I/O exits. Diagnostics expose only pending split and active
  reader counts, never mutable registries or SDK handles.
