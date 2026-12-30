---
title: "Lance"
description: "Managed Lance Dataset connector: warehouse configuration, reads, writes, snapshots, and limits"
---

# Lance

The Lance connector exposes managed [Lance](https://lance.org/) datasets as
Pangrova tables. Lance files and manifests live in a connector-owned warehouse, while table
identity, tenant scope, revisions, and publication evidence live in Pangrova's shared metadata
authority. The connector never opens its own JDBC connection.

> **Status.** The adapter supports catalog/schema/table creation, snapshot-pinned reads,
> `INSERT`, `INSERT OVERWRITE`, distributed writes with abort, and time travel to a published
> version. Published column DDL requires ordinary managed S3. Stable-row DELETE uses an
> ordinary table on S3 or a separately qualified OSS deployment. Both require exact
> revision receipts and two independent Workers. `MERGE`, `UPDATE` and `COMPACT` require qualified
> Worker deployments and have additional snapshot restrictions. Views and
> system tables are unavailable. See the
> [Lance compatibility matrix](lance-compatibility.md) for pinned SDK and file-format boundaries.
> The ordinary managed writer uses V2.0 file encoding. `MAP` columns, including Maps
> nested in arrays or rows, are rejected at CREATE and write allocation because
> the pinned SDK cannot encode their dataset schema.

The packaged Lance SDK enables its S3 provider for dataset operations. Workers pass the storage settings captured for the catalog revision when opening and writing S3 datasets.

For the first ordinary scalar `INSERT` into an empty managed table on versioned S3, configure the
[Worker receipt channel](../../configuration/security.md#private-native-file-receipts) and grant the
task enough spill space for its bounded data files. Each Worker reports the exact versions of
its closed data and transaction files. The Coordinator checks the elected attempts and their
files against MetaServer, then registers one Native preparation on an active winning Worker.

The selected Worker reopens the original preparation over that private channel and returns the
SDK transaction and manifest. The Coordinator writes them in that order and verifies each exact
object version and SHA-256 before submitting the journaled publication to MetaServer. A Worker
acknowledgement alone cannot publish the table. If the command reply is lost, the Coordinator
can proceed only with the same verified, sealed pair. An unresolved preparation must not be
redispatched.

A later ordinary `INSERT` must reopen the exact parent manifest recorded by MetaServer. The
Coordinator reads the original table declaration, current version, cumulative row count and
manifest receipt together. The Lance connector reconstructs the table handle and checks its
digest before allocating the append. Each elected task must reference the same object version
and digest. A missing version, changed parent or recreated table blocks the write. A successful
append advances both the version and head revision once and adds the elected rows to the total.

### Physical cleanup after commit or abort

For a transaction sidecar on versioned S3, the Worker records the version ID returned by its
successful PUT. Preparation reads that version and verifies the winning bytes. After the
publication or abort barrier, cleanup can delete that exact version once all prepare calls
have drained and the catalog releases the object. The Worker confirms the version is absent
before PostgreSQL records deletion of that version. The receipt covers only the recorded
version ID. If S3 accepted an earlier PUT whose reply was lost, a transport retry can create
another version. Cleanup retains every unreported generation. Newer replacements and delete
markers remain in place.
A denied or unconfirmed request leaves its batch in `DELETING` for replay.

PostgreSQL retains cleanup candidates whose registration records only the path, byte length,
and purpose. This includes unpublished objects after abort and transaction sidecars after
publication. A replacement can have the same length, and an S3 delete marker can conceal a
live version. Operators can query `managed_source_cleanup_holds` by execution or fingerprint
for the retained paths and the reason `MISSING_STORAGE_GENERATION`. Published snapshots,
including inherited files, remain readable under their original membership.

## Prerequisites

- A Native runtime with Lance FFI support. Build it with
  `./pangrova-velox/bin/build-native.sh`; a Java-only deployment cannot read or
  write Lance datasets.
- The shared metadata authority required by the deployment. The connector validates catalog
  and tenant identity against it and rejects connector-level `jdbc.*` properties.
- A writable warehouse location reachable by every Worker that executes the query.

## Register a catalog

```sql
CREATE CATALOG lake_lance
USING lance
WITH (
  'warehouse' = 's3://analytics-lance/warehouse'
);
```

Local deployments can use an absolute path or a canonical `file:///` URI:

```sql
CREATE CATALOG local_lance
USING lance
WITH (
  'warehouse' = 'file:///var/lib/pangrova/lance-warehouse'
);
```

A per-catalog YAML reference may be kept in `${PANGROVA_CONF_DIR}/catalog/<name>.yml`, but
automatic startup registration is not active. The filename does not create a runtime
catalog.

```yaml
connector: lance
properties:
  warehouse: "s3://analytics-lance/warehouse"
```

### Warehouse validation

| Rule | Behavior |
|---|---|
| Required | The warehouse must be present and non-blank |
| Schemes | `s3://` with a bucket, `file:///` with an absolute path, or an absolute normalized local path |
| Rejected forms | Relative or non-normalized paths, `file:/`, `%`-escaped values, query strings, fragments, and user-info |
| Connector JDBC | `jdbc.url`, `jdbc.user`, and `jdbc.password` are rejected; the shared metadata authority is mandatory |
| Length | At most 8192 characters |

A trailing slash is removed before table paths are allocated. The catalog name, table name,
tenant, table UUID, and dataset URI form the durable identity; a dropped-and-recreated table
is a different incarnation even when it reuses the same name.

## Ownership and data import

`CREATE TABLE` always allocates a new managed dataset inside the configured catalog
warehouse. Table properties `location` and `external` are not supported: they
cannot attach an existing Lance dataset or change ownership. For a separately
qualified read-only OSS dataset, use explicit registration.

### Query an observed OSS version

Use a Lance catalog with an independent `external_read_root`, such as
`oss://source-bucket/external`. Configure its TLS endpoint, region, addressing
mode and tenant secret references under `external.storage.oss.*`. Keep this
root separate from the managed warehouse. Register a dataset directory and
an explicit positive SDK version.

```sql
REGISTER TABLE lake_lance.sales.events
LOCATION 'oss://source-bucket/external/events.lance' VERSION 1;
```

MetaServer checks the active Lance catalog and tenant for each operation.
`REGISTER TABLE` requires `CREATE_TABLE` over the schema and `UNREGISTER TABLE`
requires `ALTER` over the schema. A grant for a single table name cannot
authorize a replacement registration. Reading the dataset requires separate
`SELECT` authorization.

The Coordinator requires a signed `LANCE_OSS_EXTERNAL_REGISTRATION` release
with the `OSS` cohort. Supply its trust key, release and positive total
observation byte grant through `--external-lance-trust-key`,
`--external-lance-release` and `--external-lance-observation-budget`.
Each option takes an absolute file path. The budget covers the original
observation and an independent reread of the exact object versions.
Include the transaction file when the manifest names one. Registration
verifies it alongside the manifest and data. A subsequent scan needs
only the registered manifest and data versions.
Registration alone grants no SQL data access.

Before querying, enroll the independent `LANCE_V241_OSS_READ` Dataset role on
the Coordinator and original Worker. The Worker uses phased startup with
`--dataset-await-signed-release=LANCE_V241_OSS_READ`. Its signed
`LANCE:EXTERNAL_V241_READ_V1:<report SHA-256>` cohort binds a single catalog
revision, tenant, active registration, immutable evidence digest, original
object versions and Worker incarnation. The Worker rechecks the actual
issued task over authenticated transport before resolving credentials.
Replacing that Worker requires a fresh signed report.

```sql
SELECT id FROM lake_lance.sales.events;
UNREGISTER TABLE lake_lance.sales.events;
```

The read profile accepts one plain, nonempty fragment with one DATA file,
up to 1,048,576 physical rows and 256 named top-level columns. Supported
physical types map to BOOLEAN, INTEGER, BIGINT, DOUBLE and VARCHAR. It
requires a named value projection. Indexes, deletion files, overlays,
external bases, Blobs, joins across sources and write or export plans
are outside this profile. Both the SDK and the Worker use the observed
manifest and DATA version IDs. The Coordinator uses the selected manifest's
ordinary row count for query costing only, never as a substitute for an exact
COUNT or the original scan. Other table statistics remain unknown.
A missing original fails the read even if a newer object exists at the same key. Unregistering closes ordinary reads
without deleting any provider version. The external owner controls retention.
A replacement registration requires a new read qualification.

### Copy into a managed table

To copy data from a table already readable through a registered Pangrova catalog,
use CTAS into a new managed Lance table. For a versioned source, select the exact
snapshot when supported by its connector:

```sql
CREATE TABLE lake_lance.sales.orders_copy AS
SELECT * FROM lake_lance.sales.orders FOR SYSTEM_VERSION AS OF 42;
```

The target is an independent managed dataset, not an alias or ownership transfer
of the source. Source retention and snapshot availability still apply while the
copy is running. CTAS from an unregistered external Lance URI is not supported.

## Reading data

```sql
SELECT region, COUNT(*) AS orders
FROM lake_lance.sales.orders
GROUP BY region;
```

- SQL scans skip partitions with zero physical rows or an exact visible row count of zero.
  Every page still contributes to manifest coverage and row-count checks.
- Every scan is pinned to one catalog version. Splits and metadata for the query resolve the
  same hidden publication evidence, including the dataset manifest digest.
- The Native control plane validates the physical manifest and schema fingerprint before a
  historical snapshot is used.
- Row count comes from the durable table state. Column statistics are not published by this
  adapter, so the optimizer must not infer them.
- Reads fail closed when the table incarnation was dropped or replaced after the snapshot
  was selected.

### Reading nested values on versioned S3

In an ordinary managed V2.0 table, qualify a struct field with the
table alias. Array indexes start at one. For example, if `payload` is
`STRUCT(city VARCHAR, score INT)` and `nums` is `ARRAY(INT)`, use

```sql
SELECT r.nums[2], r.payload.city, r.id, r.nums[1]
FROM lake_lance.sales.records AS r
WHERE r.payload.score >= 4
ORDER BY r.id;
```

The filter and array indexing in this query use the complete nested
columns. A null array element remains null in the result. To read a
historical version, place `FOR VERSION AS OF 1` before `AS r`.

For a direct projection over an exact partition scan, the SDK can read
individual fields of a struct. This query reads `score` once per input
row and returns it twice, without requesting the sibling `city` column.

```sql
SELECT r.payload.score AS a, r.id, r.payload.score AS b
FROM lake_lance.sales.records AS r;
```

The scan still verifies the original schema and storage receipts. A
projection that also returns the whole struct keeps every child. A filter, sort or
computed expression between projection and scan keeps the complete input.
Storage read-ahead may include bytes adjacent to the selected columns.

When a `CASE` returns a named row, field access applies to the selected
branch. For example, this query returns `101` for a record with `id = 1`
and `score = 4`, and `202` for `id = 2` and `score = 1`.

```sql
SELECT g.item.adjusted_id
FROM (
  SELECT r.id, CASE
    WHEN r.payload.score >= 4 THEN ROW(adjusted_id => r.id + 100, city => r.payload.city)
    ELSE ROW(adjusted_id => r.id + 200, city => r.payload.city)
  END AS item
  FROM lake_lance.sales.records AS r
) AS g
ORDER BY g.id;
```

### Reading rows in a specified order

Use `STABLE_TAKE` on a published ordinary S3 snapshot if you already know
its stable logical row IDs. The official Lance SDK exposes these as
`_rowid` when scanning with row IDs enabled. A business key and a physical
row address are separate values. Tables with vector columns, managed
blobs or real-time declarations are outside this read mode.

```sql
SELECT id, score, STABLE_TAKE(ARRAY[3, 0, 3, 5]) AS pos
FROM lake_lance.sales.records FOR VERSION AS OF 5
ORDER BY pos;
```

The final column is the one-based position in your request. If rows 3
and 5 are visible and row 0 is missing, the result has positions 1, 3
and 4. Repeated IDs repeat the row. Deleted, unavailable and policy-hidden
rows leave gaps. The query applies normal SELECT permissions, row filters
and column masks.

Use one table, a positive version number, distinct column names and one
final `STABLE_TAKE` expression with a unique alias. Order by that alias
ascending. The array accepts 1 through 4,096 integer literals in the range
0 through 9,223,372,036,854,775,807. Clients can also bind individual
IDs as integers using `ARRAY[?, ?, ?]`. This form rejects other clauses
such as `LIMIT`, table aliases and computed columns. It scans the authorized snapshot and
joins its stable IDs with the requested positions. Its read cost depends
on the snapshot size.

### Time travel

```sql
SELECT *
FROM lake_lance.sales.orders
FOR SYSTEM_VERSION AS OF 42;
```

The requested version must be positive and must resolve to a published manifest with the
same table UUID, dataset URI, and schema fingerprint. Version 0 is the internal EMPTY snapshot for a created but unwritten table; an explicit SQL time-travel version must be positive.

For a managed OSS publication, the task journal retains the exact storage-scope
digest from the selected V2 manifest and the catalog revision that accepted it.
The Coordinator checks the same identity when issuing a task. A changed
catalog revision requires a new authorization before a Worker can read it.

## Writing data

```sql
CREATE TABLE lake_lance.sales.orders (
  order_id BIGINT,
  region   VARCHAR,
  amount   DECIMAL(18, 2)
);

INSERT INTO lake_lance.sales.orders VALUES (1, 'eu', 42.50);

INSERT OVERWRITE lake_lance.sales.orders
SELECT * FROM lake_iceberg.sales.orders;
```

| Operation | Support | Notes |
|---|---|---|
| `CREATE TABLE` | Yes | Requires exact ordered typed columns; the schema fingerprint is recorded |
| `INSERT` | Yes | Appends a new dataset version through the Native write path |
| `INSERT OVERWRITE` | Yes | Replaces table contents with a new version |
| Distributed write commit | Yes | Reserved through the shared authority, finalized through the Native publication barrier, and idempotent per attempt |
| Abort | Yes | An uncommitted attempt can be aborted with its exact durable journal context |
| `DELETE` | Conditional | Published ordinary S3 tables and separately qualified OSS targets with bounded snapshots and stable IDs |
| Insert-only `MERGE` | Conditional | Published ordinary S3 target with independent source and target reads |
| `UPDATE` and matched `MERGE` | Conditional | Bounded replacements on published ordinary scalar S3 tables with no index or one eligible B-tree, or independently qualified unindexed OSS targets |
| Column DDL before the first write | Yes | ADD, DROP, RENAME and exact CHANGE TYPE |
| Published column DDL | Conditional | RENAME, DROP, nullable scalar ADD and bounded INTEGER to BIGINT on exact managed S3 snapshots |
| Views | No | View creation and replacement are unsupported |
| Maintenance | Conditional | `COMPACT` requires an independently qualified Worker deployment. `OPTIMIZE`, `VACUUM`, and local connector procedures are unavailable |
| System tables | No | `$snapshots`, `$files`, and similar suffixes are not served |

If PostgreSQL loses the commit reply for a maintenance object receipt,
the host reopens that reservation under the current authorization. It
accepts only the exact version returned by the original upload. The
Worker must still verify the stored bytes. A missing or different receipt
stops publication without another upload.

For `COMPACT` on a published ordinary S3 table, the connector checks the
current snapshot against its accepted manifest and data inventory. The
deployment must authorize that catalog, tenant and Worker fleet. An absent
seal or deployment prevents a rewrite. Managed Blob and realtime event
tables are outside this route.

The Coordinator limits the run to the earlier of the configured timeout
and the initial execution lease expiry. Renewals do not extend that deadline.
When the signed producer and observer qualify for BTree remapping, planning
requires the accepted BTree coverage for the exact source snapshot.
The single rewrite group must retain the same field and exact object
inventory throughout execution. One physical B-tree segment can be remapped
directly. For three segments of one fully covered B-tree, the SDK must be
able to compact the entire table in one group within the original limits.
The producer builds one new B-tree over the verified compacted files.
The independent observer checks every original segment and compares the
stable row IDs and nullable keys against the new index and data before
publication. The previous snapshot keeps its three original segments.

Partial coverage, a different set of segments or an unqualified finalizer
prevents publication. To serve indexed equality queries on the compacted
snapshot, enroll a reader for a single segment.

You can run `COMPACT` again on the resulting single-fragment table. The
planner reopens the accepted index files and checks the original producer
and observer receipts. If the SDK finds no rewrite work, the run records
`SKIPPED` and the snapshot stays unchanged. A blocked source budget fails
the run.

### Inserting missing rows on versioned S3

For a published ordinary table, use a single unconditional `WHEN NOT MATCHED`
clause to append source rows whose keys are absent in the selected target version.

```sql
MERGE INTO lake_lance.sales.records t
USING lake_lance.sales.changes s ON t.id = s.id
WHEN NOT MATCHED THEN INSERT (id, score, payload)
VALUES (s.id, s.score, s.payload);
```

The deployment must authorize both table reads and the ordinary Native
writer. The read stages deliver the selected rows through the exchange.
A single writer performs the anti join and appends the unmatched rows.
Existing rows keep their values and stable IDs. Supply distinct source
keys if you need one new row per key. The statement does not deduplicate
the source or update matched rows.

### Updating rows on versioned S3

On a published ordinary scalar table with stable row IDs, you can update
matching rows or update matches and insert new rows in a single commit.
Use one source row per matching target row.

```sql
UPDATE lake_lance.sales.records
SET score = score + 10 WHERE id = 20;

MERGE INTO lake_lance.sales.records t
USING lake_lance.sales.changes s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET score = s.score, payload = s.payload
WHEN NOT MATCHED THEN INSERT (id, score, payload)
VALUES (s.id, s.score, s.payload);
```

Each updated row keeps its original logical ID. Only inserted rows consume new
IDs. The affected count includes both groups. A previous version keeps its
original values. With a single matched update you can add a match condition.
When combining an update and an insert, use unconditional actions and a
versioned source. Ambiguous matches, matched deletes, unpinned inputs and
changes to the accepted target version fail the write.

An `UPDATE` that matches no rows still publishes a new version of a
previously published table. This also applies after deleting the last
row. The visible rows and their logical IDs stay unchanged. A subsequent
insert consumes fresh IDs, including when a `MERGE` inserts into the
empty snapshot.

The target must have an exact S3 manifest revision and inline row lineage.
This path accepts up to 4,096 affected rows per statement, 256 affected
parent fragments and 1,048,576 physical rows in the parent. The ordinary
file and metadata limits still apply. A single directly published BIGINT
B-tree with full coverage is eligible under the [index rules below](#rewriting-rows-after-a-b-tree-build).
Other indexed tables, vector columns, managed Blobs and realtime tables
are outside this path.

For a versioned OSS target, use an unindexed ordinary scalar table with
exact object retention. Configure the Coordinator with
`--lance-oss-stable-mutation-trust-key` and `--lance-oss-stable-mutation-release`.
Install the same two mutation options on the target Worker. Also install the
independently signed `LANCE_OSS_SELECTED_PARTITION_READ` role through
`--dataset-trust-key` and `--dataset-release` on both processes. Use
`--dataset-coordinator-artifact` and `--dataset-await-signed-release` on the
Worker to bind the release to the new process incarnation. The reader and
writer must cover the same release artifacts. Publish the mutation proof
before completing the staged reader startup.

The signed evidence must cover the tenant, catalog, target table generation,
physical schema, storage scope, operation and live Worker incarnation.
Qualify `UPDATE` and matched `MERGE` separately. An overwrite signature or a
training reader signature cannot authorize these writes. The target and any
source still require their own read authorization. A missing exact object
version or a changed parent prevents publication. The reader is limited to
the current target of the authorized mutation execution. These roles confer
no general SQL `SELECT`, stable TAKE, `CREATE TABLE` or `INSERT` on OSS.

A training Dataset may retain an accepted ordinary OSS publication only
within the original managed Lance warehouse. Both acquisition by publication
and revalidation by table version check the owner and the sealed storage
route. The hold preserves the selected objects. Reading them still requires
the separately signed Dataset reader.
Use an independently readable source for `MERGE`.

### Replacing all rows on versioned S3

For an ordinary scalar table, use `INSERT OVERWRITE` with a complete set of
replacement rows. The catalog checks the exact previous version at commit.
The new version references only the replacement files. Older versions
remain readable with `FOR VERSION AS OF`. The SDK assigns new field and row
IDs even when a replacement has the same business key. An append to the
replacement preserves these newly allocated IDs. This procedure does not
apply to indexed datasets, vectors, managed Blobs or realtime event tables.

On both S3 and OSS, a whole-table replacement allocates fresh row IDs.
Permission to replace an OSS table therefore cannot authorize the engine
to implement a row-level `DELETE`, `UPDATE` or matched `MERGE` through an
overwrite. See [deleting rows](#deleting-rows) for the required read and mutation grants.

### Managed Blob v2 on S3

Declare a single logical Blob column on a managed, versioned S3 dataset.
Both properties are required. The two fields of the struct must be named
`data` and `uri`, in that order. Other struct columns do not acquire Blob
semantics.

```sql
CREATE TABLE lake_lance.sales.assets (
  id BIGINT,
  payload STRUCT(data VARBINARY, uri VARCHAR)
) WITH (
  'lance.blob.managed' = 'true',
  'lance.blob.column.payload' = 'true'
);
```

New managed Blob writes require the extent-pack publication profile (P2).
Stop after the version-zero definition and complete source-scoped enrollment
below before submitting the first INSERT. The example uses the original
explicit managed declaration; ordinary CREATE TABLE AS SELECT does not
carry these Blob properties and is unchanged.

```sql
INSERT INTO lake_lance.sales.assets
SELECT CAST(101 AS BIGINT), ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR));
```

Use a plain, unpartitioned `INSERT`. The Worker sends the original Arrow
values to the official writer. The SDK chooses placement in file format
2.2. An empty binary value is a present object of length zero. A null
struct is SQL NULL. A present struct with missing data or an external URI
is rejected. A failed write does not advance the accepted version.

Historical legacy publications and already-issued legacy recovery retain
the original 4,096-row bound. The Worker enforces a 16 MiB batch limit
including Arrow overhead. A statement can stage up to
16 Arrow objects, 8 MiB each and 16 MiB in total. The existing snapshot,
staged input and output must each meet their corresponding object and byte
budgets. Overwrite, row mutations and schema changes are unavailable for
this profile.

Every new managed Blob write requires an independently signed, source-scoped
extent-pack (P2) release under the original managed publication owner. The
source implements three distinct P2 origins under that owner:

- Direct CREATE uses a real allocated version-zero definition and the
  original CREATE reservation. The first accepted version is 1, with no
  parent pack or fabricated accepted parent. Its initial bounds remain
  4,096 rows, 256 data/media members and 256 MiB of data/media bytes;
  the original input, stage and pack budgets also apply.
- First conversion from an accepted legacy snapshot reopens its complete
  bounded legacy membership within the original 4,096-row cumulative
  conversion limit. Only original eager inputs are admitted for the first
  conversion; retained media and FILE writes require an accepted P2 parent.
  A previously issued, durably enrolled legacy (P1)
  stage is recoverable only as that exact original attempt; a new P1
  stage cannot be issued.
- Typed APPEND reopens its exact accepted extent parent, with the same
  stable source scope and an actual prior pack receipt.

All three use the existing journal, preparation and publication CAS.
The producer's transaction binds its actual Worker incarnation; an
independent observer must be another currently qualified process. The
producer freezes the original prefix receipts before sealing the exact
versioned extent pack. After the producer stage retires, an independent
observer reopens that pack and the applicable original evidence before publication. The original
current definition or accepted parent and signed Worker cohort must be
admitted before issuing write tasks, opening a retained source or issuing
storage work. These are checked again
against the durable original publication reservation. A missing, stale or
mismatched qualification rejects the new write; it never selects P1 as a
fallback. An empty version-zero table definition may still be allocated
before its exact source is independently qualified. Historical P1 reads
continue under their original exact owner. No release is installed by
default, and source or component tests do not qualify a deployment.

#### Provision an exact source-scoped extent qualification

This is an operator procedure, not a SQL capability for signing releases.
A new table's identity is allocated when the existing managed definition
is created, so a previously signed scope for another table cannot qualify
it. To prepare a direct typed first INSERT:

1. Create only the explicit managed definition shown above, under the
   original authorized catalog owner. Do not insert rows yet. For an OSS
   deployment, use only the corresponding independently admitted managed
   definition route; a typed source implementation is not public OSS
   CREATE qualification.
2. An authorized metastore operator can inspect the exact version-zero
   definition with a read-only, consistent metadata snapshot. The following
   example uses psql variables already set to the intended catalog, tenant,
   schema and table. It neither reserves a publication nor modifies metadata.

   ```sql
   BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

   SELECT h.catalog_name, h.catalog_incarnation,
          d.revision AS catalog_revision, h.tenant_id,
          h.schema_name, h.table_name, h.table_id,
          h.dataset_uri, h.generation, h.visible_version, h.row_count,
          encode(h.schema_sha256, 'hex') AS physical_schema_sha256,
          d.provider, d.properties ->> 'warehouse' AS managed_warehouse,
          d.properties ->> 'native.storage.s3.endpoint' AS s3_endpoint,
          d.properties ->> 'native.storage.s3.region' AS s3_region,
          d.properties ->> 'native.storage.s3.tls-enabled' AS s3_tls,
          d.properties ->> 'native.storage.s3.path-style-access' AS s3_path_style,
          d.properties ->> 'native.storage.oss.endpoint' AS oss_endpoint,
          d.properties ->> 'native.storage.oss.region' AS oss_region,
          d.properties ->> 'native.storage.oss.tls-enabled' AS oss_tls,
          d.properties ->> 'native.storage.oss.path-style-access' AS oss_path_style,
          d.properties ->> 'native.storage.oss.addressing-mode' AS oss_addressing,
          d.properties ->> 'native.storage.oss.sse-type' AS oss_sse,
          d.properties ->> 'native.storage.oss.sse-kms-key-id' AS oss_kms_key_id,
          (SELECT count(*) FROM managed_source_publications p
           WHERE p.catalog_name = h.catalog_name
             AND p.catalog_incarnation = h.catalog_incarnation
             AND p.tenant_id = h.tenant_id AND p.table_id = h.table_id
             AND p.generation = h.generation) AS publications
   FROM managed_source_heads h
   JOIN catalog_definitions d
     ON d.name = h.catalog_name
    AND d.incarnation_id = h.catalog_incarnation AND d.state = 'ACTIVE'
   WHERE h.catalog_name = :'catalog' AND h.tenant_id = :'tenant'
     AND h.schema_name = :'schema' AND h.table_name = :'table';

   COMMIT;
   ```

   Require exactly one Lance definition with visible version, row count and
   publication count all zero. Observe the original managed warehouse and
   current catalog revision's nonsecret endpoint, region, TLS and addressing
   settings. For OSS, also observe its original encryption policy and KMS
   key identifier when applicable. Do not export credentials or table payloads.
   A later catalog revision, table generation or replacement identity requires
   a fresh scope check.
3. Compute the provider revision scope using the same original route
   projection as the publication owner. For S3, this is
   `JdbcSourceNamespace.exactRevisionScope`, using
   `ObjectLocation.forRoot` with the `managed-source-v2` profile,
   actual dataset URI, endpoint, region and literal path-style option.
   For OSS, use the original **write** projection
   `JdbcSourceNamespace.projectManagedOssWriteLocation`, including
   `CatalogStorageRoutingContract.originalOssEncryptionOptions`;
   a read-only OSS route without the original encryption options is not
   the same identity. These projections do not obtain credentials.

   The separate stable source digest uses the canonical
   `LanceBlobExtentProfile.sourceScope` domain: SHA-256 over the ASCII
   domain `pangrova.lance.managed-blob.stable-source.v1` followed by a NUL
   byte; length-framed UTF-8 catalog and catalog incarnation; the catalog
   revision as an eight-byte big-endian integer; length-framed UTF-8 tenant
   and allocated table ID; the generation as an eight-byte big-endian
   integer; length-framed UTF-8 dataset URI; and the raw 32-byte physical
   schema and provider revision digests, in that order. A UTF-8 frame uses
   a four-byte big-endian length followed by its bytes. Use the allocated
   identity, not the SQL table name. This is a scope calculation only,
   not independent acceptance or a storage grant.
4. An external independent authority must supply an actual positive,
   same-release qualification report and detached Ed25519 signature for
   `LANCE_BLOB_EXTENT_PACK`, with exactly one
   `LANCE:S3:BLOB_EXTENT_ABI49_V1:<source-scope-sha256>` or
   `LANCE:OSS:BLOB_EXTENT_ABI49_V1:<source-scope-sha256>` cohort.
   Use the existing [signed deployment format](../../configuration/coordinator.md#signed-dataset-deployment),
   including the installed Coordinator, Worker and Native artifact digests,
   actual registered capability inventory and independent report digest.
   A scope report, a capability advertisement, or a test-fixture signature
   is not sufficient. Do not generate a production acceptance in the
   Coordinator or Worker.
5. Install the operator-owned trust key and signed release on the
   Coordinator with both `--lance-blob-extent-trust-key` and
   `--lance-blob-extent-release`. Install these same options on at least two
   independently registered qualified Workers, together with
   `--lance-blob-extent-coordinator-artifact` pointing to the actual
   Coordinator artifact. Use absolute paths. The existing verifier checks
   the signature, exact ABI49 packaged artifacts and registered inventory;
   the Worker verifies the running artifact at startup. The original
   dispatch requires distinct eligible Worker identities and rechecks
   the current qualification.
6. Recheck the unchanged allocated definition and exact signed cohort
   before the original first INSERT. The original typed CREATE enrollment,
   preparation, independent observation and publication CAS establish
   version 1; retries reconcile the original intent, not a second producer.
   An unknown outcome retains the original reservation and objects for
   recovery. Do not force-drop the definition or delete candidate objects
   to make a retry succeed.

The repository contains the source and formal fixture for this procedure,
not an externally issued production acceptance. In particular, linked
Native, actual provider and historical read acceptance are independent
qualification requirements. Do not enable it using component-only reports.
The original legacy limits remain exact for historical P1 publications and
previously issued P1 attempts; new writes do not start a P1 attempt.

A qualified successor reopens the exact accepted parent and only
root-reachable prior pack references. Discovery and verification reject
unrelated or missing ancestors, incomplete row frontiers, inconsistent
partial tails and any exhausted structural or byte budget. At most 128
ancestor packs may be supplied, and the current and ancestor packs share
an 8 MiB total byte budget. Each newly sealed pack binds the same source
scope, next version, current intent, prior pack and exact member receipts.
Deep lineages that exceed these proof bounds remain rejected.

The signed, source-scoped extent read route is separate from legacy reads.
It retains the original exact authorization, Worker lease, immutable
version and object/byte grant. Each scalar read task is limited to 128
selected partitions and each partition to 256 member proofs; an exhausted
bound cannot relax the original grant. Public Dataset and SQL use still
require their corresponding same-revision linked Native and provider
qualification, including historical reads and cross-Worker recovery. A
source implementation or component result alone does not qualify a deployment.

Extent-pack retirement is separately disabled by default. After all older Coordinator writers
have been stopped or isolated and every active writer is from the same release containing the
shared reserved-pack custody fences, an operator may explicitly supply
`--lance-blob-extent-retire-homogeneous-writers true` with the existing valid signed
extent release and source scope. This option records a deployment prerequisite; it does not
discover or prove the binaries of all other Coordinator processes. Mixed-version write
deployments are not qualified for extent retirement. Even when enabled, the original table
maintenance lease, policy, cutoff, independent physical drain, exact immutable receipt and
all known custody checks remain mandatory. Only a proven unreferenced S3 pack belonging to
an irreversibly aborted candidate is eligible. Accepted ancestry, OSS and any unknown
receipt or alias remain held. This does not activate a periodic reclaim or authorize
external object deletion.

The accepted extent lineage is append-only. Each accepted pack contributes at least one
new exact data/media member, and later copy-on-write roots retain the original member
leaf or its authenticated prior link. Thus the current accepted root still depends on
those ancestor packs even after a separate historical Dataset pin releases. Age and
release of one pin cannot prove their last reference is gone. The existing bounded
dependency oracle verifies exact row/member receipt edges and conservatively retains
the accepted ancestry; it is qualification evidence, not a reclaim grant. An accepted
pack could become eligible only after a separately supported root replacement actually
removes its last reference and all original holds and release receipts are proved.
No such accepted-root replacement is admitted by this append profile.

For historical legacy receipts and exact already-issued P1 recovery, the
independent candidate observer also records an additive V2 stable-row
segment commitment in its existing bounded field receipt (distinct from
Lance's Blob v2 encoding). Each segment covers exactly 256 stable-ID facts,
except the final partial segment; null and present empty media remain distinct.
The original producer records the locally reopened count and 32-byte root
in its existing canonical stage inventory; the independent retained observer
must reproduce it from the actual provider-qualified payloads. Newly produced
versions also transfer one bounded content-addressed segment manifest through
the same original per-member stage and independently verified exact-version
receipt. Its binary encoding contains only the field ID, row extent, ordered
segment descriptors and root, not media bytes. It is metadata, not a Lance
DATA member; it consumes the existing metadata budget and has at most sixteen
descriptors under the unchanged row cap. No per-row or per-segment metastore
records are added. The original whole-row V1 seal remains mandatory. APPEND
independently reopens and verifies the complete retained parent and its original
V1 seal; if the prior receipt contains the segment root or exact manifest, it
must match the same inherited payload observations. Previous V1-only and
root-only receipts remain readable. The original version retirement governs
its exact metadata manifest along with the original manifest and transaction,
without releasing inherited DATA or MEDIA. This does not increase the row or
any byte bound, skip inherited payload reads, or create a new authority or
lease. It is not a claim of scalable append beyond the original qualified profile.

Enable `worker.native.cache.enabled` and set `worker.native.cache.artifact-path`
on each Worker that prepares writes. The tenant allowance must fit all elected
Arrow input objects at once, including Arrow overhead. The Coordinator checks the
registered capacity before issuing a new preparation. It also requires
a second active Worker with a different control endpoint and execution
identity for independent verification. The observer does not need to cache
the Arrow input. The Coordinator checks observer availability again during
verification. These checks do not reserve disk space. Native enforces the
tenant limit and current availability. Recovery uses the original preparation
and Worker.

#### Reading a Blob window

Project ordinary columns by name to avoid fetching the media. Use
`read_blob` for one range on a specific published version. For the first
row of the example above, the second statement returns `/wA=` for the
last two bytes.

```sql
SELECT id FROM lake_lance.sales.assets;
CALL lake_lance.read_blob('sales.assets', 'payload', 1, 0, 1, 2);
```

The arguments are the schema-qualified table, column, published version,
stable row ID, byte offset and byte count. Use integer literals. The
append-only writer assigns stable IDs from zero in physical write order.
A stable ID is independent of the business key. Windows may be requested
in any order. Each call rechecks SELECT permissions, binds the requested
snapshot and reads at most 65,536 bytes. Row filters and column masks
prevent a raw media read. A request past the end fails without returning
partial bytes. The procedure never accepts an object path.

Use offset and count zero to inspect the descriptor without fetching
payload bytes. A SQL NULL returns `is_null=true`, with `size_bytes` and
`data_base64` both NULL. An empty object returns `false`, zero and an
empty string. For a nonempty object, `size_bytes` always reports the
whole object size and `data_base64` contains only the requested bytes.
The fourth column, `manifest_sha256`, identifies the accepted manifest.
Check it before combining windows from separate calls.

The Python client with the Arrow extra checks that identity on every
read. Resolving a reference fetches metadata. The stream fetches up to
64 KiB per read and supports seeking without downloading skipped bytes.
The client must remain open while using a reference.

```python
ref = client.media_ref(("lake_lance", "sales"), "assets", "payload",
                       version=1, row_id=0)
if ref is not None:
    with ref.open() as stream:
        stream.seek(1)
        tail = stream.read(2)
    assert ref.read_at(1, 2) == tail
```

#### Reading a sealed OSS publication

The packaged [Coordinator](../../configuration/coordinator.md#signed-dataset-deployment)
and [Worker](../../configuration/worker.md#private-selected-oss-dataset-reads)
can serve an explicitly selected retained version of a managed OSS Blob through `read_blob`.
The deployment must have a sealed original publication
and a separately verified `OSS_RETAINED_BLOB_READ` role installed for the
registered Worker. The Worker build must include the OSS reader. The catalog
URL alone cannot enable this path.

Use the same stable row ID and explicit version arguments as for S3. The
Coordinator verifies the selected sealed publication, its route, field and
tenant, and pins a separate read for each window. The enrolled Worker checks
the manifest and reads the exact object version. A later append does not
change the selected version. A retired publication, replaced table or changed
enrolled Worker fails the request. Discard any incomplete output and resolve
the desired retained version again. This read path does not enable public OSS
writes or SQL `BLOB_SLICE` on OSS. The separately admitted private
same-parent OSS materialization path uses the current P2 retained source
and the original qualified OSS Worker lease; it cannot create S3 External
references or broaden public OSS admission.

#### Copying a managed or inline Blob value

Use `BLOB_SLICE(column, version, stable_row_id, offset, length)` in a
single-row `INSERT ... SELECT` to copy a range from the current version
of the same table and column. For example, suppose version 4 contains a
96 KiB managed object at stable row ID 3. This statement copies 98,275
bytes, skipping the first 17 and last 12 bytes.

```sql
INSERT INTO lake_lance.sales.assets
SELECT CAST(505 AS BIGINT), BLOB_SLICE('payload', 4, 3, 17, 98275);
```

To copy the whole value, omit both the offset and length. If the previous
statement published version 5, this copies all 96 KiB of the original row.
The server takes the length from the selected value's descriptor, even
when several values share the same storage object.

```sql
INSERT INTO lake_lance.sales.assets
SELECT CAST(606 AS BIGINT), BLOB_SLICE('payload', 5, 3);
```

Both forms require an already accepted P2 destination, its current signed
source-scoped role, INSERT on the target and unrestricted SELECT on the
same current source field. There is no retained-input first-conversion
fallback. The server checks the destination before pinning or reading
the source. It retains the original write-owned hold and verifies the
selected bytes before publication. Detached managed media carries an
authenticated MEDIA member proof in `payload_member_proof` (field 11),
against the accepted extent root. An inline value uses the original DATA
proof and the exact same descriptor carrier receipt; field 11 must be
absent. Both bind the original accepted parent, field, pack, manifest, held
source and exact byte range. Supply columns in table order. Use literals or cast
literals for the remaining values. A column list, FROM, filters and
multiple slices are unsupported. The whole value or selected range must
contain 1 to 67,043,328 bytes (64 MiB minus 64 KiB) and fit within a managed
value in `_blobs/` or an inline cell in `data/`. Larger requests fail without
truncation. Empty values, NULL, external paths and stale versions are rejected.

For example, if stable row ID 0 in version 6 holds the inline bytes
`41ff00`, this copies `ff00` into a new row.

```sql
INSERT INTO lake_lance.sales.assets
SELECT CAST(707 AS BIGINT), BLOB_SLICE('payload', 6, 0, 1, 2);
```

Offsets start at zero within the selected cell. The server uses the exact
DATA revision that supplied the descriptor and refuses any range crossing
the cell boundary. The new row owns a copy of the selected bytes.


#### Referencing an immutable Blob range on S3

Use the sixth argument `'external'` to append a Lance External descriptor
for a nonempty range in an existing managed `_blobs/` object. For example,
if the current version is 8 and stable row 3 contains at least 70,024 bytes
in a managed object, this statement references 70,001 bytes starting at
offset 23.

```sql
INSERT INTO lake_lance.sales.assets
SELECT CAST(909 AS BIGINT), BLOB_SLICE('payload', 8, 3, 23, 70001, 'external');
```

The source must belong to the same table, column and current accepted P2
APPEND parent, with an exact authenticated managed MEDIA receipt. The same
size limits, INSERT privilege and unrestricted SELECT on the source column
apply as for copying. The Worker reads the selected bytes to verify
the range. The SDK writes a new row without copying the payload into another
media object. An independent Worker checks the physical descriptor and range
against the original selection before publication.

The descriptor contains a private locator bound to the original S3 receipt.
The successor retains the authenticated inherited member, not a new media
object or a duplicated membership entry. Each accepted descendant retains
the original object's ownership record and exact version after the write
pin is released. Later successors independently verify that inherited
receipt and resolved descriptor range when reopening an old partial tail.
`read_blob` and client media reads use that version even when another object has replaced the
current key. Keep historical S3 versions available. A missing version
causes the read to fail. A generic SDK reader needs the corresponding
receipt resolver to read the bytes through this locator.

Inline cells, existing External descriptors, cross-table FILE sources,
OSS, arbitrary URIs and stale versions cannot supply this mode. Omitting
the sixth argument keeps the copy behavior.

#### Expiring managed Blob history on S3

Use the controlled snapshot maintenance procedure on a managed, versioned
S3 Blob table. The following dry run retains at least ten versions and
considers only terminal publications older than January 1, 2026 UTC.
Choose the cutoff as Unix epoch milliseconds. The table policy can require
a higher count or an earlier cutoff.

```sql
CALL lake_lance.expire_snapshots('sales.assets', 10, 1767225600000, true);
```

The result reports `dry_run`, `eligible_objects` and `confirmed_absent` for
at most one publication. Use `false` as the last argument to perform the
operation. Repeat for additional eligible publications. The default managed
policy retains ten versions and seven days. A dry run leaves all versions
readable. The operation requires the active table identity, its original
storage scope, a current maintenance lease and independently drained
publication and observation calls.

An expired version stops accepting reads before the first storage request.
The procedure removes only its original manifest and transaction versions.
The current append history keeps the original DATA and media objects,
including objects referenced by External cells. A newer object under the
same key remains untouched. A fully observed, aborted candidate may release
its own verified objects after the same age limit. A pending child, an
active reader or pin, a missing terminal timestamp, an uncertain upload or
incomplete ownership evidence keeps the objects protected.

If the operation loses its lease or cannot confirm absence, the expired
version stays inaccessible. The next eligible run resumes the original
object roster and verifies each exact version before reporting completion.
Keep bucket lifecycle rules from deleting versions independently.

#### Copying a published Stage FILE into a Blob

The four-argument form of `BLOB_SLICE` copies a whole managed FILE that
was published by an [exact Stage import](../catalogs/volumes-stages-files.md#stage-import-source-selection).
Use it in the same single-row `INSERT ... SELECT` position as a Blob slice.
The source and destination must be separate managed Lance tables on
versioned S3. The destination must already have an accepted P2 version,
and the deployment must include its signed extent writer role and the
independently signed original retained FILE reader. The FILE retains its
original exact published source identity; it is not relabeled as a typed
Blob source.

```sql
INSERT INTO lake.default.assets
SELECT CAST(303 AS BIGINT),
       BLOB_SLICE('lake.default.imported', 'attachment', 1,
                  'e4ce7bae-cc1d-4486-bfe8-032d418fa49d');
```

Use the fully qualified source table, managed FILE column, positive
snapshot version and the publication UUID of the exact FILE value in
that snapshot. Replace the sample UUID with the publication UUID from
the selected managed FILE identity. The import ID and provider version
are different identifiers. Use lowercase identifiers of up to 128
characters, beginning with a letter or underscore, followed by letters,
digits or underscores. All four arguments must be literals.

The caller needs INSERT on the destination and unfiltered, unmasked
SELECT on the source field in the same tenant. The server verifies the
publication against that field and retained snapshot before it issues a
read. The Worker copies the original object version even if the storage
key now has a different current version. Copies are limited to 1 byte
through 8 MiB and must fit the destination and Worker budgets. A missing
or ambiguous publication, a URI argument or an unavailable original
version fails the insert. The destination owns the new bytes. This
form does not create a persistent reference to external storage.

### Publishing a format-owned B-tree

For a managed, nonempty table on versioned S3 or OSS, a deployment with the
[signed producer and independent observer](../../configuration/coordinator.md#signed-dataset-deployment)
can publish a B-tree on one top-level BIGINT column. Use the exact current
version of the table. For example, if the published version is 1:

```sql
CREATE INDEX by_id ON lake.default.records (id) USING BTREE
WITH ('storage'='format', 'snapshot'='1');
```

The caller needs ALTER and unrestricted SELECT on the indexed column.
The connector resolves the field ID from the retained manifest. The producer
builds against the accepted data objects, and a separate Worker reopens the
candidate before the catalog advances. This operation requires a bounded
ordinary source with stable row IDs. Its limits are 8 MiB of source reads,
8 MiB of index writes, eight index members and 4 MiB of metadata.
Stale versions, `FORCE`, `IF NOT EXISTS` and extra options are rejected.

This index belongs to the published format snapshot. The generic file-pruning
index registry does not track it. Publication alone gives no assurance that
a query used the index.

On OSS the build requires a single reserved segment. The producer and
observer must both be enrolled for OSS. Preserve each original object
version, including the retained manifest and index members. The OSS
publication roles grant no selected index reads or indexed row rewrites.

On S3 or OSS, with the [separate reader grant](../../configuration/coordinator.md#signed-dataset-deployment)
an ordinary single-source query such as
`SELECT score FROM lake.default.records WHERE id = 2` can use the B-tree
when the original read contains a direct BIGINT equality, a BIGINT projection
and all partitions of the indexed publication. The predicate remains in the
execution plan. Other predicates and later publications do not inherit the
index grant. A failure during selected metadata planning fails the query.

### Rewriting rows after a B-tree build

An ordinary S3 `UPDATE` or matched `MERGE` can follow a directly published,
independently observed B-tree on one BIGINT column. The index must have
one segment covering every source fragment or three SDK-assigned segments
covering one distinct fragment each. The three segments must belong to
the same index, field and source version. The Coordinator checks the exact
object versions against the original observed files. Lance checks the
physical segment IDs and coverage in the parent manifest.

Stable mutations can also follow one `COMPACT` of that indexed version.
The resulting B-tree must have one segment covering all current fragments.
The catalog must still hold the original index publication and the
independently observed rewrite in the same table generation. Lance checks
the embedded rewrite transaction against the accepted manifest, including
the new segment UUID and its files. A second `COMPACT` that returns
`SKIPPED` leaves this eligibility intact. Partial coverage, overlapping
fragments, additional published remaps and other index types are ineligible.

The new version has no active index coverage, including when an update
matches no rows. The old version keeps its original B-tree and row
addresses. A query against the new version scans its current data.
To rebuild the B-tree immediately after the mutation, use the name recorded
at invalidation and the **current** snapshot number. For example, if an
update invalidated `by_id` at snapshot 3, run

```sql
ALTER INDEX by_id ON lake.default.records REBUILD
WITH ('storage'='format', 'snapshot'='3');
```

This command builds a new B-tree over the entire accepted snapshot. The
Coordinator checks the original stable field ID and requires ALTER and raw
SELECT access to that field. A row filter, column mask, active index, stale
snapshot, different table generation or missing invalidation stops the
operation. The build and independent observation roles must support full
coverage. A residual read or partial build grant cannot authorize this operation.

The ordinary build limits still apply. If inline deletions require compaction
or a later write has moved the head, use `CREATE INDEX` against the resulting
snapshot once it meets the build requirements. The explicit rebuild only
recognizes the immediate invalidating version.

The new Lance transaction records the original name, field and version in
`pangrova.invalidated_index`. A single segment uses `uuid`. A three-segment
index records every physical UUID and fragment ID in `segments` and retires
all three together, even if the statement changes only one fragment.
Operators with access to the
metadata database can inspect the corresponding publication transitions.
For example, in PostgreSQL, bind the tenant, catalog, schema and table
to a prepared query.

```sql
SELECT indexed_version, invalidated_version, index_name, index_uuid, physical_segments,
       status, covered_rows
FROM managed_lance_btree_invalidations
WHERE tenant_id = $1 AND catalog_name = $2
  AND schema_name = $3 AND table_name = $4
ORDER BY invalidated_version;
```

Each transition reports `INVALIDATED` and zero covered rows for that
successor version. `index_uuid` identifies the logical reservation.
Use `physical_segments` to identify the SDK directories retired by the
mutation. After a remap this is the single successor directory, while
`index_uuid` still identifies the original build reservation.
Rebuilding the same name publishes a new snapshot
and leaves earlier transitions intact.

An S3 release with the three-fragment SDK B-tree build and independent
observation roles can use an independently enrolled three-contributor equality
reader. The independent observer reads all three fragment descriptors in one
page of the original retained manifest. Schema inspection uses a separate
single-partition request. The reader must match the signed Worker identity and inventory.
The Coordinator checks all three observed segments and their original file
versions before pinning the query. The Native reader requires three distinct,
ordered UUIDs and complete coverage of the selected snapshot. A missing or
duplicated segment in an admitted request fails that request. A two-segment
reader with a residual scan has a separate authorization.

### Publishing format-owned search indexes

The [signed search roles](../../configuration/coordinator.md#signed-dataset-deployment)
can publish one index against a nonempty, stable-ID S3 source. Each example
uses a separate table whose current snapshot is 1.

```sql
CREATE INDEX by_body ON lake.default.documents (body) USING INVERTED
WITH ('storage'='format', 'snapshot'='1');

CREATE INDEX by_embedding ON lake.default.images (embedding) USING VECTOR
WITH ('storage'='format', 'snapshot'='1');
```

For ordinary VECTOR tables on versioned S3, CREATE and INSERT use the
same fixed-size layout. Subsequent INSERTs append to the exact accepted
manifest. OVERWRITE on these tables is unsupported.

The INVERTED profile uses a VARCHAR field and Lance 15 simple English
BM25. VECTOR uses IVF_FLAT with L2 distance. The declared FLOAT width,
query length and signed Worker profile must agree. Each width from 1 to
4096 requires its own release evidence. The four-component example grants
no other width. The limits are 8 MiB of source reads, 16 MiB of index
writes, 16 members, 4 MiB of metadata and 28 MiB for independent observation.
Publication requires the same privileges and exact snapshot checks as the
B-tree example. These grants cover publication only.

### Reading a ranked index

An independently enrolled reader can query the current observed S3
publication. Select the searched field and any required ordinary fields
directly. Put the score last, order by that score and specify a positive
literal LIMIT no greater than the indexed row count or 4096.

```sql
SELECT id, body, lance_bm25(body, 'rarebird') AS _score
FROM lake.default.documents ORDER BY _score DESC LIMIT 1;

SELECT id, embedding, lance_ivf_flat_l2(embedding, ARRAY[2, 0, 0, 0]) AS _distance
FROM lake.default.images ORDER BY _distance ASC LIMIT 1;
```

JDBC, REST, CLI and Python clients can bind the BM25 text as one string
parameter or bind individual numeric components inside the vector ARRAY.
The last column carries the similarity score or the squared L2 distance.
For example, bind the string `rarebird` to `lance_bm25(body, ?)` and
keep `ORDER BY _score DESC LIMIT 1` in the query.

These ranked reads require a fully qualified source and simple lowercase
identifiers. Joins, filters, offsets, aliases on physical columns, row
policies and column masks are rejected. The query fails when the exact
observed publication, signed profile or matching reader is unavailable.

To verify both generations independently, run the packaged
`IndependentLancePartitionDatasetE2ETest` with
`-Dpangrova.e2e.lance.python=/path/to/python` pointing to the
[official Python SDK environment](../clients/python-acceptance.md)
with `pylance==15.0.0`. The test reopens the exact object versions and
checks the index name, type, field, complete fragment coverage, predicate
plan and row result. The older Java reader can check ordinary rows but
ignores the version 1 B-tree metadata.

### Deleting rows

For a qualified ordinary table, use an unqualified BIGINT column and an integer
literal for equality. For example, the following statement removes all matching
rows, including duplicate values in different files.

```sql
DELETE FROM records WHERE score = 20;
```

Omitting `WHERE` selects every visible row. A selection with no matches keeps
the current version. The reader resolves stable row IDs from the accepted
manifest and its exact object revisions. A separate Worker checks the frozen
transaction and surviving rows before the catalog publishes the new version.
Earlier snapshots retain their original objects.

On versioned OSS, install the selected-partition and stable-mutation releases
described above on both the producer and an independent observer. Both Workers
must have their own `DELETE_ROWS` signature for the same table, generation,
tenant, schema, storage scope and Native inventory. Each signature is bound
to the registered Worker identity. An UPDATE or MERGE signature cannot
authorize deletion. The DELETE grant permits first-page metadata planning
and the bounded predicate scan. It grants no general SELECT, stable-ID take
or index access. The observer reads the exact candidate manifest and
transaction versions. Repeating an unfiltered DELETE against a published
empty snapshot reads the retained manifest and leaves its version unchanged.

On S3 a subsequent `INSERT INTO` uses the accepted deletion manifest. It counts
only visible rows and keeps all previously allocated row IDs reserved,
including after deleting the entire table contents. For example, after
the delete above, inserting another row with score 20 makes only that new
row visible for this score. The original matching rows stay deleted.

This route requires SELECT and DELETE on the same table, without row filters,
column masks or generated columns. It accepts up to 4,096 physical rows including
tombstones and 256 data objects within an 8 MiB read grant. It rejects other
predicates, indexes, overlays, managed Blobs and mutations needing external
deletion vectors. A rejected operation does not issue a replacement overwrite.

### Changing columns

On an ordinary managed table, change a column type before the first write.
The catalog checks that the definition is still at version zero and has no
unresolved write. It replaces the typed declaration, including any FILE, array
or vector attributes, and records the new schema fingerprint atomically.

```sql
CREATE TABLE records (id BIGINT, score BIGINT, payload INTEGER);
ALTER TABLE records ALTER COLUMN payload TYPE BIGINT;
INSERT INTO records VALUES (1, 10, 100);
```

After publication, an ordinary managed S3 table can widen a nullable
`INTEGER` column to `BIGINT` when its single fragment contains one data file,
1 to 4,096 rows and only ordinary signed INTEGER or BIGINT columns. Both the
original file and the replacement must fit within 512 KiB. Indexes, deletion
vectors, other casts and empty published tables are outside this operation.
Managed Blob and realtime event tables retain their original column types.

```sql
CREATE TABLE counters (id BIGINT, reading INTEGER);
INSERT INTO counters VALUES (1, 10);
ALTER TABLE counters ALTER COLUMN reading TYPE BIGINT;
INSERT INTO counters VALUES (2, 4294967297);
```

The replacement file is written under the original transaction identity and
read back at its exact version before publication. The logical column keeps
its position and receives a fresh physical field ID. Historical snapshots keep
the original INTEGER data. Existing row IDs and row addresses are preserved.

For an ordinary managed table on versioned S3, use the current table definition and
a principal with ALTER and unfiltered, unmasked SELECT on the original user columns.
The following example continues with the published table above.

```sql
ALTER TABLE records RENAME COLUMN score TO points;
ALTER TABLE records DROP COLUMN payload;
ALTER TABLE records ADD COLUMN quality BIGINT;
SELECT id, points, quality FROM records;
```

Each ALTER publishes one new version. Existing rows read NULL for `quality`.
The original version still exposes `score` and `payload` through `FOR VERSION AS OF`.
A drop must leave a user column and preserve the original data objects. ADD requires
the manifest's non-reusable field allocator and accepts no supplied field ID or
default value. Realtime event tables and managed Blob declarations are excluded.

The Coordinator resolves the original field names and IDs from the accepted manifest
on a Worker. Another Worker verifies the candidate manifest and transaction before
the catalog advances the table head. If that observation or the catalog commit is
unconfirmed, check the accepted version before submitting another statement.

A write commits only after the Native publication barrier returns the accepted manifest.
An `UNKNOWN` preparation outcome keeps reserved objects for replay rather than reporting a
retryable failure. The adapter fences writes with the format identity and base version, so a
write prepared against an older table incarnation cannot publish after a drop/recreate.

## Limitations and operational notes

- Lance dataset control is tenant-scoped. A session whose tenant differs from the table's
  tenant is rejected before metadata or splits are served.
- The warehouse must be visible at the same URI from the Coordinator and every Worker. The
  connector does not rewrite `file:///` paths per host.
- Backups must cover both the warehouse objects and the shared metadata rows. Copying only
  the dataset directory does not preserve Pangrova table identity or publication evidence.
- The connector publishes no column statistics and no table-maintenance capabilities; query
  plans must not assume either.

**See also:** [Connector design](../../architecture/connectors.md),
[Connector configuration](../../configuration/connectors.md),
[Distributed writes](../../architecture/distributed-writes.md)
