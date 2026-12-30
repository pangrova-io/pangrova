---
title: "Paimon"
description: "Apache Paimon connector configuration"
---

# Paimon

Configure the Paimon connector for streaming lakehouse tables.

## Register an empty table through MetaServer

On a QUERY Coordinator, open an authenticated SQL session for a tenant
with access to a managed Paimon catalog. The catalog must use Pangrova’s
internal authority and a standard storage binding. The caller needs
`CREATE_TABLE` covering the target schema. A grant on a previous table
with the same name cannot authorize a new declaration.

```sql
CREATE TABLE lake.sales.orders (id BIGINT, payload BIGINT);
SHOW SCHEMAS IN lake;
SHOW TABLES IN lake.sales;
DESCRIBE TABLE lake.sales.orders;
ALTER TABLE lake.sales.orders ADD COLUMN score BIGINT;
DESCRIBE TABLE lake.sales.orders;
```

Use a fully qualified name. The connector generates schema zero using
the Paimon SDK. The serialized schema must fit in 48 KiB. MetaServer
records it together with the table name, UUID and reserved warehouse
root in one operation. An explicit `VARCHAR(n)` or `CHAR(n)` is recorded in
the native Paimon schema and shown by `DESCRIBE TABLE` as `VARCHAR(n)`.
`CHAR` is a variable-length alias in Pangrova SQL; it does not add padding.
Without a declared length, `VARCHAR`, `CHAR` and `STRING` stay unbounded.
This applies to new declarations; existing SDK schemas are not rewritten.
Reuse the original request key if the reply
is lost. A new request for an occupied name fails.

`DESCRIBE TABLE` requires `SELECT` covering the schema. Before the first
snapshot, a user with `ALTER` on that scope can add one nullable `BIGINT`
column without a default to schema zero. This publishes schema one in
MetaServer, preserving the UUID and warehouse root. Concurrent changes
check the original declaration and current authorization revision at
commit. A stale request cannot replace a newer schema.

Listing checks current visibility separately. The schema appears once
an authorized table is present. Registration alone creates no warehouse
object and grants no permission to publish a snapshot. The write and
compaction examples below require their own publication authority.

For a first insert, MetaServer checks `SELECT`, `ALTER` and `INSERT` on
the target schema. Planning binds the table UUID, the applied schema
revision and the authorization revision to this statement. A changed
schema, tenant or execution owner invalidates that selection. The quality
gate rejects a first write when required rules cannot be evaluated on the
unpublished table. Passing these checks does not publish a snapshot. The
SDK writer must still return the original authorized commit evidence.

## Snapshot publication and recovery

For managed INSERT, configure the Paimon write role and a
versioned storage location. The Coordinator checks the original schema,
tenant, writer and table permissions before accepting the elected Worker
result. An active write quality rule blocks publication.

MetaServer records the original write before the SDK prepares a snapshot.
Each metadata upload requires a fresh start grant. A lost acknowledgement
can be resolved only against its original request, with the same execution
and current permissions. Keep staged files until the outcome is known.
Do not repeat the upload or infer failure from an exception.

A successful nonempty first INSERT creates snapshot 1. The Coordinator
returns the SDK row count after the publication and query receipt are
confirmed. A subsequent INSERT uses the exact published snapshot as its
parent. A verified zero-row INSERT returns zero and leaves the current
snapshot unchanged. Before the first publication the schema remains
available through `DESCRIBE`. Concurrent attempts to publish against the
same parent cannot both advance the table.

### Count a published append file

For an S3 table containing one append-only Parquet file, the managed
foreground reader accepts a full-table count.

```sql
SELECT COUNT(*) FROM lake.sales.orders;
```

The deployment must authorize the original catalog and its Worker route.
Before creation, include a signed `aclPaimonRead` entry for the tenant,
catalog incarnation and revision, table name, SDK schema fingerprint,
principal, direct roles and authorization revision. This entry permits
unmasked access only for a subject who also has `SELECT` on the schema.
The first creation consumes the entry and binds it to the UUID and schema
digest. Recreating the same name, changing the schema or revoking access
invalidates the selection.

A count requires a published snapshot. The Worker must confirm the
same plan and file version that MetaServer authorized. An unpublished
schema, multiple input files or a logical merge cannot produce a partial
count through this path.

### Recover compaction

A qualified compaction Worker can access only the recorded source and
its assigned group. During recovery the Coordinator reopens the original
plan, Worker receipts and verified object versions. A new lease holder can
publish a sealed proposal. Preparing metadata for the first time requires
a separate recovery grant. If preparation started but no sealed proposal
is available, keep the original files and investigate the unresolved
operation before scheduling further work.

For fixed-bucket merge-on-write compaction, Paimon 2.1.1 can replace a
bucket’s deletion-vector index with a single `ADD` entry. This includes an
index with no remaining deletion ranges. Pangrova verifies the complete
bucket, the new index and the resulting rows before accepting the replacement.
The previous snapshot keeps its original index for historical reads.

A newly accepted Paimon table exposes its schema and zero rows before its first data snapshot. Physical source ownership becomes available when a snapshot is published.

## Fixed-bucket append with separate compaction

In a versioned S3 catalog with `metastore=pangrova`, enroll the signed
Paimon write role and the ordinary Paimon compaction workers. Specify a
positive bucket count, an explicit bucket key and `write-only=true` for
an unpartitioned Parquet table without a primary key.

```sql
CREATE TABLE lake.db.events (id BIGINT, payload BIGINT)
WITH (
    'file.format' = 'parquet',
    'bucket' = '2',
    'bucket-key' = 'id',
    'write-only' = 'true'
);
INSERT INTO lake.db.events VALUES (1, 10), (2, 20);
INSERT INTO lake.db.events VALUES (1, 30), (2, 40);
COMPACT lake.db.events;
SELECT id, payload FROM lake.db.events ORDER BY id, payload;
```

Both inserts are visible immediately and repeated keys retain all rows.
One writer per statement restores each bucket’s row sequence from the
accepted parent. COMPACT can assign multiple groups from the same bucket
to workers. Each group contains consecutive files within the original
input, memory and metadata limits. A single remaining file stays in place.
The published snapshot preserves every row and the sequence interval of
each group. Historical queries keep the original files. A single file
larger than an individual group budget requires a larger grant.

## Statistics for fixed primary keys

For an ordinary fixed-bucket deduplication table, `ANALYZE TABLE` reports
the accepted data file bytes. A bucket has a known row count when its
files form a single sorted run and metadata confirms there are no delete
records. Multiple level-zero files or mixed levels can contain overlapping
keys. If any bucket needs a merge or its metadata cannot prove a count,
the table's `row_count` is `-1`. After `COMPACT`, run `ANALYZE` again
to collect statistics for the new version.

## Schema changes and full compaction changelogs

For an ordinary SDK catalog, a fixed primary-key table configured with
`changelog-producer=full-compaction` can retain changes across an added
nullable column. Older rows have a null value in that column. A full
compaction produces the original and replacement rows for changed keys.
The SDK schema history preserves the field IDs for both versions.

For an ordinary filesystem catalog, create the table through SQL so the
maintenance service records its identity. Workers must have access to the
same warehouse. While writers are idle, add the nullable column through SQL.

```sql
ALTER TABLE spec_catalog.default.evolved ADD COLUMN score BIGINT;
```

After a full compaction, you can rename a non-key column. The SDK keeps the
field ID, so values from older files remain attached to the renamed field.

```sql
ALTER TABLE spec_catalog.default.evolved RENAME COLUMN score TO rating;
```

After appending with the new schema, compare `$files.schema_id` and
`$partitions.record_count` for the chosen snapshot. These views describe
physical records. A merge can reduce the number of visible primary keys.
`ANALYZE TABLE` counts data bytes without adding changelog files.
A historical query selects the field names from the requested snapshot.

The connector applies the change through the official Paimon SDK. The existing
snapshot keeps its original schema. After new writes, run `ANALYZE TABLE`
and `COMPACT` on the original table. The Coordinator holds the maintenance lease while
the connector runs the SDK full compaction. The result identifies the
maintenance run and committed SDK snapshot. Workers read the current and
historical rows. Use `FOR VERSION AS OF` with the earlier snapshot ID to
read the original column set and inspect `table_name$schemas` for both
schema IDs. This procedure does not grant access to a managed S3 deployment.

The connector's append-only check treats a primary-key INSERT as a
possible replacement. A positive result for a nonempty primary-key range
requires a fixed-bucket deduplicate table with an INPUT changelog. Each
snapshot must be an append with the same schema, and changelog rows must
be inserts matching the physical row increase. The SDK must also prove
that the target key ranges are disjoint with no deletes. Missing or
delayed changelogs leave the range unproven. SQL `CHANGES` and incremental
materialization still require tables without a primary key.

`ANALYZE TABLE` reads the selected snapshot's bounded SDK batch plan.
If any split needs a merge and the SDK cannot determine its logical
row count, `row_count` is `-1`. The file bytes are still reported.
The snapshot summary can count several physical versions of one key.

These ordinary SDK operations do not authorize changelog writes through
the separate receipt-backed S3 service.

### Adding a field to a managed S3 primary-key table

An enrolled S3 table with a fixed primary key and ordinary deduplication can
add one nullable `BIGINT` field before or after publishing data. Use a fully
qualified table name under the signed write role with `ALTER` permission.

```sql
CREATE TABLE lake.db.docs (id BIGINT, payload BIGINT, PRIMARY KEY (id) NOT ENFORCED)
WITH ('file.format'='parquet','bucket'='1');
ALTER TABLE lake.db.docs ADD COLUMN score BIGINT;
INSERT INTO lake.db.docs VALUES (1,10,11),(2,20,21);
INSERT INTO lake.db.docs VALUES (1,30,31),(3,40,41);
COMPACT lake.db.docs;
ANALYZE TABLE lake.db.docs;
INSERT INTO lake.db.docs VALUES (2,50,51),(4,60,61);
ANALYZE TABLE lake.db.docs;
COMPACT lake.db.docs;
SELECT id,payload,score FROM lake.db.docs ORDER BY id;
```

The first compaction yields three keys. The next insert updates key 2
and adds key 4. Before the second compaction the two files contain five
physical records. The merge yields four logical rows. `ANALYZE TABLE` can
report an unknown row count while overlapping keys need a merge.

For a table that already has data, run the following sequence on a separate
fixed-key table with the same two original columns.

```sql
INSERT INTO lake.db.events VALUES (1,10),(2,20);
ALTER TABLE lake.db.events ADD COLUMN score BIGINT;
SELECT id,score FROM lake.db.events ORDER BY id;
INSERT INTO lake.db.events VALUES (1,30,31),(3,40,41);
COMPACT lake.db.events;
SELECT id,payload,score FROM lake.db.events ORDER BY id;
```

The catalog records the new SDK declaration without changing the original
data snapshot. Current reads return null for the new field on older rows.
An explicit historical snapshot keeps its original column set. The first
nonempty insert seals the new declaration and the exact old schema objects
together. Until that insert, run no compaction, delete or merge. After
compaction, key 2 still has a null score. Both inputs and the rewritten
output are checked with the SDK under the original object versions.

A pending write, a sealed preparation or an admitted compaction on the same
parent blocks the change. Defaults, generated expressions, deletion vectors,
changelog producers and a second addition are excluded. Adding a field does
not grant read access.

Every managed append and compaction records the schema ID, fingerprint and
exact schema object in that publication's sealed membership. Historical
reads and dataset admission check the original schema bytes and object
version for each selected snapshot. A newer S3 version at the same key
cannot supply a missing schema. With separate grants for `$files` and
`$partitions`, compare the pre-compaction snapshot using `FOR VERSION AS OF`
with the current snapshot to inspect the physical file and record counts.

## Inserting into a managed LOOKUP table

In a versioned S3 catalog with `metastore=pangrova`, use the signed
Paimon write role and the usual table creation and insert permissions.
Declare the fixed primary key and all four options shown below to separate
the level-zero writer from background compaction.

```sql
CREATE TABLE lake.db.docs (
    id BIGINT, payload BIGINT, PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'file.format' = 'parquet', 'bucket' = '1',
    'write-only' = 'true', 'changelog-producer' = 'lookup',
    'deletion-vectors.enabled' = 'true',
    'deletion-vectors.merge-on-read' = 'true'
);
INSERT INTO lake.db.docs VALUES (1, 10), (2, 20);
INSERT INTO lake.db.docs VALUES (1, 30), (3, 40);
```

Each INSERT uses one admitted SDK writer. Before appending to an existing
snapshot it checks the original data, deletion vectors and changelog files
against the accepted inventory. An authorized reader sees payload 30 for
key 1 after the second commit, even before compaction. The two INSERTs
produce level-zero data. They do not create a changelog or deletion vector.
The writer refuses an append that would leave more than 256 data and
distinct deletion-vector files in any bucket. Plan maintenance before
reaching that limit.

The write role grants no ordinary reads or maintenance. Use the separate
[LOOKUP read qualification](#reading-an-accepted-lookup-snapshot-on-s3)
for SELECT. This write path excludes OSS, partitioned tables, historical
targets, DELETE and MERGE.

### Compacting an enrolled LOOKUP table on S3

After the first writes, enroll the exact main-branch publication root in
`lookupSources`. Include the catalog in both `preparedRecoveryCatalogs`
and `metadataPreparationRecoveryCatalogs`. The admitted Workers need the
`paimon-lookup-mor` stage role. The inventory must match their current
registered identities. A replacement Worker requires a fresh enrollment.

Run `COMPACT lake.db.docs` after at least two files accumulate in a bucket.
The complete bucket must fit the original Worker grant. Compaction emits
separate changelog files. When one new level-zero file updates a larger
settled run above level one, the SDK may keep the original base file,
promote the new run and mask replaced rows in a separate deletion index.
This incremental path requires the initial schema and no prior row mask.
It verifies the visible rows and the new index against the original
bucket before publication. Older snapshots retain their original object
versions. Changelog files never count as live data.

The SDK can request overwrite mode when opening a deletion vector. The
Worker accepts this request only for an authorized deletion index of the
original compaction attempt. The LOOKUP group must match the parent
snapshot and publication revision. The object key must still be new.

## Metadata for an authorized LOOKUP table

For an independently enrolled fixed-bucket LOOKUP table with merge-on-read
deletion vectors, `ANALYZE TABLE` checks the selected publication's data,
index and changelog membership. Reported bytes include live data files only.
After compaction, a bucket can span several positive levels. If every file
reports zero row tombstones, the engine subtracts the exact deletion-vector
counts from the physical row totals. For example, 132 physical records and
one masked row give `row_count = 131`. An unresolved merge, a row tombstone
or a missing deletion count yields an unknown row count (`-1`).
The metadata check requires table SELECT permission, an active
query pin and the original storage namespace. OSS also requires the logical
read role. The maintenance role grants no SQL row reads, changelog reads
or writes.

### Reading an accepted LOOKUP snapshot on S3

For a managed S3 publication, provision the [LOOKUP read cohort](../../configuration/coordinator.md)
on the Coordinator and the selected Worker. The caller needs table
`SELECT` permission and access to the original storage namespace. For
example, to compare the current rows with retained snapshot 7, run

```sql
SELECT id, payload FROM lake.db.docs ORDER BY id;
SELECT id, payload FROM lake.db.docs FOR VERSION AS OF 7 ORDER BY id;
```

The table must use unpartitioned fixed buckets, Parquet, primary-key
deduplication, a LOOKUP changelog and merge-on-read deletion vectors.
The reader requires one schema ID and no custom sequence field. The
Coordinator pins the selected publication and checks its complete data,
index and changelog inventory. The Worker opens original S3 versions and
applies each file's deletion vector before merging keys across levels.
Changelog records never enter the row result.

Each bucket must fit in one read group with at most 256 objects, counting
data files and distinct referenced deletion-vector files. A missing
original version, expired pin or unqualified Worker stops the query.
This read cohort cannot authorize changelog queries, maintenance, writes
or OSS row reads.

## Statistics for an authorized dynamic hash table

`ANALYZE TABLE` can inspect a separately enrolled dynamic-bucket primary-key
publication. The catalog must authorize its exact table root, field schema,
storage namespace and Worker cohort. OSS also requires the logical read role.
The supported declaration is an unpartitioned deduplicating table with
`bucket=-1`, a positive `dynamic-bucket.max-buckets` and Parquet files.
Deletion vectors, sequence fields and changelog production are excluded.

The query holds the selected publication while checking the complete original
hash index and file inventory. File bytes cover data files. A bucket with
multiple level-zero files, overlapping levels or unproven delete counts makes
the table row count unknown (`-1`). After a complete compaction, run
`ANALYZE TABLE` again. When every bucket contains one run without retracts,
the row count is the sum across those runs. This inspection grants no
permission to create a dynamic table or ingest new rows.

## Write-only fixed primary keys

In a versioned S3 catalog with `metastore=pangrova`, register the signed
Paimon write role and the catalog's independent
[merge-on-write compaction role](../../configuration/coordinator.md).
The following declaration explicitly separates ingestion from visibility.

```sql
CREATE TABLE lake.db.docs (
    id BIGINT, payload BIGINT, PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'file.format' = 'parquet',
    'bucket' = '1',
    'write-only' = 'true',
    'deletion-vectors.enabled' = 'true',
    'deletion-vectors.merge-on-read' = 'false'
);
INSERT INTO lake.db.docs VALUES (1, 10), (2, 20);
COMPACT lake.db.docs;
SELECT id, payload FROM lake.db.docs ORDER BY id;
```

Each INSERT uses one admitted writer. The commit records the incoming rows
in level-zero files. An ordinary scan skips those files until COMPACT
publishes the merged bucket. Before the first successful COMPACT the table
reads as empty. An overlapping key keeps its previous visible value until
the next successful COMPACT. Historical reads skip rows that were still
pending in the selected snapshot, even after a later COMPACT publishes
them. A failed rewrite leaves the previous visible rows in place.

Run `ANALYZE TABLE lake.db.docs;` to collect statistics for the current
accepted snapshot of this write-only layout. The row count excludes pending
level-zero files and subtracts deleted rows from visible files. The byte
count covers the full visible data files, including space occupied by
deleted rows. Before the first successful compaction both counts are zero.

Use all three write-only and deletion-vector settings together on an
unpartitioned fixed-bucket primary-key table. These settings do not
authorize DELETE, MERGE or writes against a historical snapshot. The
maintenance role must cover the same catalog, tenant and Worker identities.
The entire bucket must fit the configured compaction limits. Run COMPACT
before accumulated pending files exceed those limits.

## Paimon Connector

Apache Paimon provides streaming lakehouse capabilities with real-time data ingestion.
Pangrova uses the official Paimon 2.1.1 SDK. Results explicitly marked 1.4.1
below describe earlier qualification fixtures, not the current dependency pin.

### Catalog Configuration

The YAML is a reference format; use SQL registration for the runtime catalog.
Automatic startup registration remains planned.

```yaml
# etc/catalog/my-paimon.yml
connector: paimon

properties:
  warehouse: "/var/lib/pangrova/paimon"
  metastore: filesystem
```

### SQL Registration

```sql
CREATE CATALOG my_paimon
USING paimon
WITH (
  'warehouse' = '/var/lib/pangrova/paimon'
);
```

For reads of ordinary append-only tables in a versioned S3 warehouse enrolled in Pangrova’s
authoritative Paimon catalog, use `metastore=pangrova`, the literal
`s3://` warehouse, and the deployment’s `native.storage.s3.*` settings.
The first accepted main-branch append publishes the first physical snapshot. An ordinary
`SELECT` reads the selected committed snapshot. `FOR VERSION AS OF` reads the
original accepted snapshot for that physical table. Both routes require
ordinary append-only Parquet files and the catalog’s original object version
receipts. The query holds its publication until Worker tasks drain. See the
[object storage configuration](../../configuration/connectors.md#object-storage-and-table-format-qualification-matrix).

PostgreSQL and versioned MinIO tests compare the SQL rows with an independent
Paimon 2.1.1 SDK scan after replacing every current metadata and data object.
Both the historical snapshot and the current snapshot reopen their original
file versions. If a selected file version has been deleted, the query fails
even when a newer object exists at the same key. Native partitioned reads
require non-null text partition keys. This append-only path excludes file sidecars.
For fixed primary keys with deletion vectors, choose
[merge on read](#inserting-into-a-managed-lookup-table) or
[merge on write](#write-only-fixed-primary-keys).

A Training Dataset using the `SNAPSHOT` strategy can reference one accepted
snapshot from this serving catalog. Set the fully qualified table and snapshot
ID in `source_snapshots`. MetaServer records the source hold and its owner
index with the Dataset version. That hold binds the table UUID, snapshot,
publication reference and commit fingerprint. Opening the Dataset rechecks
the original publication against the current catalog, role and schema policy.
Later appends leave this selection unchanged. A replacement table under the
same name cannot inherit the hold. Retirement releases the owner after
retention expires and admitted readers drain. See the
[Dataset read strategy](../../architecture/training-dataset-read-adr.md).

This serving catalog has no SQL write methods. Provisioning and append CAS
use the exclusive catalog authority. External filesystem warehouses, OSS and
REST-vended object credentials remain outside this serving route.

For a Paimon REST catalog, set `metastore=rest`, `uri`, `warehouse`, and the
pinned Paimon 2.1.1 SDK's supported authentication options (`token.provider` and its credentials) in the
catalog configuration. Keep credentials in the deployment's secret store. The
connector sends JSON request bodies with `Content-Type: application/json`
unless that header is explicitly configured. The REST service must return its
resource `prefix` in `/v1/config`; the client uses it when
resolving table resources. Validate that the chosen service supports the
snapshot and commit endpoints before enabling writes. The Apache
`paimon-rust` filesystem-backed REST server is useful for local integration
tests, but its current commit path does not enforce table-UUID concurrency
fencing and is not a production write catalog. See the
[historical Paimon 1.4 REST specification](https://paimon.apache.org/docs/1.4/concepts/rest/overview/) (not 2.1.1 qualification evidence)
and the [Apache test server](https://github.com/apache/paimon-rust/blob/v0.4.0/crates/paimon-rest-server/README.md).

### Incremental snapshot validation

Append-only capability checks validate that both snapshot endpoints exist before
inspecting the interval. Equal IDs describe an empty interval only for an existing
table and snapshot. Missing or expired endpoints, non-positive IDs, and reversed
intervals fail explicitly; they cannot be accepted as an empty change set. Paimon
snapshot IDs advance sequentially, while retained history may lose older snapshots
through [snapshot expiration](https://paimon.apache.org/docs/1.4/maintenance/manage-snapshots/).

### Split planning I/O

All physical Paimon scan sources in one Coordinator stage share the stage's
monotonic planning deadline and a 256 MiB encoded metadata read allowance.
Each source has its own one-million manifest-open ceiling. Standalone split
enumeration starts with its own allowance. The scan reserves bytes before
calling the underlying reader. Unused bytes return to the stage when that read
exits. The allowance covers bytes delivered by file I/O to the SDK during scan
planning. Manifest cache hits do not open files. Exceeding a limit rejects the
plan.

When a plan exits after cancellation or failure, its metadata view rejects
new opens. The Coordinator's query operation stays active until previously
admitted backend calls and streams close. Paimon planning uses the existing
SDK scan and its worker pool.

Retained manifest planning and Worker compaction use exact object versions.
They charge their respective byte allowance once per requested range of up
to 8 MiB. A cancelled range keeps its full charge, including cancellation
between admission and the provider request. Seeking outside the current
position closes the old response and charges the next range on demand.

The reader checks cancellation before and after each synchronous read. An
in-flight provider call can still take time to return. On cancellation the
reader discards progress for that read and closes the response. Callers
must discard any partial buffer and close the stream. A failed response
close leaves its provider lease outstanding until release is confirmed.

The public Native metadata routes include `$files`, `$partitions`, `$branches`, `$snapshots`,
`$tags`, `$schemas`, and `$options`; `$branches` requires the official local
filesystem branch manager and local file URIs. The `$snapshots` schema follows Paimon 2.1.1. Its nullable `operation` and
`writer_version` columns come from the selected snapshot JSON. Older snapshots
that omit either field return NULL for that column. See the
[metadata query support matrix](../../sql-reference/versioning.md#metadata-queries).

In an ordinary filesystem catalog, pin a snapshot with
`CREATE TAG pinned_release ON lake.sales.orders`. After further writes,
`SELECT * FROM lake.sales.orders VERSION AS OF TAG 'pinned_release'` reads
the tagged snapshot. Use `CREATE BRANCH historical ON lake.sales.orders FROM TAG pinned_release`
to copy the tagged snapshot and schema to a separate SDK branch. SQL branch
scans are unsupported. `SHOW BRANCHES ON lake.sales.orders` lists named branch
directories with `branch_name` and `create_time`. It has no synthetic main
row or snapshot ID. `SHOW TAGS ON lake.sales.orders` returns `tag_name` and
`snapshot_id` among its metadata columns. These names also apply to catalog
listings in the HTTP, JDBC, CLI and Python clients.

`DROP BRANCH historical ON lake.sales.orders` and the `delete_branch`
procedure check that the SDK no longer finds the branch directory before
reporting success. A failed check leaves the result unconfirmed. Inspect
the branch and its contents before issuing another deletion. Removing the
branch leaves the main table's original tag in place. To remove that tag
separately, use `DROP TAG pinned_release ON lake.sales.orders`.

For authority-managed publications, a snapshot document is virtual: it comes
from the catalog's original accepted SDK request, not a mutable
`snapshot/snapshot-N` object. The internal Native receipt reader validates the
selected snapshot and schema, publication fingerprint, and checksum under the
original task's catalog scope. It never opens object storage for this document.
The Worker admits the original S3 table root, not the virtual receipt locator;
it does not lend this route to an OSS or different catalog deployment.
SQL authorization checks the base table UUID, storage root and schema fingerprint
from the selected publication. A same-name replacement cannot supply this identity.
The catalog reads historical receipt identities in bounded pages at or below
one already selected publication. A newer head does not extend that window,
and missing receipts fail instead of returning partial history. The internal
read unit is not a public retained-history enumeration.

For an authority-managed S3 publication, `SHOW FILES`, `SHOW PARTITIONS`,
`table_name$files` and `table_name$partitions` each use the signed scope of
the requested metadata relation. A grant for `$snapshots` alone does not
authorize either relation. Use `FOR VERSION AS OF` on the SQL relation to
read an earlier retained publication of that same table. A replacement table
or another catalog deployment needs its own authorization.

The Coordinator holds the selected publication through query drain. It checks
the original SDK request, schema and complete manifest membership. Each live
primary file from the SDK manifest replay must match exactly one verified file
by path, physical identity, schema, bucket count, size and row count. Missing,
repeated or substituted files fail planning. The Coordinator sends the original
snapshot metadata and file selections under a 4 MiB aggregate descriptor limit. A qualified Worker reads the exact S3 manifest version
through the task's existing tenant, catalog, deadline and object-read budget.
A newer object with the same key cannot replace it. The metadata path reads
neither data-file bodies nor a filesystem snapshot hint. Missing publication
members, incompatible schemas and expired grants fail the query.

For a retained LOOKUP merge-on-read table, the file and partition views count
physical rows in live data files. Changelog files and unmatched manifest
deletions contribute no data rows. The partition view reports deletion-vector
cardinality separately as `deleted_record_count`. An updated key can therefore
have one live SQL row and two physical records, one of which is masked. Each
metadata relation needs its own grant even when ordinary row reads are authorized.

For filesystem catalogs, `SHOW PARTITIONS FROM table_name` and
`SELECT * FROM table_name$partitions` return the twelve Paimon 2.1.1
partition fields. `FOR VERSION AS OF` selects an earlier snapshot.
Native groups the selected manifest files by their binary partition identity
and renders labels with the table’s partition keys and default partition name.
Distinct partitions can have the same display label, for example when one key
is NULL and another is the literal default name. Both partitions appear in the result.
The filesystem catalog provides no creator, updater, creation timestamp or
partition options. Its partitions have `done = false`. Historical reads
also use the filesystem snapshot view. A partition spanning different bucket
counts or an unsupported partition key encoding fails during planning. Current
external-catalog partition properties require a separate catalog read path.

For deletion-vector tables the engine pins the original main-branch snapshot
and its index manifest under the same query and catalog. It checks each vector
against an active data file in the same partition and bucket. The Native reader
sums the SDK range cardinalities by binary partition. A missing cardinality
makes that partition’s `deleted_record_count` NULL. A partition with no ranges
returns zero. The count excludes row-level DELETE markers. Index files add
nothing to the physical data file, byte and record totals.

The index read requires a live query grant, the original snapshot schema and
the stage metadata budget. Each pinned metadata object is limited to 64 MiB.
The index plan accepts up to 32,768 active file identities (16 MiB), 32,768
index entries and 32,768 vector ranges. Missing, changed or unrelated index
manifests and ambiguous or out-of-bounds ranges fail the query. This path
does not open deletion bitmaps or expose the catalog's virtual snapshots.

The `$snapshots`, `$tags`, `$schemas`, and `$options` selectors
retain exact raw document identities before dispatch. History selection bounds
Coordinator-owned work to 32,768 documents, 64 MiB for each document, 256 MiB
of aggregate encoded documents and 16 MiB of object-path/tag identity bytes.
Excess history rejects the selection before emission, rather than returning a
truncated view. Schema history enumerates SDK schema IDs without first decoding
all historical JSON. `$options` selects the freshly loaded table schema and
reports one physical metadata work unit, not one result row. The limit applies
after resolving the SDK table and its current schema. For the official local
`LocalFileIO`, history listing also examines at most 65,536 entries per
directory pass, including hints and nonmatching names. The SDK retains its
existing catalog and LATEST-hint selection rules; a missing or stale hint
may require a second bounded pass. Excess entries reject the selection rather
than truncate it. Initial catalog lookup and custom or remote SDK provider
listing remain outside this history allowance; their unpaged listings are not
qualified by the local bound. Exact evidence and split wire are unchanged.

### Physical file formats

Native scan splits retain the Paimon SDK's exact snapshot ID, physical file
location, format, byte size and file schema ID. Row counts are not byte ranges;
unknown formats and missing physical metadata fail explicitly.

Paimon 2.1.1 includes a `paimon-lance` plugin for single physical Lance files,
using Lance SDK 0.39.0, as declared in the [official release POM](https://repo.maven.apache.org/maven2/org/apache/paimon/paimon-lance/2.1.1/paimon-lance-2.1.1.pom).
The release contains the `org.apache.paimon.format.lance.jni.LanceWriter`.
Paimon continues to own the table namespace, manifests and snapshot commit.
This is distinct from a Lance Dataset directory and its version manifests.

The default role packages omit the optional Lance format plugin. The Native
scan connects the generic `physical_file_scan` read unit
to the repository-pinned Native reader ABI and public Rust SDK decoder. It retains the original
footer (SDK 0.39 defaults to the SDK-defined 0.3 spelling of the 2.0 encoding),
checks snapshot byte/row bounds, and preserves physical row positions. Worker
storage settings are resolved per authorized catalog and tenant; no global
object-store credentials or path rewrites are used.

Per-file deletion metadata contains the shared object's exact offset, length,
cardinality and physical-row domain. Native validates the SDK bitmap container,
CRC and row bounds. For an ordinary deletion vector without a retained version
receipt, the Worker opens the authorized object once and reads the header and
payload through the same handle. The task's deadline, cancellation and read
grant apply to every window of up to 8 MiB. A failed identity check stops the
scan. Retained vectors require their original exact version throughout.
When the SDK selects a merge group, the Worker filters each member’s
deletion vector at its original file positions before merging primary keys.
A Parquet member must cover every physical row declared by its footer.
Predicates on values run after the merge, so an older row cannot replace a
newer value that failed a predicate.
Historical metadata resolves the schema ID from the pinned Paimon snapshot.
Ordinary bound split planning passes the verified snapshot to a query-local
SDK scan view. Historical scans take their schema ID from that object.
The Coordinator reads the source snapshot object again before publishing
the plan, so expiry or replacement during planning rejects the scan.
The planner uses Paimon column statistics when the SDK identifies the selected
snapshot as the sample or publishes ANALYZE immediately after sampling it.
After an intervening write, column estimates stay unknown until a fresh ANALYZE.
The snapshot's physical record-count estimate remains available.

Each physical file carries its own immutable field-ID mapping and source types.
Renamed fields remain bound to their original IDs; a new field reusing an old
name reads NULL from older files rather than borrowing that old field's values.
Numeric widening and exact widening of decimal precision/scale are applied
before primary-key merge. A query projecting no primary-key columns still reads
the keys internally from the canonical logical scan schema.

The current basic merge policy includes deduplicate/first-row `ignore-delete`,
partial-update delete reset, and aggregation delete reset and retractions. The
aggregation default is the SDK's `last_non_null_value`; `collect` operates on
arrays, `merge_map` overrides/retracts keys, and default `nested_update` operates
on arrays of rows. Numeric sum/min/max/product and decimal sum/min/max are
bounded and checked, not silently coerced. A key group or complex aggregate
exceeding 65,536 versions/elements fails explicitly rather than growing memory
without bound.

Unrepresented SDK policies are rejected while planning splits, before dispatch:
partial-update sequence groups or field aggregators, collect `distinct`, nested
keys/count limits, aggregate `ignore-retract`, custom list delimiters, decimal
product, non-numeric min/max, and defaults for fields absent from an old file.
Those options are not completed support; rejecting them prevents incorrect
Native results. The production SDK plugin is not used as a second reader.

### Appending physical Lance files

The Native writer supports an unpartitioned, one-bucket append table with
`file.format=lance`, a positive `lance.native.encoder-cache-bytes` and no primary
key. Make the matching Paimon Lance format plugin and its Lance Java dependency
available to the Coordinator and Worker. For S3 storage, both Java roles also
need the Paimon S3 provider. Configure the SDK and Native storage bindings for
the same catalog and warehouse.

Set `coordinator.task.spill.max-bytes` to a positive per-task budget and configure
`worker.spill.directory` on each executing Worker. The distributed Coordinator
configuration sets the spill budget to zero by default. The task's spill and
object-write grants must both cover the write.

The MinIO qualification used Paimon 1.4.1, Lance Java 0.39.0 and a 64 MiB task
budget. SQL INSERT wrote an attempt-specific Lance file. Its byte count and
SHA-256 matched the Worker fragment, and the published Paimon snapshot named
that file. After a journal confirmation failure, a new Coordinator confirmed
the original fingerprint and the same row remained readable.

### Building a scalar index on a managed append table

For a managed append table without a primary key, use a versioned S3 or OSS
warehouse and place `indexing.base-path` in a dedicated prefix under that
warehouse. For example, on a table with a BIGINT column named `id`, run

```sql
CREATE INDEX idx_append_id ON lake.db.docs (id) USING BTREE FORCE;
```

The build pins the accepted main-branch snapshot and reads its original files.
Files in different buckets can have the same name. The full path and object
version identify each input. Keep the index versions and source snapshot
available while the generation is retained. Dropping the index permits
asynchronous release of its hold. This build path does not cover primary-key
merges or guarantee that a given query will use the index.

### Qualifying catalog-managed snapshot writes on S3 and OSS

For a versioned OSS warehouse, use the Pangrova metastore and qualify
`PAIMON_ORIGINAL_SDK_WRITE` for the catalog before creating a managed table.
On a single-bucket Parquet table with a primary key, an `INSERT` can replace
an existing key and add another key in the same snapshot. Keep the original
OSS object versions for retained snapshots. Reopening an earlier snapshot
requires its accepted commit request and the exact versions of its members.
The write grant does not authorize ordinary Worker scans.

For this single-bucket primary-key table, enroll the compaction Workers
and run `COMPACT lake.db.docs`. Compaction reads the exact OSS versions
accepted for its input snapshot, including when a newer upload occupies
the same key. Check `files_compacted` and `files_produced` in the result.
Keep the input versions available until the earlier snapshots retire.

The official Paimon 2.1.1 `CommitTableRequest` carries a table ID, nullable
`baseSnapshotUuid`, snapshot and partition statistics. The connector now binds
that UUID to the original accepted parent (null for the initial empty head),
requires it in the sealed request, and rejects a differing base or reused
snapshot identity. A server returning success, a numeric snapshot ID, a
filesystem rename, or a client reading the current head before sending the
request still does not prove that the original parent is current: the
authoritative publication transaction must compare the exact accepted parent.

The internal `PaimonSnapshotCommitPolicy` checks the catalog-issued table incarnation,
branch, immutable storage namespace, table directory, expected snapshot number
and a catalog reference revision that must change on schema, route or branch changes,
including rollback to an earlier snapshot. A prepared
write seals the whole typed SDK request, including statistics, against its
journal fingerprint. Snapshot properties can carry the parent and membership
commitments; properties are not conditions unless the authoritative server
enforces them. Reject unsealed writes and alternate writers that bypass this
condition. The coordinator uses an internal publication API.

Exact object membership is shared with other formats at the level where the
semantics really match: ordered object identity, acknowledged immutable backend
version, byte length and content checksum within an independently identified
storage namespace. The table format, not the byte store, determines which
objects are actually reachable. Paimon's closure includes its branch schema,
base/delta manifests and any changelog, index, statistics and selected data
objects. Verify the sorted closure against trusted receipts in bounded memory
and retain those rows. A digest alone is not enough to open a historical version.

The internal PostgreSQL backend (migration V178) implements this decision for
ordinary append on the main branch of a **catalog-owned** table. Its database
head is the only pointer. Prepare retains the exact bounded SDK request and
ordered version rows, rechecks the membership digest, then seals the inventory
against future inserts as well as updates. Publish checks the live execution
owner, current catalog descriptor and its fingerprint, tenant membership,
table authorization, durable write handle, schema, parent and SDK request.
It advances the head and finalizes the existing write journal in one database
transaction. Abort uses the same lock and cannot reverse a publication.
A failed transaction exposes neither a new head nor a successful receipt.
Maximums are 4 MiB per canonical request and 1,048,576 objects per prepared
snapshot; rows are inserted in batches of 256. Larger scopes fail closed.

The original integration test used real PostgreSQL, Paimon 1.4.1 request/handle codecs,
current grants and the execution journal for both storage namespaces. It tests
concurrent writers, denied access, an injected rollback, ambiguous-response
replay and sealed membership. Object-version rows are fixtures, **not** cloud
receipts. No provider SDK is used by the authority; storage adapters must
supply exact receipts through the filesystem SPI.

The current private Paimon 2.1.1 host regression also uses real PostgreSQL
and isolated S3 and OSS SDK fixtures. `PaimonSdkSessionTests` verifies the
accepted retained split descriptors from three generations for each provider;
this is not public Native or cloud qualification.

The private append path covers two different SDK read paths:

- The SDK asks for the latest snapshot while planning an append. The writer
  receives its **original accepted parent**, not the latest filesystem key.
  Its pending execution, current grant, table incarnation, schema, provider
  namespace, reference revision and snapshot ID must still match. If another
  writer advances the head first, this append must be replanned as a new
  execution. An ambiguous response to an already prepared commit instead
  replays the exact retained request; it does not replan the write.
  After Coordinator takeover the current execution owner can resume a
  nonempty write only from the original sealed SDK request and membership.
  Recovery rechecks the current grants, deployment, table and commit
  fingerprint. It can confirm an accepted publication or publish against
  the original parent without staging objects or reissuing worker tasks.
  A missing seal leaves the nonempty write pending. An elected empty append
  can finish from its verified zero-row receipts without a new snapshot.
- The SDK opens a path when it asks for a specific snapshot ID. The historical
  filesystem view exposes only that accepted ID, projecting the snapshot JSON
  embedded in the original catalog request. It never writes a snapshot file.
  It checks the complete bounded inventory against the catalog's member count
  and digest, including each object's exact provider scope, key and version.
  Other snapshot IDs, filesystem hints, tags and other branches cannot supply a
  substitute. Each reader must independently declare support for exact-version
  reads, even when the writer already verified its own storage provider.
  A reader without that capability fails before requesting object metadata
  or charging a range. The SDK reads manifests and data from the accepted
  versions. This view covers a single generation.

The append inventory walker currently qualifies ordinary append-only snapshots
on the main branch. Keyed, delete, changelog, index and schema-transition
layouts that this walker cannot prove are rejected, rather than treated as
ordinary appends. The connector tests replace current objects and poison
filesystem snapshot and hint paths; the database tests validate authorization,
two successive publications and retained historical evidence. Neither test is
a real-cloud qualification or a grant of reclamation authority.

A private V183 staging contract records each SDK-generated immutable object
name before writing any bytes. Only an original pending write with the
current execution fence and original table-rooted filesystem profile can
reserve and start a physical PUT. The permanent reservation cannot be reused,
including after an unknown response, abort or restart. The actual provider
ACK identifies the immutable version; verification reads only that version in
bounded ranges and recomputes its expected SHA-256. Catalog prepare accepts a
selected object only if it was verified for this exact write or inherited
from its exact previously accepted parent. Missing ACK evidence never becomes
a successful read from the latest key. An orphaned or uncertain write remains
unreclaimed until a separate drain/retirement protocol can prove safe cleanup.

The private SDK FileIO factory uses one shared object accessor for
reservation-addressed PUT and retained-version reads on both providers. Each
open draft reserves bounded local disk capacity before writing, with a
256 MiB maximum per file and a configurable aggregate ceiling up to 1 GiB;
oversized or incomplete writes cannot be prepared. Multipart is not
qualified. SDK schema enumeration projects only the original admitted schema,
not the live warehouse. SDK best-effort initialization/commit cleanup never
deletes an object; its explicit false response leaves all uncertain bytes
under durable retirement ownership. An append freezes the combined verified
inventory before the official snapshot commit, rejecting further writes.

The private append session composes the same host-authorized parent,
reservation and preparation ports with the official SDK HTTP commit and
streaming SDK reader. An integrated test runs this entire chain on migrated
PostgreSQL with file-backed S3/OSS SPI fixtures, actual Parquet writes, a
lost success response after the accepted catalog commit, and exact-wire
replay without further storage I/O. The test replaces current objects
with equal-length unrelated bytes; both accepted generations retain their
original rows, and a revoked read owner cannot admit a subsequent scan.
This proves the private bounded path and the catalog transaction, **not**
production cloud availability. The append session remains internal. Exclusive
table provisioning, recovery of staged files before prepare, multipart writes,
and real S3/OSS qualification remain open for public writes.

This backend is not a public REST service. Do not attach it to an independently
writable filesystem or external catalog, or treat it as a mirror. Production
write activation still needs exclusive catalog provisioning, complete independently
derived SDK closure and retained reads on real S3 and OSS, external-client
compatibility, and crash/upgrade testing. Branch
writes, physical/CDC writes and retention/GC are not enabled by this increment.

### Accepted catalog system-table views

The private accepted-catalog reader can inspect a specifically retained main
branch publication, using its unchanged request wire, exact schema object and
provider-version membership. It qualifies the following single-generation
views on the append-only subset:

- `$snapshots` resolves one explicit accepted snapshot, not a filesystem
  earliest/latest range or an implied history.
- `$schemas` and `$options` read the original authenticated schema bytes.
  SDK table instances may add dynamic options, so a caller's field-identical
  schema or current catalog options are not suitable substitutes.
- `$manifests`, `$files`, and `$partitions` use the official SDK read
  models against that retained generation. A bounded manifest walk first
  proves the complete sealed closure. Manifest names and sizes must match their retained objects. Each file
  row must match the primary data file’s path, size and row count.
  Each partition must also match its manifest-derived row, byte and file
  totals. Aligned sidecars remain in the retained inventory and do not
  contribute to primary file statistics. A swallowed or partial
  SDK result cannot complete successfully. Rows are streamed, but the
  official SDK may materialize the already bounded metadata plan.

The three-generation integrated test checks every view on a real partitioned
Paimon table backed by both provider SPI fixtures, after replacing mutable
current object versions. It also compares every directly mapped snapshot and
schema field with the original SDK system-table layout. These are internal
inspection contracts, not activated SQL routes: full authority-backed history,
branch/tag/consumer/audit state, external-catalog semantics, real cloud
qualification, and public column/option visibility policies remain distinct
acceptance work.

### Retained scan statistics

Schema discovery alone leaves statistics unknown for a published snapshot.
On a managed S3 append table with fixed buckets, an explicit bucket key,
Parquet and `write-only=true`, `ANALYZE TABLE` reopens the accepted SDK
manifest lists and data file metadata at their original versions. It checks
the complete file inventory and per-bucket sequence ranges. The result
reports rows and primary data bytes. The statistics catalog records one work
unit for each primary data file, even when the SDK groups files into splits.
For example, compacting four pairs of adjacent files across two buckets
reduces eight files to four while preserving the row count. A subsequent
append to both buckets produces six files. Each collection is bound to the
selected publication, including after a new version replaces a manifest key.

Other retained append tables can use the original accepted snapshot's row
estimate without opening object storage.
The statistics reader and the retained SDK snapshot loader both verify the
original commit kind, parent, and member digest before consuming the summary.
Byte size, work units, and column statistics are not inferred from that summary;
primary-key tables do not use its physical record count as a logical estimate.
After the reader holds the original publication and verifies its complete
SDK plan, scan statistics count primary data bytes and independent work units.
Append and qualified primary-key scans validate the catalog's canonical
receipt pages without sorting a second copy. The SDK still opens the complete
selected inventory within its original limits.
Append scans count rows and files. Merge-on-read scans count complete buckets
and leave logical rows unknown until the merge. Merge-on-write scans count
visible files and subtract the selected deletion vectors from physical rows.
If any vector lacks a cardinality, the logical row count stays unknown.
Index and sidecar bytes remain separate from primary data size and still
consume the applicable read budgets.

### Stable retained whole-file checkpoints (internal)

The private retained append reader can also enumerate stable whole-file splits.
Each opaque split identity binds the accepted catalog publication, immutable
object receipt and exact row count. The SDK plan must reconcile every primary
data file with the retained manifest, including sizes, schema and row coverage,
before any split is returned or rows are delivered. Its execution-local scan
reuses that plan across all files, without re-enumerating manifests for each
split. A consumer may checkpoint a successfully completed file and reopen the
remaining exact files. This is not a global SQL row order, row-offset seek, or
public Dataset admission.

### File metadata snapshot evidence

The `<table>$files` relation selects the active files of a single Paimon
snapshot. A read validates one snapshot object and verifies each selected
manifest's location under this table, length, and SHA-256 digest. A manifest
from another snapshot is not interchangeable even when its bytes match.
For `$files` and `$partitions`, an explicit `FOR VERSION AS OF` uses the
selected snapshot's original read schema. For example, after a column rename,
historical file statistics retain the earlier field name. A current read
uses the new name even when the DDL did not create a new data snapshot.
Evidence hashing streams the original wire transcript rather than copying
all manifest contexts into a second aggregate buffer. Planning still retains
active file identifiers; this is not a constant-memory planning guarantee.

### Registering an external Paimon snapshot on OSS

A catalog with a separate `external_read_root` and explicit OSS credentials
can register a fixed main-branch snapshot under the signed
`PAIMON_OSS_EXTERNAL_METADATA` role. Use the snapshot object path and the
same numeric version in both places.

```sql
REGISTER TABLE lake.db.events
LOCATION 'oss://paimon-external/external/events/snapshot/snapshot-1' VERSION 1;
UNREGISTER TABLE lake.db.events;
```

The Coordinator uses the Paimon SDK to identify the snapshot UUID and its
schema. Budget for two reads of both metadata objects, including independent
verification of their original OSS versions. A replay requires both original
versions even if a newer object has identical bytes. Keep those versions
available at the provider for the lifetime of the registration.

Registration alone grants no SQL row access and copies no table data.
To enable an ordinary `SELECT`, independently qualify `PAIMON_V161_OSS_READ`
on both the Coordinator and the original Worker. This role supports an
unpartitioned, append-only Parquet snapshot with schema ID 0 and no primary
key, deletion vectors, dependent files or schema evolution. Keep the metadata
role installed so the Coordinator can verify the original isolated SDK.
The signed read inventory binds the tenant, deployment, registration ID and
payload digest to the exact snapshot, schema, manifests and DATA versions.
It also names the original Worker incarnation and Native inventory. The
inventory allows at most 256 objects and 8 MiB of metadata. The signed
report must fit within 1 MiB.

Use the Dataset release manifest and the Worker's phased startup flag
`--dataset-await-signed-release=PAIMON_V161_OSS_READ`. Sign the report for
the newly published Worker identity before starting queries. A replacement
Worker needs its own fresh qualification. Once the registration and reader
are both active, a user with the required table and column permissions can
run `SELECT id FROM lake.db.events`. The Coordinator applies query policies
and checks the SDK manifest against the signed inventory. The Worker proves
the exact original task over mTLS before opening the authorized OSS versions.
A missing original version fails the read even when a newer object exists at
the same key. Keep the original versions for the full query lifetime.

Unregistering releases the catalog name and prevents new reads through the
old registration. It leaves the provider's snapshots, schemas, manifests and
data files intact. The read qualification grants no writes, maintenance,
retention or garbage collection rights.

A registered name remains reserved against managed CREATE and rename targets
until unregister. Registering over an existing physical table is rejected.
The catalog serializes conflicting registration commits across Coordinators.
Direct changes made outside Pangrova by another SDK require separate coordination.
