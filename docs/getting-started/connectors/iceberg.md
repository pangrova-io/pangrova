---
title: "Iceberg"
description: "Apache Iceberg connector configuration and feature support"
---

# Iceberg

Configure the Iceberg connector and review supported table features.

### Ambiguous commits

A catalog commit timeout or an interruption after submission has an UNKNOWN
outcome unless a durable commit marker proves publication. An unchanged
snapshot after the verification grace period does not prove failure: the remote
commit may still finish. UNKNOWN commits retain their staged files and must be
reconciled before retrying; they are not reported as retryable transient errors.

For managed Iceberg writes and compaction on versioned S3 or OSS, a lost
PostgreSQL commit reply can be resolved for an individual object. The writer
must already have the provider's original version ID. It reopens the same
reservation under the current lease and permissions and requires an exact
match before verifying the stored bytes. This check never repeats the upload
or the receipt update. For a batch of elected Worker outputs, the catalog
rechecks every original assignment and object version in one transaction,
including both the data and position-delete slots of a CDC update. A missing
provider version, an uncommitted receipt or a revoked grant stops this path. A verified object alone cannot prove catalog
publication.

### Exact Worker reads

Worker compaction checks its local cancellation signal and deadline while
reading the accepted header and group files. Issued writes check the original
task deadline and interruption during parent metadata decoding. CDC uses its
own task deadline and interruption checks. These checks also apply to buffered
bytes after a seek. A provider call already in progress can take time to return.

A range already charged to a delete-aware group or CDC task keeps its charge
on cancellation. The reader discards its private buffer and closes the response.
If the response cannot confirm release, the stream keeps its original lease
and the storage provider cannot retire.

Metadata scans use the full catalog, schema and metadata table name when assigning Native splits. Tables such as `$refs` and `$manifests` keep that identity through worker dispatch.

## Iceberg Connector

Apache Iceberg provides ACID transactions, schema evolution, and time travel on data lakes.

### Catalog Configuration

The YAML below is a reference format; automatic startup registration is planned.
Use the SQL registration path below to create the runtime catalog.

```yaml
# etc/catalog/my-iceberg.yml
connector: iceberg

properties:
  type: hadoop          # hadoop, hive, rest, jdbc
  warehouse: "/var/lib/pangrova/iceberg"
  # uri: "thrift://hive-metastore:9083"  # Required when type=hive
```

### SQL Registration

```sql
CREATE CATALOG my_iceberg
USING iceberg
WITH (
  'type' = 'hadoop',
  'warehouse' = '/var/lib/pangrova/iceberg'
);
```

### Scoped S3 catalog

For S3 and qualified S3-compatible endpoints use the JDBC metadata catalog
and the exact same explicit storage route on Coordinator and Worker. See
[the S3 example](../../configuration/connectors.md#example-iceberg-on-scoped-s3).
The warehouse, endpoint, region, path-style and TLS settings are immutable
literals. Only credential values may use secret references. The SDK uses
catalog-scoped sync and async S3 clients, not ambient credentials. All metadata
and objects must remain under the configured warehouse directory. REST-vended
S3, Hadoop S3A, OSS aliases and implicit credentials are not part of this cohort.
For logical batch deletion the Iceberg client sends the required Content-MD5
header to S3-compatible endpoints. In a versioned bucket this creates delete
markers and retains prior object versions.
Training Dataset artifact reclamation additionally requires an actual versioned
S3 bucket and exact creation receipt.

For a managed Iceberg v2 table whose publications have original object receipts
in the Coordinator’s PostgreSQL JDBC catalog, a data query such as
`SELECT id FROM lake.db.docs FOR VERSION AS OF 12345` uses the chosen
snapshot’s committed metadata, manifests and Parquet file versions. The catalog
must use the same database and schema as its publication ledger. Discovery
checks the live JDBC metadata pointer, and each file split carries its
original S3 version and table root. A later same-key replacement can change
the bytes returned by an ordinary S3 GET while this query still returns the
selected snapshot’s rows. Missing receipts or a changed managed table identity
fail the query. This read path covers whole Parquet data files without delete
files. This enrolled exact-version cohort exposes read-only capabilities.
Ordinary SDK data and metadata mutations are not supported on it; incremental
scans and index-assisted reads require separate support.

For this managed S3 cohort, query `docs$snapshots`, `docs$history` or
`docs$refs` to inspect the accepted metadata. The Worker opens the exact
version of the complete Iceberg metadata JSON pinned by the catalog. The
Coordinator verifies the table UUID, root and retained membership before
issuing that read. Replacing the object at the same key cannot redirect it.
A missing version or mismatched ownership fails the query. The grant covers
only the selected metadata table. It does not authorize manifest reads for
`docs$files` or `docs$manifests`.

A logical Dataset definition does not establish a retained dataset version.
Publishing a reference-backed Dataset from this cohort requires a
receipt-backed hold, which is not yet available. Legacy SDK-tag retention for
Dataset publication, scalar-index construction and materialization is not
admitted for these tables. Ordinary Iceberg tables retain their existing
support.

This capability boundary does not qualify a concurrent first enrollment,
migration of previously acquired holds, already-issued asynchronous writes,
or physical reclamation.


### Managed writes on versioned OSS

Use a JDBC catalog with a canonical `oss://` warehouse and the catalog's
`native.storage.oss.*` settings. The signed Iceberg writer must cover the
authenticated tenant and this catalog revision. Create the namespace before
issuing `CREATE TABLE`. Each subsequent `INSERT` must use the accepted
parent and preserve the exact OSS versions of the data and metadata objects.
A later upload to the same key cannot replace a retained object in that
publication. Keep versioning enabled and retain the referenced versions.

For a managed format version 2 table, run `COMPACT lake.db.docs` with
Workers authorized for Iceberg compaction. The task reads the object
versions recorded for the selected snapshot and publishes a replacement
snapshot. Check the input and output file counts in the SQL result.
Keep the input versions while any retained snapshot still references them.

The signed writer grants no ordinary Worker scan or metadata-table access
to the managed OSS warehouse. Reading a registered external OSS snapshot
requires an independent registration, a separate read grant and its own
immutable object inventory.

### Automatic retirement of materialized outputs

Automatic retirement of a published Iceberg materialization requires the
original managed allocation and its single published snapshot. Another tag
or branch protects the table even when it points at the same snapshot.
Rolling back to the original snapshot leaves later files outside the
allocation. The collector retains the table when it sees additional history,
a different sequence number or separately attached statistics files. Keep
the output namespace isolated from external writers during retirement.

### Scalar index snapshots on managed S3 tables

For a receipt-backed, delete-free Parquet snapshot, configure
`indexing.base-path` as a dedicated directory below the same S3 warehouse.
For example, use `s3://fixture-bucket/warehouse/indexes` with a warehouse
at `s3://fixture-bucket/warehouse`. The catalog's scoped file service
rejects local paths and paths outside the warehouse.

A scalar build such as `CREATE INDEX idx_id ON lake.db.docs (id) USING HASH`
uses the authenticated catalog session and the exact accepted file versions.
The construction attempt holds the original publication fingerprint and
physical table identity. It leaves the Iceberg metadata pointer unchanged.
During automatic refresh, consecutive appends can reuse the original scalar
artifacts when the SDK proves every parent link and every old file retains
its exact version and digest. After `COMPACT`, a new build uses the rewritten files. The earlier attempt
keeps its own hold until its readers drain and the index lifecycle authorizes
release. Dropping one index does not expire the older table snapshot or
release another build's hold.

### Index snapshots on ordinary Iceberg tables

An index build keeps its own Iceberg snapshot tag. After `COMPACT`, an
index on the previous snapshot can still read that snapshot while a new
generation binds to the rewritten files. Releasing the old generation
allows a later `expire_snapshots` call to expire that snapshot if no other
reference protects it.

Keep the tags managed by Pangrova unchanged. For a managed pin the tag
must identify the original snapshot and carry the full retention period
set by Pangrova. Discovery, reuse, release and snapshot expiration reject a
branch in place of that tag, a missing retention setting or a shortened
lifetime. This mechanism applies to ordinary SDK tables only.

For managed Iceberg on versioned OSS, set `indexing.base-path` to a dedicated
prefix under the warehouse, for example `oss://my-bucket/warehouse/indexes`.
A scalar HASH build reads the selected data files and records the original
object versions of its index files. Keep these versions available across
Coordinator restarts. A successful build alone does not establish that a
particular query used the index.

### Catalog Types

| Type | Description | Required Properties |
|------|-------------|-------------------|
| `hadoop` | File-system based catalog (default) | `warehouse` |
| `hive` | Hive Metastore backed catalog | `warehouse`, `uri` |
| `rest` | REST catalog (e.g., Polaris, Unity) | `uri` |
| `jdbc` | JDBC backed catalog | `warehouse`, `uri`, `jdbc.user`, `jdbc.password` |
| `meta` | Internal Meta-managed catalog (official SDK with Meta pointer CAS) | `warehouse`; verified Meta descriptor with internal native-format owner |

### Meta-managed catalog

In explicit Coordinator Meta mode, a serving Iceberg catalog may select
`type=meta` only when its verified Meta catalog descriptor records internal Meta
native-format ownership (and selects the matching `meta` configuration). The
Coordinator then binds the catalog-owner authority port and routes every
namespace/table binding and current metadata-location compare-and-set through
the selected mTLS SourceAuthority channel. A configured `type=meta` without that
verified owner, or an internally owned descriptor configured as an external
catalog type, is rejected. External `jdbc`, `rest`, `hive` and `hadoop`
catalogs keep their own catalog as sole commit authority and are never routed
through Meta-managed table operations.

For a Meta-managed catalog the official Iceberg SDK still writes metadata JSON,
manifests, snapshots, history, statistics and data files to the configured
warehouse. Meta stores only small namespace bindings and the current/previous
metadata-location pointer with a monotonic head revision. A concurrent
writer whose expected pointer or revision is stale receives a commit conflict.

To create a table, use the fully qualified name of an existing namespace.
The authenticated principal needs `CREATE_TABLE` on that schema or a broader
scope. For example, in the `lake` catalog run

```sql
CREATE TABLE lake.sales.orders (id BIGINT);
```

This path accepts ordinary column declarations without defaults, embeddings,
Z-ordering or `IF NOT EXISTS`. The Coordinator binds the SDK metadata to the
original SQL request and its execution owner. MetaServer publishes the name,
table UUID, warehouse root and first head revision together. Replaying the
original request returns its receipt. A new request for the same name fails
with a conflict.

On load and refresh, the SDK checks the table UUID, warehouse root,
metadata location and format version against the catalog binding. Managed
tables cannot move to a different root. A create or update acknowledgement
must identify the submitted metadata location and expected next revision.
A mismatch leaves the commit outcome unknown. Preserve the files and check
the authoritative table state before attempting another operation.

Planning from an already selected Meta-managed snapshot uses the original
SDK metadata summary's row-count and file-size values as costing estimates.
Missing or invalid summary values remain unknown. These estimates are not
exact COUNT results; the declaration alone does not establish source work
units or column-level statistics without the original manifest inventory.

Keep `write.metadata.delete-after-commit.enabled` disabled. The managed
catalog rejects automatic deletion of old metadata and direct SDK snapshot
expiration, including transactional expiration. Use the connector's
metadata-only expiration procedure to retire snapshots. It updates the
catalog pointer and retains the physical files.

For a Meta-managed table, `ALTER TABLE lake.sales.orders RENAME TO purchases`
keeps the table UUID. An unqualified destination uses the source schema.
Cross-catalog moves are rejected. The caller needs `RENAME_TABLE` on both
schemas and `CREATE_TABLE` on the destination.

SQL `DROP TABLE` requires `DROP` on the source schema and removes the binding.
Both operations bind the accepted SQL statement, table UUID, head revision and
metadata location to the current authorization revision. A stale handle cannot drop
a replacement under the same name. Metadata, manifests and data files
remain in the warehouse for readers and backups. Recreating the name does
not reclaim this storage. Physical cleanup requires separate proof that
no protected snapshot still references the files.

Use `dropTable(identifier, false)` to remove a binding through the Iceberg
SDK. The single-argument overload requests a purge, as does an explicit
`true` argument. Both fail before changing the binding. Automatic physical
retirement of materializations is unavailable for this catalog type.

If a mutation acknowledgement is lost, the client can query the exact
original operation once within the remaining request deadline, for at most
two seconds. It never resends the mutation. An absent receipt at the observed
revision does not exclude a later commit. If the result of a table creation
or pointer update remains uncertain, the Iceberg SDK raises
`CommitStateUnknownException` and preserves the files that the commit may
reference. Check the current table metadata and snapshot history before
retrying or removing any files.

Meta never receives manifest lists, manifest files, snapshot bodies or data
files, and no PostgreSQL JDBC `iceberg_tables` connection is opened for this
catalog type. The current qualified scope uses a local warehouse SDK fixture
plus typed client/state-machine qualification; live external REST deployment
and a full SQL deployment path remain separate qualification work.

For a PostgreSQL-backed JDBC catalog, a query that names a table using its exact catalog spelling can resolve it without enumerating the namespace. The planner still binds the selected snapshot and authorizes the source. Case-insensitive aliases use the catalog spelling.

An ordinary JDBC table read shares its catalog table observation between name
resolution, physical identity checks and snapshot selection within the same SQL
compilation. Split planning checks the current table identity separately before
enumerating that selected snapshot.

The selected read schema is encoded once for the connector handle and its
fingerprint. Historical reads use the selected snapshot's schema even when the
current table has a different schema.

The connector uses the published Apache Iceberg 1.12.0 SDK. Its JDBC catalog
initialization scopes metadata discovery to the actual connection's physical
catalog/schema and exact table and column spelling; the SDK retains ordinary
SQL, DDL and catalog pointer compare-and-set ownership. PostgreSQL startup
serializes concurrent bootstrap in the same database/schema, with a bounded
lock wait. With `jdbc.init-catalog-tables=false`, both catalog tables must
already exist in that schema. The local PostgreSQL fixture verifies distinct
schemas, independent initialization and V0-to-V1 migration with retained
Parquet rows. This does not qualify distributed catalog startup or cloud paths.

### Iceberg Feature Boundaries

| Feature | Status | Notes |
|---------|--------|-------|
| Schema evolution | Supported | ADD/DROP/RENAME COLUMN |
| Iceberg v3 `unknown` | Supported for optional top-level columns | Reads return NULL, writes omit the physical Parquet column, and ALTER COLUMN TYPE can introduce a concrete type. Non-NULL writes are rejected. |
| Partition evolution | Supported | SET PARTITION SPEC |
| Time travel | Supported | FOR SYSTEM_TIME AS OF / FOR SYSTEM_VERSION AS OF |
| MERGE INTO | Supported | Row-level deletes via position delete files |
| INSERT OVERWRITE | Supported | Dynamic and static overwrite |
| COMPACT / OPTIMIZE | Connector procedures and standalone statement | `CALL catalog.compact(...)` performs compaction; the standalone SQL statement uses the controlled maintenance backend. Qualified delete modes and distributed rewrite acceptance remain scoped. |
| Clustering | Native sort declaration or interleaved keys | [Bounded Iceberg v2 rewrite](../../sql-reference/maintenance.md#clustering) with Worker staging and fenced Coordinator publication |
| CDC | Append and bounded row mutations | [CDC SQL](../../sql-reference/streaming.md) lists the table, source partition, and row-image requirements |
| VACUUM | Controlled statement and procedure; physical reclamation unqualified | Standalone VACUUM uses the controlled table's orphan-cleanup policy age (connector minimum 24 hours), not snapshot expiration. The current cleanup path is not qualified for exact physical reclamation; procedure execution and reported counts do not prove complete deletion. |
| Hidden partitioning | Supported | year/month/day/hour/bucket/truncate transforms |
| Metadata tables | Partially supported | `$snapshots`, `$history`, `$refs`, `$manifests`, `$partitions`, and supported projections of `$files`/`$entries`. |

The published Iceberg 1.12.0 internal manifest codec does not qualify physical
`FIXED` partition fields: an independently decoded actual manifest from the SDK
fails standard Apache Avro decoding. Pangrova rejects these partition
specifications before creating data or committing a supported write, and rejects
selected manifest reads that contain the affected specification. An unused
historical partition specification alone does not reject an unrelated selected
snapshot. Operations that traverse all retained manifests, such as purge or
expiration, must preflight that retained scope. Incomplete reachability
prevents orphan enumeration and deletion. Ordinary FIXED data columns and
transforms that produce non-FIXED partition fields (such as bucket) are not
subject to this defect. Local official SDK tests qualify the public Avro data
writer/reader and independent fixed-byte representation; ordinary Avro data
files are not yet supported by Pangrova Native or JVM page sources. They are
rejected rather than interpreted as Parquet.

Metadata Avro containers support `null`, `deflate`, and `zstandard` compression.
The Native reader rejects unsupported codecs and malformed or oversized blocks.


Snapshot expiration changes only catalog metadata on its exact selected SDK
base. The connector keeps physical data, manifests and old metadata files,
reports zero deleted files, and emits no file-removal cache hint. Automatic
metadata deletion on commit is incompatible with this operation and is rejected.
JDBC uses the official metadata-pointer CAS; local Hadoop ordinary behavior
remains supported but is not a cross-process publication guarantee. Independent
cloud/deployed authority and physical reclamation remain separately qualified
operations. The procedure's name resolution is not an atomic identity handoff
from an earlier Coordinator observation; full external-concurrency lifecycle
qualification still requires that authority.

### Snapshot metadata

Incremental append eligibility follows the snapshot parent chain over `(base, target]`.
Snapshot IDs need not increase: a retained snapshot with ID `900` can be the parent
of snapshot `800`. Both endpoints must exist, and the base must be an ancestor of
the target. Equal existing endpoints represent an empty interval. Every intervening
commit must be an append without delete manifests; an overwrite is not append-only
even if it creates no delete manifest. These checks follow the
[Iceberg snapshot specification](https://iceberg.apache.org/spec/#snapshots).

The `$history` SQL table returns one row per snapshot-log entry. Its
`made_current_at` column is a timestamp with time zone. A retained snapshot
keeps its recorded `parent_id` after its parent expires. If a log entry's own
snapshot is missing, its parent is NULL and `is_current_ancestor` is false.

`SELECT * FROM catalog.schema.table$snapshots` and
`SHOW SNAPSHOTS FROM catalog.schema.table` expose retained Iceberg snapshots.
Expired snapshots are absent; an empty table returns no rows.

| Column | Type | Meaning |
|--------|------|---------|
| `committed_at` | `TIMESTAMP WITH TIME ZONE` | Commit instant, preserving the SDK's source milliseconds exactly |
| `snapshot_id` | `BIGINT` | Snapshot identifier |
| `parent_id` | `BIGINT` | Parent snapshot, or NULL |
| `operation` | `VARCHAR` | Commit operation |
| `manifest_list` | `VARCHAR` | Manifest-list location, or NULL for legacy embedded manifests |
| `summary` | `MAP<VARCHAR, VARCHAR>` | Snapshot summary, excluding the separate `operation` field |

```sql
SELECT snapshot_id, committed_at, operation, summary
FROM my_iceberg.analytics.orders$snapshots
ORDER BY committed_at DESC, snapshot_id DESC;
```

A missing or empty JSON summary produces NULL. A summary containing only an
operation produces an empty map. Snapshot timestamps are read as exact instants,
without floating-point conversion or invented sub-millisecond precision. See the
[metadata query support matrix](../../sql-reference/versioning.md#metadata-queries)
for the other public selectors and remaining SDK-schema parity limits.


### File and manifest-entry metadata

For Iceberg v2/v3 tables, `$files` exposes live data and delete files.
`$entries` also includes deleted entries and reports the same physical fields
inside `data_file`, alongside entry status and snapshot and sequence numbers.
Both expose the original field-ID maps for `column_sizes`, `value_counts`,
`null_value_counts`, and `nan_value_counts` as `MAP<INTEGER, BIGINT>`.
`lower_bounds` and `upper_bounds` carry the SDK's binary encodings as
`MAP<INTEGER, VARBINARY>`. A missing metric map yields SQL NULL and an empty
map remains empty. The two selectors also expose encryption key metadata,
split offsets, equality and sort-order IDs, first row IDs, and any referenced
data file, content offset, and size for delete vectors. The
`readable_metrics` struct groups counts and typed bounds under the source
column names from the selected table schema. A renamed column keeps its
original metrics through its Iceberg field ID. An added column has NULL metrics
in files written before that column existed. On tables containing GEOMETRY or GEOGRAPHY,
the SDK declares `readable_metrics` and the connector rejects projections
that request it, including `SELECT *` and aliased metric projections. For
example, `SELECT file_path AS location, record_count AS n FROM orders$files`
reads the physical fields without materializing the geospatial metrics. Iceberg UNKNOWN or a
nanosecond timestamp-with-zone source column currently limits the available
schema to physical columns because Pangrova cannot express the nested bounds.

### Partition statistics

`SELECT * FROM catalog.schema.table$partitions` and
`SHOW PARTITIONS FROM catalog.schema.table` expose the current snapshot's live
file statistics for Iceberg v2/v3 tables. Data, position-delete and equality-delete
files contribute to their respective counters. Partitions containing only delete
files are included; deleted manifest entries are excluded. Empty input has no rows.

| Column | Type |
|--------|------|
| `partition` | Unified partition STRUCT |
| `spec_id` | INTEGER |
| `record_count` | BIGINT |
| `file_count` | INTEGER |
| `total_data_file_size_in_bytes` | BIGINT |
| `position_delete_record_count` | BIGINT |
| `position_delete_file_count` | INTEGER |
| `equality_delete_record_count` | BIGINT |
| `equality_delete_file_count` | INTEGER |
| `last_updated_at` | TIMESTAMP WITH TIME ZONE |
| `last_updated_snapshot_id` | BIGINT |

Unpartitioned tables omit `partition` and `spec_id`. Spec evolution preserves the
SDK's distinction between absent dimensions and explicit NULL values. Signed
floating zeros remain distinct partition keys, while all NaN payloads form one
key. Statistics are file metadata counts, rather than the result of applying
row-level deletes to data records.

`last_updated_at`, `last_updated_snapshot_id` and `spec_id` come from one record
at the maximum retained entry snapshot commit time. Tied timestamps may choose
any matching record. If all contributing entry snapshots have expired, both
last-update fields are NULL and `spec_id` is zero, matching the Iceberg SDK.
The same base-table SELECT privilege and row/column policy protections apply to
both metadata SQL forms.

Ordinary scans reject equality deletes unless an independently qualified
reader covers the selected snapshot and every delete dependency. A registered
external OSS snapshot can use the signed mixed-delete path for its exact
data, position-delete and equality-delete versions. Registration alone does
not grant that access. Unqualified projections and aggregates fail during
planning. Native admission also rejects unqualified or unknown delete types.

Iceberg v3 deletion-vector reads select the Puffin blob by its referenced data
file and preserve 64-bit row positions. Native reads the header, fixed tail,
footer and selected blob through the same file handle; unrelated packed blobs
are not downloaded. The serialized JSON footer is limited to 64 MiB and the
selected serialized bitmap to 256 MiB. Oversized inputs fail before a request
for that range. These are per-input limits, not a guarantee on decoded bitmap
memory or aggregate query RSS. Readers validate the container, payload
length, IEEE CRC-32 and cardinality before applying deletes. Ambiguous or missing
blob identity and corrupt payloads fail the query; compressed Puffin footers and
compressed DV blobs are currently rejected explicitly.
