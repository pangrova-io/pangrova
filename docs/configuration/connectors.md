---
title: "Connector"
description: "Iceberg, Paimon, S3, storage backend, and catalog file configuration"
---

# Connector

Connector and catalog configuration keys.


## Connector Configuration

Register connectors through SQL `CREATE CATALOG ... USING ... WITH (...)`.
Per-catalog YAML files in `${PANGROVA_CONF_DIR}/catalog/<name>.yml` describe a
`connector` and a flat `properties` map, but automatic startup registration is
planned. Creating a file does not create a runtime catalog. See
[Catalog Management](../getting-started/catalogs/catalog-management.md) and the
[configuration examples](#catalog-configuration-catalognameyml) below.

---

## Storage Backend Configuration

Storage settings depend on the connector SDK and Native storage implementation.
The provider variables below are configuration references, not evidence that every
provider works across every read/write/AI path. Native reads and governed AI blobs
require the authorized catalog/tenant storage binding; SDK environment defaults alone
do not establish that binding. See [Worker Configuration](worker.md).

For SDK-backed catalog operations, configurations may include:

1. **Environment variables** in `pangrova-env.sh` — global defaults for all catalogs
2. **Per-catalog properties** in `catalog/<name>.yml` — override per data source

### AWS S3

| Variable / Property | Type | Required | Description |
|---------------------|------|----------|-------------|
| `AWS_REGION` | string | Yes | AWS region (e.g. `us-east-1`) |
| `AWS_ACCESS_KEY_ID` | string | Static auth | S3 access key ID |
| `AWS_SECRET_ACCESS_KEY` | string | Static auth | S3 secret access key |
| `AWS_ROLE_ARN` | string | IAM auth | IAM role ARN for AssumeRole (preferred over static keys) |
| `AWS_SESSION_TOKEN` | string | No | Temporary session token (for STS-based auth) |
| `AWS_ENDPOINT_URL` | string | No | Custom S3 endpoint (for MinIO, Ceph, R2, LocalStack) |
| `s3.endpoint` | string | No | Per-catalog S3 endpoint override |
| `s3.access-key-id` | string | No | Per-catalog access key override |
| `s3.secret-access-key` | string | No | Per-catalog secret key override |
| `s3.region` | string | No | Per-catalog region override |
| `s3.path-style-access` | bool | No | Enable path-style access (required for MinIO/Ceph). Default: `false` |

**Credential resolution is connector- and execution-path-specific.** SDK defaults,
explicit catalog properties, temporary credentials, and instance roles do not have
one engine-wide priority order. Use property names consumed by the selected connector
and verify the authorized Worker storage binding; an environment credential is not
itself authorization to access a catalog or tenant's objects.

### Alibaba Cloud OSS

S3 and OSS are equal-priority storage providers, with different URI, request
signing, endpoint, credential and immutable version contracts. SDK configuration,
Native filesystem providers and governed FILE/object storage are distinct. An
AWS S3 endpoint or a rewritten `s3://` URI is never proof of OSS support.
Qualify the actual format, provider and operation; see [File Storage](../architecture/file-storage.md).

### Object-storage and table-format qualification matrix

Iceberg, Paimon and Lance are the three mainline table formats. Each uses its
own SDK and snapshot/commit semantics over the shared storage authority and
provider capability contracts. The following describes development evidence,
not six production-ready combinations. Each cell requires independent-process
read/write and lifecycle qualification on its actual provider.

| Table format | AWS S3 and certified S3-compatible stores | Alibaba Cloud OSS |
| --- | --- | --- |
| Iceberg | Published Apache Iceberg 1.12.0, scoped JDBC and official S3FileIO. Private original Worker JVM append/whole-table overwrite receipts, retained historical reads, exact acceptance/replay and same-database pointer CAS pass PostgreSQL and actual AWS SDK 2.54.17 against a local versioned S3 HTTPS fixture. Unknown original writes remain held. Public historical SQL through the Coordinator, Worker and Velox reads whole Parquet files from their original S3 versions. PostgreSQL and versioned MinIO verify the selected rows after same-key replacements of the metadata and data. Delete files, index-assisted reads, real cloud and packaged lifecycle qualification remain open. Hadoop/REST object warehouses and vended credentials are separate. | Published Apache Iceberg 1.12.0; scoped official metadata FileIO and the shared OSS Java V2 provider use explicit V4 and region. Private coordinator publication and original issued Worker JVM append/whole-table overwrite receipts pass PostgreSQL and the actual OSS Java V2 SDK against a local versioned HTTPS fixture, including gzip metadata, exact historical reads, rollback/replay and an unknown original write held without publication. Arbitrary mutation, public Native admission, real cloud and reclamation remain gated. |
| Paimon | Official Paimon 2.1.1 and shared filesystem FileIO. Private catalog CAS, original Worker JVM append receipts, immutable membership and historical reads pass PostgreSQL and the actual AWS SDK 2.54.17 against a local versioned S3 HTTPS fixture. The read-only `type=meta` route serves accepted main-branch append snapshots through Native S3. Real-cloud and distributed write qualification remain open. | Official Paimon 2.1.1 and shared OSS Java V2 provider pass actual V4 SDK/TLS and PostgreSQL integration for partitioned append, immutable receipts, historical reads and exact accepted replay; private unpartitioned JVM Worker Parquet issuance also passes original acknowledgement adoption, retained history and the same catalog CAS. Native scans, public catalog admission, real cloud and reclamation remain gated. |
| Managed Lance | Official pinned production Rust Lance 15.0.0 with scoped Native S3 storage and accepted snapshot publication components; independent upstream local SDK fixtures do not attest remote object receipts. End-to-end provider, exact retained membership and cleanup qualification remain open. | Independent Java JNI 0.39.0 has an upstream native OSS provider, not the pinned managed writer. Its OSS endpoint/virtual-host behavior is separate from Pangrova's exact versioned Native SPI. The production Rust SDK is pinned to Lance 15.0.0; isolated SDK and callback fixtures do not qualify managed Native OSS read/write. Public Native OSS admission is disabled pending independent-process provider qualification. |

The Java provider/format integration evidence above uses an isolated versioned
HTTPS fixture or file-backed version semantics, not real cloud resources. The
private Worker receipt and retained-read tests do not install a Native DWIO
route. Private Paimon current metadata discovery also uses the shared filesystem
provider with explicit OSS V4 signing, rather than the legacy Paimon Hadoop
object loaders. It scopes namespace and schema discovery to one configured
warehouse and opens each object by an observed immutable provider version.
Current discovery is read-only; it does not establish accepted snapshot
membership or authorize a catalog write. See the
[private exact Worker qualification](../architecture/file-storage.md#private-exact-worker-source-qualification)
for the SDK, write and read evidence and remaining boundaries.

The FILE/Blob layer must also qualify direct S3 and OSS object version,
checksum, bounded streaming, conditional publication and exact-version
reclamation. That shared layer does not establish arbitrary table-format SQL
write support. Format-defined Blob or change-tracking capabilities must follow
their own table contracts; parity is required only for applicable operations.

For each combination record independent evidence for:

- SDK/catalog access and canonical immutable source location, schema and snapshot;
- Native scan, physical format/delete semantics and supported DML/commit;
- Stage/FILE/Blob integration and bounded version-pinned result streaming;
- snapshot-aware indexing, retained Dataset access and explicit materialization;
- exact commit/retry, historical retention, read drain and reclamation, including
  version-disabled provider rejection and revoked/rotated credentials.

Provider capability advertisement must reflect the actual packaged and configured
implementation, not an upstream SDK's feature list. Explicit immutable routing is
validated before secret resolution; use distinct S3 and OSS backends, preserve
their provider identity through receipts, and never infer exact version from the
current object name or ETag. REST-vended credentials require an independently
qualified authority path.

#### Immutable versions and conditional publication are separate capabilities

A versioned object is not automatically a conditional commit primitive. Amazon
S3 permits a conditional PUT against the current live key and returns an
immutable version in a version-enabled bucket. A delete marker can make the key
appear absent, so catalog ownership must still prohibit reusing a retained
metadata identity. Pangrova's exact conditional-create candidate checks bucket
versioning, disables write replay after an uncertain response, and verifies the
acknowledged version rather than a later current HEAD.

Lance realtime initialization requires independently qualified S3 conditional
creation for each original transaction and manifest. The Coordinator accepts a
custom endpoint only from the trusted initializer's storage provider. A catalog
endpoint alone grants no write capability. MetaServer records the original slot
before submission. The Coordinator verifies the exact version, length and digest
before returning its receipt. A conflicting key or lost acknowledgement never
authorizes a replacement write or adoption of a later version.

OSS versioning is equally important for historical reads and retention, but its
native PUT does not support standard conditional request headers; the OSS
forbid-overwrite option is ineffective when versioning is enabled or suspended.
Never approximate this capability with HEAD followed by PUT, rename/copy/delete,
or an S3 protocol alias. Versioned OSS table publication requires a separate
authoritative catalog/commit decision with unique staged object identity,
acknowledged version receipts and fenced pointer publication. External writers
must participate in the same format/catalog commit authority.

A provider-neutral Paimon FileIO candidate reuses the common object accessor
for bounded metadata staging, exact version-pinned seek/range reads and genuine
S3 conditional create. OSS conditional metadata creation is rejected without
issuing a write. The candidate does not provide mutable hint replacement,
atomic rename, empty directory creation or destructive metadata cleanup. Its
per-open version pin prevents a read from mixing object replacements but is
not a durable historical table-version proof; retained metadata object
membership must come from the authoritative catalog. Enrolled S3 tables use
that membership for reads. OSS and external filesystem catalogs remain gated.

The private Paimon 2.1.1 catalog commit adapter accepts only a previously
sealed main-branch append on an exclusively catalog-managed table. The SDK's
base snapshot UUID must match the original accepted parent (null only at the
initial, zero-snapshot bootstrap). The callback cannot authorize its own
parent, object closure or execution owner. It also requires a current
SDK-authored snapshot v3 UUID, writer version and WRITE operation.
A PostgreSQL transaction recovers the sealed request, verifies current grants,
and advances the accepted snapshot and write journal together. A competing
parent returns `success: false` at the catalog boundary; the private writer
terminates that attempt rather than letting the SDK rebase. Denied, malformed or
unprepared requests are errors. Replaying the exact accepted request with a
current authorized execution succeeds while the authenticated redo is still
retained. A compact receipt alone does not grant a new write or replay right.
Older UUID-less SDK requests are not interpreted as current accepted proofs.
No public REST endpoint or filesystem-catalog takeover is enabled by this
adapter; its PostgreSQL and loopback SDK tests do not attest remote objects.

For plain append snapshots only, the private retained FileIO can instead read
a frozen table-scoped map of previously attested versions. It never lists or
writes objects and never selects a current version, including on a missing
receipt. The decoder verifies the retained schema bytes against their SHA-256
and the catalog schema fingerprint, streams both manifest lists and their
manifest rows through Paimon 2.1.1, and checks the retained versions and
declared sizes of data files and sidecars. It does not download data payloads
to enumerate them. This bounded path rejects unqualified snapshots (including
retired entries, index manifests, schema changes and external/blob layouts),
rather than replacing them with a partial inventory. It is not an external
object writer, a physical reclaim grant or a qualification of real S3/OSS.

Do not enable Paimon object storage from SDK construction or a local wire test.
Require the following complete chain on the same committed revision:

1. One authoritative catalog snapshot CAS with exact table incarnation, base
   snapshot, commit identity and accepted manifest membership. For versioned
   OSS, a database lock alone is insufficient if a stale writer can still
   overwrite a metadata path after losing ownership.
2. Durable binding of every retained snapshot's selected metadata/data
   objects to their acknowledged immutable backend versions; historical
   reads use those versions, not a newly observed current key.
3. Fenced recovery of uncertain writes and snapshot commits, current catalog
   authorization at admission, and physical query/Worker drain before source
   release. Reclaim only proven unreachable exact versions.
4. Independent Coordinator and Native Workers with real configured S3 and
   OSS. Exercise concurrent writers, process loss after object PUT and
   before catalog CAS, replay of ambiguous commits, credential rotation,
   object replacement, retained historical reads, and safe retirement.
   External writers must use the same publication authority.

The upstream [Paimon 1.4 concurrency contract](https://paimon.apache.org/docs/1.4/concepts/concurrency-control/)
distinguishes object-store rename from atomic filesystem rename; catalog
locking or a qualified catalog-managed commit mechanism is required rather
than assuming a filesystem rename preserves snapshot concurrency.

Provider references: [Amazon S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html),
[OSS PutObject](https://www.alibabacloud.com/help/en/oss/developer-reference/putobject),
and [OSS unsupported PUT conditions](https://www.alibabacloud.com/help/en/oss/user-guide/0017-00000245).

Upstream references: [Iceberg SDK OSSFileIO](https://iceberg.apache.org/javadoc/nightly/org/apache/iceberg/aliyun/oss/OSSFileIO.html),
[Paimon 1.4 filesystem plugins](https://paimon.apache.org/docs/1.4/maintenance/filesystems/),
[Lance object-store configuration](https://lance.org/guide/object_store/), and
[OSS signature migration](https://www.alibabacloud.com/help/en/oss/developer-reference/guidelines-for-upgrading-v1-signatures-to-v4-signatures).
These describe upstream mechanisms, not Pangrova release evidence.

### MinIO / S3-Compatible

| Variable / Property | Type | Required | Description |
|---------------------|------|----------|-------------|
| `AWS_ACCESS_KEY_ID` | string | Yes | MinIO access key |
| `AWS_SECRET_ACCESS_KEY` | string | Yes | MinIO secret key |
| `AWS_ENDPOINT_URL` | string | Yes | MinIO endpoint (e.g. `http://minio:9000`) |
| `s3.path-style-access` | bool | Yes | Must be `true` for MinIO |
| `s3.region` | string | No | Region (default: `us-east-1`; MinIO ignores this) |

### Google Cloud Storage (GCS)

These are upstream SDK configuration references, not an approved Pangrova
provider-format route. The shared governed object SPI currently provides local,
S3 and OSS implementations; optional Native filesystem components alone do
not establish end-to-end GCS support.

| Variable / Property | Type | Required | Description |
|---------------------|------|----------|-------------|
| `GOOGLE_APPLICATION_CREDENTIALS` | string | Yes | Path to GCP service account JSON key file |
| `gcs.project-id` | string | No | GCP project ID (auto-detected from credentials if omitted) |

### Azure ADLS Gen2

These upstream configuration references do not establish a Pangrova-qualified
ADLS table or governed FILE route.

| Variable / Property | Type | Required | Description |
|---------------------|------|----------|-------------|
| `AZURE_STORAGE_ACCOUNT` | string | Yes | Storage account name |
| `AZURE_STORAGE_ACCESS_KEY` | string | Key auth | Storage account access key |
| `AZURE_TENANT_ID` | string | SP auth | Azure AD tenant ID |
| `AZURE_CLIENT_ID` | string | SP auth | Service principal client ID |
| `AZURE_CLIENT_SECRET` | string | SP auth | Service principal client secret |

---

## Catalog Configuration (`catalog/<name>.yml`) {#catalog-configuration-catalognameyml}

Reference files may be kept in `${PANGROVA_CONF_DIR}/catalog/`. Register the desired SQL name with `CREATE CATALOG`; the default startup path does not derive a registered catalog from the filename.

### YAML Structure

All catalog files share the same two-level structure:

```yaml
connector: <connector-type>   # "iceberg", "paimon", or "lance"
properties:
  <key>: <value>
  # ... connector-specific properties
```

- `connector` — selects the ConnectorFactory implementation (discovered via ServiceLoader)
- `properties` — flat key-value map passed directly to the ConnectorFactory

### Iceberg Connector (`connector: iceberg`)

The Iceberg connector supports **hadoop** (default) and **REST** catalog modes.

#### Mode selection

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `catalog-type` | string | `"hadoop"` | Catalog implementation: `hadoop` or `rest` |

#### Hadoop mode properties

| Property | Type | Default | Required | Description |
|----------|------|---------|----------|-------------|
| `type` | string | `"hadoop"` | No | Iceberg catalog type passed to `CatalogUtil.buildIcebergCatalog()`. Alternatives: `hive`, `glue`, custom `catalog-impl` |
| `warehouse` | string | — | Yes (required for `hadoop`/`jdbc`) | Root storage path for table data and metadata (e.g. `s3://bucket/warehouse`) |
| `catalog-impl` | string | — | No | Fully-qualified class name for a custom Iceberg catalog implementation |

For S3, use the explicit JDBC mode, not Hadoop S3A or SDK defaults.
The following catalog settings identify the same Coordinator and Worker authority:

| Property | Required | Description |
|----------|----------|-------------|
| `native.storage.s3.endpoint` | Yes | Literal S3 endpoint |
| `native.storage.s3.region` | Yes | Literal AWS region |
| `native.storage.s3.path-style-access` | Yes | Literal true or false |
| `native.storage.s3.tls-enabled` | Yes | Must agree with endpoint scheme |
| `native.storage.s3.access-key` | Yes | Dedicated scoped credential or secret reference |
| `native.storage.s3.secret-key` | Yes | Dedicated scoped credential or secret reference |
| `native.storage.s3.security-token` | No | Optional temporary session token |

Other non-S3 catalog types retain their established SDK configuration. REST
catalogs are restricted to explicit local/Hadoop FileIO; vended S3 is not admitted.

#### REST mode properties (`catalog-type: rest`)

| Property | Type | Default | Required | Description |
|----------|------|---------|----------|-------------|
| `uri` | string | — | Yes | Iceberg REST Catalog server endpoint |
| `warehouse` | string | — | No | Warehouse hint passed to REST catalog |
| `credential` | string | — | No | OAuth2 client credential for REST catalog |
| `oauth2-server-uri` | string | — | No | OAuth2 token endpoint URI |
| `scope` | string | — | No | OAuth2 scope |
| `token` | string | — | No | Pre-existing bearer token |

The current write path rejects Iceberg REST catalogs because its declaration
fence has only been verified with atomic whole-metadata pointer comparison on
JDBC and local Hadoop catalogs. REST table creation and metadata access remain
available, but `INSERT` and other writes require a catalog-specific atomic
declaration fence before they can be enabled safely.
This includes filtered `DELETE`: the connector checks the catalog capability
before publication and fences changes to the selected schema, partition spec,
location, format version, and generated/vector declaration properties. An
accepted filtered `DELETE` records the canonical declaration in its snapshot
summary for historical reads without copying unrelated table properties. An
Iceberg REST server backed by JDBC does not expose the backing JDBC metadata
pointer comparison through the standard REST commit requirements, so the
connector still rejects REST writes through that server.

#### Encryption (both modes)

| Property | Type | Description |
|----------|------|-------------|
| `encryption.accessible-keys` | string | Comma-separated list of encryption key IDs accessible by this catalog |

### Paimon Connector (`connector: paimon`)

The Paimon connector supports filesystem (default), REST and catalog-managed S3 reads.

Managed reads and INSERT planning require the original connector session, tenant
and query owner. Table listing, publication selection and snapshot hold operations
use this same session. A qualified `$snapshots` read fixes its upper publication
at discovery. The Coordinator rechecks that boundary and the current authorization
for each page of up to 64 snapshots. A missing publication, a different table
identity or a revoked grant stops the read.

#### Mode selection

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `type` | string | unset | Set to `meta` to select the managed MetaServer catalog; do not also set an SDK metastore. |
| `metastore` | string | `"filesystem"` | For independent SDK catalogs only: `filesystem` or `rest`. |

#### Filesystem mode properties

| Property | Type | Default | Required | Description |
|----------|------|---------|----------|-------------|
| `warehouse` | string | `$TMPDIR/paimon-warehouse` | Yes (prod) | Root storage path for Paimon table data |
| `temp-dir` | string | `$TMPDIR/paimon-temp` | No | Temporary directory for Paimon I/O operations |

Other properties are passed to Paimon Options for the admitted catalog mode.
For read-only access to an enrolled S3 deployment, set `type=meta`,
`warehouse=s3://<bucket>/<prefix>`, and the scoped `native.storage.s3.*`
settings. Tables appear after their first accepted main-branch append. Both
current and historical reads require the original object versions. Object
warehouses in filesystem and REST mode, OSS, and public writes remain gated.

With the official local `LocalFileIO`, `table$snapshots`, `table$schemas`, and
`table$tags` also bound each SDK directory pass to 65,536 examined entries,
including hints and names excluded by the SDK membership rules. This bound is
separate from the selected-document and byte budgets. The SDK's snapshot
catalog authority and LATEST-hint fallback remain authoritative; a fallback may
require another bounded pass. Initial catalog lookup and generic provider list
calls remain outside the local enumeration allowance.

The `table$branches` metadata SELECT is qualified only with the official Paimon
local filesystem branch manager and `LocalFileIO`, using absolute local file
paths. The Coordinator streams the branch directory instead of materializing
Paimon's unpaged directory inventory. It captures and rechecks at most 32,768
entries per bounded pass and 16 MiB of exact UTF-8 identity evidence per selection.
An over-budget or uncertain directory generation fails without returning a
partial branch set.
The selected directory identities remain pinned and produce the existing typed
Native metadata-directory splits. Later additions do not change an already
selected view, while a missing or changed pinned directory fails validation.
This does not qualify `$branches` on object stores, REST catalogs or custom
filesystem adapters.

#### REST mode properties (`metastore: rest`)

| Property | Type | Default | Required | Description |
|----------|------|---------|----------|-------------|
| `uri` | string | — | Yes | Paimon REST Catalog server endpoint |
| `warehouse` | string | — | Yes | Server-side catalog/instance identifier expected by the Paimon REST service, not a local filesystem path |

This endpoint must implement the Paimon REST protocol. An Iceberg REST endpoint,
including Gravitino's Iceberg REST service, is not interchangeable with it.

### Lance Connector (`connector: lance`)

The Lance connector serves managed Lance datasets. The warehouse holds dataset objects and
manifests; catalog identity, tenants, revisions, and publication evidence remain in the shared
metadata authority. The connector rejects `jdbc.url`, `jdbc.user`, and `jdbc.password`
properties and never opens its own database connection.

| Property | Type | Required | Description |
|----------|------|----------|-------------|
| `warehouse` | string | Yes | Absolute local path, canonical `file:///` URI, or `s3://bucket/prefix` |

The warehouse path must be normalized and unencoded. `file:/`, relative paths, `%` escapes,
query strings, fragments, and user-info are rejected. Reads require the Native Lance FFI;
`CREATE TABLE`, `INSERT`, `INSERT OVERWRITE`, abort, and time travel are supported, while
`UPDATE`/`DELETE`/`MERGE`, column DDL, views, system tables, and maintenance are not.
See [Lance](../getting-started/connectors/lance.md) for connector configuration and the
[Lance compatibility matrix](../getting-started/connectors/lance-compatibility.md) for pinned
format and SDK boundaries.

```yaml
connector: lance
properties:
  warehouse: "s3://analytics-lance/warehouse"
```

### Example: Iceberg on scoped S3

```yaml
# Scoped Iceberg S3 uses one explicit JDBC metadata catalog and the exact
# same literal storage routing for Coordinator and Native Worker.
# Use secret references only for credentials; set literal warehouse/endpoint/region.
connector: iceberg
properties:
  type: jdbc
  uri: "jdbc:postgresql://postgres:5432/pangrova_iceberg"
  jdbc.user: "${ENV:ICEBERG_JDBC_USER}"
  jdbc.password: "${ENV:ICEBERG_JDBC_PASSWORD}"
  jdbc.schema-version: "V1"
  warehouse: "s3://my-lakehouse-bucket/warehouse"
  native.storage.s3.endpoint: "https://s3.us-east-1.amazonaws.com"
  native.storage.s3.region: "us-east-1"
  native.storage.s3.path-style-access: "false"
  native.storage.s3.tls-enabled: "true"
  native.storage.s3.access-key: "${ENV:AWS_ACCESS_KEY_ID}"
  native.storage.s3.secret-key: "${ENV:AWS_SECRET_ACCESS_KEY}"
  # Optional temporary credential:
  # native.storage.s3.security-token: "${ENV:AWS_SESSION_TOKEN}"
```

### Example: Iceberg REST Catalog

```yaml
connector: iceberg
properties:
  catalog-type: rest
  uri: "https://iceberg-rest-catalog.example.com"
  warehouse: "/var/lib/pangrova/iceberg"
  credential: "${ICEBERG_REST_CREDENTIAL}"
  oauth2-server-uri: "https://auth.example.com/oauth/token"
```

### Example: Paimon on S3

```yaml
connector: paimon
properties:
  warehouse: "s3://my-bucket/paimon-warehouse"
  native.storage.s3.endpoint: "https://s3.us-east-1.amazonaws.com"
  native.storage.s3.region: "us-east-1"
  native.storage.s3.path-style-access: "false"
  native.storage.s3.tls-enabled: "true"
  native.storage.s3.access-key: "${ENV:AWS_ACCESS_KEY_ID}"
  native.storage.s3.secret-key: "${ENV:AWS_SECRET_ACCESS_KEY}"
```
