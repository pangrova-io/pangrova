---
title: "Paimon"
description: "Apache Paimon connector configuration"
---

# Paimon

Configure the Paimon connector for streaming lakehouse tables.

Distributed commit retries remain inside the Paimon SDK, which tracks snapshot
commit identity. If that operation throws, the connector does not restart it
based on words such as "conflict" in the exception message: a lost publication
response may still represent a committed snapshot. Recovery must reconcile the
durable commit fingerprint before replay; an exception alone does not prove
that staged files are safe to delete.


## Paimon Connector

Apache Paimon provides streaming lakehouse capabilities with real-time data ingestion.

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

The scoped S3 filesystem catalog candidate uses the separate native storage settings in
[connector configuration](../../configuration/connectors.md#object-storage-and-table-format-qualification-matrix).
Public S3/OSS object-storage admission remains gated. Do not use an OSS endpoint
as an S3 substitution. OSS metadata and Native
execution are independently qualified; object-storage REST-vended credentials
are a separate capability.

For a Paimon REST catalog, set `metastore=rest`, `uri`, `warehouse`, and the
Paimon 1.4 authentication options (`token.provider` and its credentials) in the
catalog configuration. Keep credentials in the deployment's secret store. The
connector sends JSON request bodies with `Content-Type: application/json`
unless that header is explicitly configured. The REST service must return its
resource `prefix` in `/v1/config`; the Paimon 1.4 client requires it when
resolving table resources. Validate that the chosen service supports the
snapshot and commit endpoints before enabling writes. The Apache
`paimon-rust` filesystem-backed REST server is useful for local integration
tests, but its current commit path does not enforce table-UUID concurrency
fencing and is not a production write catalog. See the
[Paimon REST catalog specification](https://paimon.apache.org/docs/1.4/concepts/rest/overview/)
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

### Physical file formats

Native scan splits retain the Paimon SDK's exact snapshot ID, physical file
location, format, byte size and file schema ID. Row counts are not byte ranges;
unknown formats and missing physical metadata fail explicitly.

Paimon 1.4.1 includes a `paimon-lance` plugin for single physical Lance files,
using Lance SDK 0.39.0. Paimon continues to own the table namespace, manifests
and snapshot commit. This is distinct from a Lance Dataset directory and its
version manifests. See the [released plugin dependency contract](https://github.com/apache/paimon/blob/release-1.4.1/paimon-lance/pom.xml)
and [physical file writer](https://github.com/apache/paimon/blob/release-1.4.1/paimon-lance/src/main/java/org/apache/paimon/format/lance/jni/LanceWriter.java).

The default role packages omit the optional Lance format plugin. The Native
scan connects the generic `physical_file_scan` read unit
to the repository-pinned Native reader ABI and public Rust SDK decoder. It retains the original
footer (SDK 0.39 defaults to the SDK-defined 0.3 spelling of the 2.0 encoding),
checks snapshot byte/row bounds, and preserves physical row positions. Worker
storage settings are resolved per authorized catalog and tenant; no global
object-store credentials or path rewrites are used.

Per-file deletion metadata contains the shared object's exact offset, length,
cardinality and physical-row domain. Native validates the SDK bitmap container,
CRC and row bounds. Deduplicate merge reads persisted sequence/kind fields before
projecting user columns, so a delete winner cannot resurrect an older row.
Historical metadata resolves the schema ID from the pinned Paimon snapshot.
Ordinary bound split planning passes the verified snapshot to a query-local
SDK scan view. Historical scans take their schema ID from that object.
The Coordinator reads the source snapshot object again before publishing
the plan, so expiry or replacement during planning rejects the scan.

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

### Qualifying catalog-managed snapshot writes on S3 and OSS

The pinned [1.4.1 commit request](https://github.com/apache/paimon/blob/release-1.4.1/paimon-api/src/main/java/org/apache/paimon/rest/requests/CommitTableRequest.java)
carries a table ID, snapshot and partition statistics. It does **not** carry a
base snapshot UUID. A server returning success to that request, a numeric
snapshot ID, a filesystem rename, or a client reading the current head before
sending the request does not prove that the original parent is still current.

The internal `PaimonSnapshotCommitPolicy` checks the catalog-issued table incarnation,
branch, immutable storage namespace, table directory, expected snapshot number
and a catalog reference revision that must change on schema, route or branch changes,
including rollback to an earlier snapshot. A prepared
write seals the whole typed SDK request, including statistics, against its
journal fingerprint. Snapshot properties can carry the parent and membership
commitments; properties are not conditions unless the authoritative server
enforces them. Reject unsealed writes and alternate writers that bypass this
condition. No public API or storage route is installed.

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

The integration test uses real PostgreSQL, Paimon 1.4.1 request/handle codecs,
current grants and the execution journal for both storage namespaces. It tests
concurrent writers, denied access, an injected rollback, ambiguous-response
replay and sealed membership. Object-version rows are fixtures, **not** cloud
receipts. No provider SDK is used by the authority; storage adapters must
supply exact receipts through the filesystem SPI.

This backend is not a public REST service. Do not attach it to an independently
writable filesystem or external catalog, or treat it as a mirror. Production
activation still needs exclusive catalog provisioning, complete independently
derived SDK closure over real S3 and OSS, historical reads with retained
versions, external-client compatibility and crash/upgrade testing. Branch
writes, physical/CDC writes and retention/GC are not enabled by this increment.

### File metadata snapshot evidence

The `<table>$files` relation selects the active files of a single Paimon
snapshot. A read validates one snapshot object and verifies each selected
manifest's location under this table, length, and SHA-256 digest. A manifest
from another snapshot is not interchangeable even when its bytes match.
Evidence hashing streams the original wire transcript rather than copying
all manifest contexts into a second aggregate buffer. Planning still retains
active file identifiers; this is not a constant-memory planning guarantee.
