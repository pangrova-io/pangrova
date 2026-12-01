---
title: "Lance Compatibility"
description: "Pinned Lance SDK and file-format compatibility, accepted fixtures, and fail-closed boundaries"
---

# Lance Compatibility

This page records the compatibility contract for the managed Lance connector. It is a
snapshot of the pinned repository cohort, not a claim of parity with every LanceDB release.
The [Lance connector guide](lance.md) describes the supported SQL operations.

## Pinned cohort

| Component | Pinned version | Evidence |
|---|---:|---|
| Rust Lance SDK | 0.20.0 | `pangrova-worker-native/lance-ffi/Cargo.toml` and the owned SDK tree |
| Lance C ABI | 14 | `pangrova-worker-native/lance-ffi/include/lance_c_ffi.h` |
| Arrow Rust crates | 53 | `pangrova-worker-native/lance-ffi/Cargo.toml` |
| Object Store Rust crate | 0.10.2 | owned `object_store-0.10.2` tree |
| Java Lance SDK used by Paimon's independent Lance reader | 0.39 | Paimon connector dependency; not the managed writer |

The roadmap reference baseline is LanceDB Embedded 0.41.0 and Enterprise 1.14.0. Those
versions define the capability inventory to evaluate; they do not change the pinned
Pangrova runtime. A Lance/core upgrade requires a separate approved dependency batch and a
full Rust/C++/JNI/package requalification.

## Status meanings

- **Supported** means a production entry point, connector/Native implementation, and focused
  integration evidence exist for the stated shape.
- **Fixture verified** means the pinned SDK can independently produce or reject the format,
  but the cell is not yet a managed Pangrova workflow.
- **Rejected** means Pangrova fails closed before publication or the pinned SDK rejects the
  input. Rejection is a supported safety behavior, not format support.
- **Not qualified** means no reproducible end-to-end evidence exists for the cell.

## Compatibility matrix

| Format or capability | Legacy 0.1 | V2.0 | V2.1 | Managed Pangrova status |
|---|---|---|---|---|
| Scalar columns | Fixture verified | Supported | Fixture verified | Managed create/append/overwrite uses V2.0; V2.1 scalar SDK readback does not qualify managed reads or writes |
| `LIST` and `STRUCT` | Fixture verified | Fixture verified | Rejected by pinned SDK structural encoder | V2.0 Native/Java qualification remains open; V2.1 nested writes are not enabled |
| Arrow `MAP` | Rejected | Rejected | Rejected | Managed CREATE and write allocation reject `MAP`, including nested Maps, before publication; pinned SDK rejects `Map` |
| Legacy blob-marked `LargeBinary` | Not qualified | Fixture verified | Not qualified | V2.0 file encoding can be produced independently; managed dataset publication rejects `blob_dataset_version` |
| Blob v2 (`lance.blob.v2` extension) | Not supported | Not supported | Not supported | Upstream requires file format 2.2 or later; pinned cohort does not provide it |
| Stable row IDs | Not qualified | Fixture verified | Fixture verified | Managed publication rejects fragments with `row_id_meta` |
| Deletion files | Not qualified | Fixture verified | Fixture verified | Managed publication rejects fragments with deletion files |
| SDK scalar/vector indexes | Not qualified | Not qualified | Not qualified | Managed publication rejects manifests with `index_section` |
| Unknown reader/writer feature flags | Rejected | Rejected | Rejected | SDK open fails before Pangrova can accept the dataset |
| Table config feature flag | Not qualified | Not qualified | Not qualified | No compatibility claim |
| External snapshot registration/import | Not implemented | Not implemented | Not implemented | No public entry point |
| Row `UPDATE`/`DELETE`/`MERGE` | Unsupported | Unsupported | Unsupported | Connector declares no row-level mutation capability |
| Column DDL, views, system tables, maintenance | Unsupported | Unsupported | Unsupported | Connector does not advertise these operations |

The file format version V2.0 is not the Blob v2 logical type. The current upstream
[Blob v2 specification](https://lance.org/format/table/blob/) describes a logical
`lance.blob.v2` extension and descriptor layout requiring file version 2.2 or later.
The pinned fixture uses older blob-marked binary metadata and does not test this extension.

### Independently qualified upstream Blob v2 and stable-row oracle

The separate official **PyLance 14.0.2 / PyArrow 20.0.0** fixture tests file format 2.2.
It does not change the pinned Pangrova runtime or activate any connector capability.
This is the reproduction target for the eventual full dependency cohort upgrade.

Run in an isolated Python environment:

```sh
python -m venv .lance-oracle
. .lance-oracle/bin/activate
python -m pip install -r pangrova-worker-native/lance-ffi/sdk-tests/requirements-blob-v2-oracle.txt
python pangrova-worker-native/lance-ffi/sdk-tests/blob_v2_format_oracle.py
```

The oracle exercises actual upstream SDK behavior:

- Descriptor kinds 0–5, distinct null and empty values, Inline/Packed/Dedicated placement,
  externally referenced ranges, and both implicit and explicit managed storage bases.
- Bounded blob reads and a small exact range beyond 5 GiB, using a sparse local source.
  This validates large offsets and range semantics, not 5 GiB end-to-end throughput.
- Managed reference preservation across compaction and an exact historical reopen. Managed
  ingestion preserves copied bytes after the source is replaced; a historical external
  reference still reads the replaced source when only its URI was recorded.
- Stable SDK row IDs surviving update, delete, add/rename column and compaction, while physical
  row addresses change. The original snapshot and its original schema remain independently readable.

These are **upstream fixture** observations, not Pangrova Native/JNI or real S3/OSS qualification.
The format integration must use the existing filesystem SPI for both providers, with exact
storage revision evidence, bounded ranges and provider configuration resolved by the shared
storage authority. Format logic may interpret descriptors and base identities; it must not
construct provider-specific clients, infer deletion rights from paths, or use a mutable URI as
an immutable external snapshot. External content is never part of managed physical reclamation.

Before enabling Blob v2 or stable-row mutation, the owned SDK upgrade must qualify the ABI,
Arrow and Object Store dependency cohort, descriptor/schema compatibility, every supported
physical reference and exact provider-version receipt, durable snapshot/owner retention, and
production SQL/Native round trips. Every live range retains its entire physical storage
object; uncertain inventory or retention evidence must hold it. The current Pangrova logical
row ID allocation contract is distinct from the upstream SDK's row ID and cannot be activated
solely by a successful fixture.

The upstream [Blob v2 specification](https://lance.org/format/table/blob/) and
[Row ID and lineage specification](https://lance.org/format/table/row_id_lineage/) define the reference
semantics. The pinned runtime remains authoritative for supported capabilities.

### Pinned-runtime Blob semantics fence

The exact SDK source cohorts differ at the storage contract boundary:

| Contract | Pinned 0.20.0 | Qualified upstream 14.0.2 candidate |
|---|---|---|
| Arrow Rust / Object Store | 53 / 0.10.2 | 58 / 0.14.2 |
| File versions exposed by the SDK | Legacy, 2.0, 2.1 | Includes 2.2 and its Blob v2 encoder |
| Blob representation | Legacy binary field marker and two-field position/size descriptor | Semantic `lance.blob.v2` logical extension and five-field physical descriptor |
| Managed storage | Legacy storage class and Blob dataset metadata | Managed Blob manifest feature flag and explicit/implicit descriptor bases |

See the exact published source:
[0.20.0 field contract](https://docs.rs/crate/lance-core/0.20.0/source/src/datatypes.rs),
[0.20.0 file versions](https://docs.rs/crate/lance-encoding/0.20.0/source/src/version.rs),
and [14.0.2 feature flags](https://docs.rs/crate/lance-table/14.0.2/source/src/feature_flags.rs).
The modern crate cohort requires Rust 1.94+; the repository's newer toolchain does not
remove the Arrow, Object Store, Native ABI or persisted-format compatibility work.

The legacy schema fingerprint deliberately excludes non-semantic Arrow metadata. Blob
extension names and storage policies are semantic, however. Native schema admission,
writer admission, manifest preparation, and accepted dataset reads therefore recognize
and reject unsupported Blob v2 declarations before that compatibility fingerprint can
interpret them as ordinary structures. The physical-file route separately rejects modern
Blob descriptors and policies while preserving its existing legacy format behavior.

A regular SQL struct of the same physical Arrow shape remains a regular struct when it
has no Blob semantics. The existing ordinary schema hash and accepted snapshot identity
stay unchanged. A governed Pangrova `FILE` reference is also not the Lance Blob v2 logical
extension. No new storage provider route or physical reclamation authority is introduced.

### Durable schema identity during the SDK upgrade

Accepted manifests, indexed scan splits and distributed write receipts contain the
historical `physical_schema_sha256`. It is SHA-256 of the metadata-free Arrow IPC V5
message produced by Arrow Rust 53.4.1, not a fingerprint that may silently change with
the current SDK. Modern Arrow 58 allocates dictionary IDs in traversal order, whereas
53 preserves the IDs in the schema (including repeated zero values). A direct change
of IPC writers can invalidate an accepted snapshot without changing its data.

The schema-only V1 codec is now independent of Arrow IPC and array execution; it uses
the fixed Arrow Schema 53 model and FlatBuffers 24.12.23. This is important because
Arrow 53's `chrono <0.4.40` and Arrow 58's `chrono >=0.4.40` requirements cannot
coexist in one Cargo graph. The historical codec preserves the original FlatBuffer
table write order, defaults and dictionary IDs. Existing production fingerprint calls
use that codec; the Native archive provenance also includes its source and manifest.

Reproduce independent exact-wire and modern ABI checks with the pinned Rust toolchain:

```sh
cd pangrova-worker-native/lance-ffi
cargo test --locked --manifest-path schema-fence/Cargo.toml
cargo test --locked --manifest-path sdk-tests/schema-fence-modern/Cargo.toml
```

Both commands also run in the existing Native CI build before compilation.
The first checks exact IPC bytes against the official Arrow 53 encoder for every
legacy-encodable type, nested schemas, vector dimensions, timezone and decimal
precision, multiple dictionary IDs, and metadata removal. The second uses the official
Arrow 58.4.0 array and IPC cohort from the Lance 14.0.2 release lock, proves that its
dictionary encoding is not the V1 digest, and checks borrowed C Schema and batch
ownership without linking the incompatible legacy Arrow array engine.

The old codec is a compatibility contract, **not** a new Blob-v2 fingerprint.
Modern semantic schema extensions and new types require an explicit versioned schema
authority; they must never be stripped and accepted as legacy data. C Data carries
no IPC dictionary ID. For external C Schema imports the V1 import semantics are
retained; managed manifest schemas require the exact SDK field conversion semantics.

### Modern cohort migration and acceptance sequence

The upgrade must replace the Rust Lance family coherently (including core, table,
file, encoding, IO and Arrow); the production C ABI, canonical Pangrova protocol, and
filesystem SPI remain the cross-language and cross-provider boundaries.

| SDK boundary | Exact 14.0.2 migration requirement |
|---|---|
| Managed manifest authority | `CommitHandler` now returns `ManifestLocation` with opaque ETag/identity, receives the transaction during commit, and exposes version-exists, detached/list-since and predecessor APIs. Override every authority-sensitive path; never fall back to SDK latest/list/delete discovery, and keep catalog CAS as the sole publication authority. |
| Filesystem SPI | `object_store` 0.14.2 has u64 ranges/sizes, `ObjectStoreExt`, `delete_stream`, static listing streams and typed copy/rename options. Use one scoped provider-neutral implementation and its exact revision receipts, not another S3/OSS client in format logic. Preserve frozen accepted manifest and immutable transaction protections. |
| Physical file and writer | Reader/writer modules move from `v2` to the public version-dispatching APIs. File reader async decode/metadata-index paths and writer `FileWriteSummary` must retain exact range, projection, memory limits, row counts and receipt identity. Modern writer drain/abort behavior must be qualified against the original append/abort/recovery contract before retiring the owned patches. |
| Native and persistence | Keep ABI 13 symbols and C Data release ownership through ordinary legacy reads/writes; preserve V1 accepted snapshot digests, manifest naming, transaction bytes/replay and source incarnations. Compare exact same-SHA Rust → C++ → JNI → SQL qualification before upgrading dependencies. |
| Modern format enablement | Add versioned semantic Blob v2 schema identity, descriptor-to-object range resolution through the SPI, stable-row ID/physical address separation, exact owned revision inventory and retention evidence. Roll out read compatibility before writes; no external-object deletion or legacy GC inference. |

Upgrade/rollback tests must start from actual accepted 0.20 snapshots (not rewritten
synthetic manifests), verify the same identity through a modern reader, exercise
uncommitted write/drain/CAS recovery and the old reader after rollback, then qualify
separate modern create/append/delete/update/compaction paths against the upstream
Blob and row-ID corpus. Real S3 and OSS, Native/JNI cross-platform CI, and long-running
resource/retention qualification remain mandatory before advertising the newer format.

### Modern resolver and Object Store adapter qualification

The exact-control metadata policy is shared source, not a new provider implementation.
The compatibility adapter in `sdk-tests/modern-catalog` compiles
`src/control_metadata.rs` against official Object Store 0.14.2; only native offsets
and the returned SDK response representation differ. The same historical version,
conditional ETag, range, allocation bound and exact EOF checks apply to both cohorts.
The modern fixture additionally checks >4 GiB metadata size observation without
truncation or payload allocation, and preservation of response extensions.

Run the independent Object Store and catalog SDK tests:

```sh
cd pangrova-worker-native/lance-ffi
cargo test --locked --manifest-path sdk-tests/modern-catalog/Cargo.toml
# Requires the pinned protoc and its well-known-type include directory.
CARGO_BUILD_JOBS=1 cargo test --locked --manifest-path sdk-tests/modern-catalog/Cargo.toml --features catalog
```

The catalog feature uses the official Lance 14.0.2 table/read/write SDK, without
the full execution engine, to qualify a read-only accepted-membership resolver.
It overrides latest/version/existence/list/detached/list-since/identity operations
and refuses publication, predecessor commit, forget, deletion and raw store
enumeration. A bounded provider read verifies exact bytes and the accepted digest
before placing them in an immutable view for the official manifest parser. The
frozen bytes and resolver must identify the same membership; manifest extent,
intent, version, explicit legacy fragment references, features and V1 physical schema digest are checked before
returning the result. A physical newer object cannot become an accepted version.

This is an independent read-only SDK adapter, not a production storage route.
Canonical tenant/incarnation conversion, modern candidate preparation/transaction
replay, actual historical 0.20-produced data scans, native provider leases, Blob v2
semantic identity and physical object inventory still require their own integrated
qualification. The adapter does not authorize SDK auto-cleanup or external-object
deletion. No modern Lance version or provider feature is activated in the product.

### Physical file grammar and exact Blob range qualification

The modern file adapter exercises the real Lance FileReader/FileWriter API rather
than generating a holder object with the shape of an SDK response. V2.0 is an
explicit concrete writer version (never the moving Stable/Next policy); the old
`(0,3)LANC` footer is not rewritten. The legacy V1 schema digest remains a separate
contract from modern Blob semantics.

The reader consumes an exact object receipt through the usual Object Store SPI.
Metadata opens have a total byte budget in addition to the per-request limit;
data scans use bounded scheduler IO, projection and physical-row intervals. The
shared exact-range operation validates the stored version/conditional ETag, full
object identity and requested range, while bounding only the requested chunk
rather than allocating the entire object. An empty Blob remains an empty result
after its object receipt is verified. A provider replacement between chunks fails
the old receipt instead of returning new content.

Actual old and modern Python SDKs generate the independent physical test corpus.
Use separate Python environments for the two releases:

```sh
fixture_root="$(mktemp -d)"
python -m venv /tmp/pangrova-lance-legacy
/tmp/pangrova-lance-legacy/bin/pip install pylance==0.20.0 pyarrow==20.0.0 numpy==2.3.5
/tmp/pangrova-lance-legacy/bin/python pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/physical_fixtures.py legacy "$fixture_root"
python -m venv /tmp/pangrova-lance-modern
/tmp/pangrova-lance-modern/bin/pip install -r pangrova-worker-native/lance-ffi/sdk-tests/requirements-blob-v2-oracle.txt
/tmp/pangrova-lance-modern/bin/python pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/physical_fixtures.py modern "$fixture_root"
PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT="$fixture_root" CARGO_BUILD_JOBS=1 \
  cargo test --locked --manifest-path pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/Cargo.toml --features physical-fixtures
/tmp/pangrova-lance-legacy/bin/python pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/physical_fixtures.py verify-reverse "$fixture_root"
```

The modern fixture includes all six official physical descriptor kinds. Format
interpretation uses the upstream typed Blob layout/kind, sidecar naming and
managed-relative validation functions. Inline, Packed, Dedicated and Managed
references select a range in an already accepted exact object inventory. Implicit
Managed bases follow the accepted data file; explicit bases remain distinct even
when the ID is zero. External descriptors do not grant managed authority. A
descriptor's shape without the Blob field tag is a regular struct, not a Blob.

The file reader must derive Blob v2 projection from the exact accepted manifest,
including its semantic field ID, fragment, physical `DataFile` field-to-column
mapping, base ID and object receipt. The official 14.0.2 writer's self-described
raw file schema flattens the unloaded descriptor children into apparent top-level
fields; even the upstream standalone Python FileReader cannot decode that raw
schema correctly. Reconstructing the descriptor projection from the accepted
manifest using the same SDK field-ID projection API as the dataset reader avoids
that ambiguity, without changing file bytes or consulting the latest snapshot.
The full-file Blob projection still requires a fragment without deletions or
overlays and a known physical row count. The stable-row visibility qualification
below does not itself authorize reading deleted Blob payloads.

The compaction corpus spills all three lineage fields next to the semantic Blob
column in the same physical file. Stable logical row IDs remain unchanged while
physical fragment/offset addresses change. The official `RowIdIndex` resolves
IDs using the exact manifest's inline or spilled row-ID sequences within a
bounded row scope. A stable logical ID resolves to a physical address
**for that exact snapshot and field**; it is never interpreted as an address
itself. The stable-row capability also carries the exact manifest path, version
and verified digest so reusing a human label cannot transfer row authority
between snapshots.
Managed object references and their byte ranges are independent of those data-file
rewrites. Fixture receipts are derived from actual SDK snapshot metadata and local
files, not a production producer or a completeness proof. No Blob publication,
historical data-file GC, external read/delete authority, production modern schema
identity or real S3/OSS route is enabled by this independent qualification.

### Exact spilled stable-row lineage qualification

Modern Lance stores a fragment's stable IDs, creation versions and last-update
versions either inline or in reserved hidden UInt64 columns. The signed field
IDs are `-3`, `-4`, and `-5`, respectively. A compaction can place all three
columns next to nested user columns, while binary-copy compaction and an update
can produce a separate carrier file. An update may spill the inherited ID and
creation version but leave its commit's update stamp inline. Raw file schema
field positions are therefore not a valid substitute for the accepted manifest's
`DataFile.fields` and `column_indices` mapping.

The independent adapter resolves the unique carrier using the SDK's
`Fragment::row_lineage_file`, uses the same exact object inventory and range
scheduler as Blob files, and groups hidden fields that share a carrier into one
projection. One metadata budget is shared across every carrier open; decoded
lineage is bounded by the accepted physical row count and a total row budget.
The SDK sequence codec and `RowIdIndex` preserve stable IDs across updates and
compaction, and the exact snapshot supplies both version stamps. Historical
missing version metadata remains absent, never inferred from the current
version. Duplicate IDs, missing or ambiguous carriers, wrong field maps,
unknown bases, missing exact receipts, unqualified negative field IDs, missing
deletion evidence and unsupported overlay metadata must fail closed. No directory listing, current-version fallback or managed
object deletion is involved.

Use the same modern SDK environment from the physical file qualification:

```sh
lineage_root="$(mktemp -d)"
/tmp/pangrova-lance-modern/bin/python pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/lineage_fixtures.py "$lineage_root"
PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT="$fixture_root" \
PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT="$lineage_root" CARGO_BUILD_JOBS=1 \
  cargo test --locked --manifest-path pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/Cargo.toml --features lineage-fixtures
```

The official SDK corpus includes V2.0 co-resident lineage, V2.1 separate
binary-copy carriers, V2.2 mixed inline/spilled update and compaction, an
explicit-base-ID-zero shallow clone, and real deletion-vector visibility. It
verifies exact historical manifest and object checksums
and compares every row ID, physical address, creation and update stamp with the
independent SDK scan. These are format/SPI qualifications, not activation of the
production modern dataset reader or a physical GC completeness proof.

### Exact stable-row deletion visibility qualification

Lance stores deleted **physical offsets**, not stable logical row IDs, in the
manifest-referenced deletion file. The format uses an Arrow IPC non-null
`UInt32` `row_id` batch for small vectors, and portable Roaring bitmaps for
larger ones. The accepted `DeletionFile` determines the file type, exact
fragment/read-version/ID key and dataset-root base, including explicit base
ID zero on shallow clones. A known positive deletion cardinality and exact
object receipt are required; unknown counts and latest-object discovery are
not supported by this slice.

The independent reader bounds both encoded bytes and decoded data. It checks
Arrow's official footer/record metadata and row-derived buffer sizes before
invoking the pinned Arrow IPC decoder (including the SDK's ZSTD buffers).
It bounds portable Roaring container count, keys and cardinality before
invoking the checked Roaring decoder. The decoded offsets and cardinality
must match the accepted physical row count and manifest count. Deletion
objects share the metadata byte budget with spilled lineage carriers.
The actual SDK's official deletion reader is used as an independent oracle
against the same exact historical bytes.

The SDK `RowIdIndex` receives each fragment's verified deletion vector.
The stable-ID high-water check covers every physical slot, including retired
slots; only live logical IDs must be unique. A partial update can therefore
preserve the old physical stable ID in a tombstoned slot while resolving the
same live logical ID to its newly written address and update stamp. A deleted
ID must be absent in that snapshot, but remains visible in a retained earlier
snapshot. The row capability is constructed only by this exact-snapshot index;
its fields cannot be supplied as an arbitrary physical address.

The extended `lineage_fixtures.py` corpus generates small Arrow deletion
vectors, a 6,000-offset Roaring deletion over 12,000 physical rows, partial
updates, deletion-bearing shallow clones, and compaction with the original
historical objects retained. The same `lineage-fixtures` command above verifies
all seventeen historical snapshots, all visible stable IDs/addresses/version
stamps, deleted-ID absence, and exact deletion receipt/format/size/count/base
checks. No whole-file Blob read is enabled for deletion-bearing fragments.
Lance 14's overlay feature is explicitly unreleased and release-gated; this
slice does not opt into it, and even unadvertised overlay metadata fails
closed. These independent read qualifications do not confer production
activation, write authority or physical garbage-collection eligibility.

### Exact schema evolution and visible historical projection qualification

The schema of the accepted manifest, not a file's current column names or
positions, determines every logical field. The official SDK implements a
metadata-only rename with retained field IDs, materialized addition in separate
carriers, metadata-only nullable all-null addition, and widening by rewriting the
column under a **new** field ID. Dropping a column removes its logical identity;
it does not authorize deletion of historically referenced file bytes. A later
same-name addition must not accidentally read the retired field. The actual
fixture observes distinct IDs for the re-added field, but does not claim that
the legacy allocator universally guarantees non-reusable IDs.

The independent reader groups selected visible stable-row capabilities by
fragment and by the manifest's actual `DataFile` carrier. It uses official
version-specific field-ID projection and verifies the corresponding raw
physical type and structural ancestry before decoding values. Raw names may
legitimately differ after rename; an incompatible raw type cannot be coerced
under the old ID. The `-2` physical tombstone entry is never a live field ID.
A field with no declared carrier may become typed null only when it is an
accepted nullable scalar; a required or inconsistently mapped field fails
closed. The result preserves arbitrary requested logical column order and
stable-ID request order, including repeated IDs. Selections are limited to
4,096 rows, 256 projected fields, shared bounded metadata IO and a decoded
result/copy budget. This reader does not materialize whole data fragments or
attempt to materialize Blob values through the ordinary path.

Actual V2.0, V2.1 and V2.2 SDK datasets exercise computed/all-null addition,
top-level and nested rename, Int32-to-Int64 widening including boundary
values, drop/re-add, and stable partial update, deletion, compaction and
shallow-clone visibility. A V2.0 writer rejects null struct parents. A nested
child rewrite can split a struct across files: the independent reader refuses
that full projection rather than guessing parent/child validity merging.
For V2.0 the official scanner also fails the real split projection. After
removing the sibling, the remaining complete carrier is independently read.
Lossy downcast and cross-family cast are actual SDK rejections, not implicit
coercions in this read path.

Persisted reordering must preserve the original field identities. The pinned
Python public `LanceSchema.from_pyarrow` conversion reassigns positional IDs
even when explicit ID metadata is supplied, and the actual `Project` attempt
on the existing manifest fails without changing its version. The public
`replace_schema` method is not implemented. Separately, the real Rust table
SDK verifies an ID-preserving `Project` built from the original Lance field
tree: its official manifest builder/writer persists a reordered manifest to
an isolated object, the exact receipt adapter reopens it, and all original
files, stable addresses, lineage stamps and row values match. This proves the
table-layer format operation only; it is not a production Dataset commit or a
qualified Python DDL route. The Python non-reusable-field-ID migration is not
exposed in this pinned release, and is not activated by this qualification.

Use the same pinned modern SDK environment and the earlier physical and
lineage fixture roots:

```sh
schema_root="$(mktemp -d)"
partition_root="$(mktemp -d)"
/tmp/pangrova-lance-modern/bin/python pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/schema_evolution_fixtures.py "$schema_root"
/tmp/pangrova-lance-modern/bin/python pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/partition_fixtures.py "$partition_root"
PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT="$fixture_root" \
PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT="$lineage_root" \
PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT="$schema_root" \
PANGROVA_LANCE_PARTITION_FIXTURE_ROOT="$partition_root" CARGO_BUILD_JOBS=1 \
  cargo test --locked --manifest-path pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/Cargo.toml --features schema-fixtures
```

The corpus checks 21 real historical Python SDK snapshots plus the official
isolated Rust manifest reorder. It compares logical IDs, schema, exact
physical receipts, typed values and stable-row visibility. Production
schema-change publication, concurrent DDL/commit recovery, arbitrary nested
cross-file validity merge, special encodings, real S3/OSS and physical GC
remain outside this independent qualification.

### Legacy null normalization

The independent Legacy fixture confirms that the pinned SDK normalizes a null `LIST` parent
to an empty list and a null child value inside a valid `STRUCT` to the child's default value.
Pangrova must not claim byte-for-byte null preservation for Legacy nested data. V2.0 is the
preferred compatibility target until a newer qualified encoder is approved.

## Independently generated fixtures

The fixtures are generated at test runtime by the pinned SDK, not by Pangrova's production
writer. They use fixed values and temporary object stores, so no generated binary is committed.

| Fixture | Generator test | Verified property |
|---|---|---|
| Legacy/V2.0 nested list and struct | `legacy_and_v2_nested_datasets_round_trip_through_the_sdk` | Values round-trip; Legacy null normalization is asserted explicitly |
| V2.1 scalar | `v2_1_scalar_dataset_round_trips_through_the_sdk` | Scalar values round-trip through the SDK and managed object validation accepts the manifest shape; no managed V2.1 read/write qualification |
| Arrow map | `arrow_map_is_rejected_by_the_pinned_sdk_schema_contract` | SDK schema conversion rejects `Map` |
| Legacy blob-marked V2.0 file | `legacy_blob_marked_v2_file_is_accepted_and_manifest_is_rejected_by_managed_publication` | V2.0 file writer accepts small/null/large binary values; managed manifest validation rejects Blob datasets |
| Stable row IDs and deletion files | `stable_row_ids_and_deletion_files_are_rejected_by_managed_publication` | SDK can create both features; managed publication rejects them |
| Unknown feature flags | `unknown_reader_feature_flags_are_rejected_before_dataset_open` | SDK open returns `NotSupported` before dataset access |

The tests live in
`pangrova-worker-native/lance-ffi/src/compatibility_tests.rs`. Managed rejection is centralized
in `preparation::managed_data_objects`, which checks SDK index/Blob metadata and fragment
deletion/row-ID objects before publication.

## Reproduce the focused checks

Use the repository's pinned Rust toolchain and protobuf compiler:

```sh
export PROTOC=/path/to/protoc
export PROTOC_INCLUDE=/path/to/protobuf/include
export LANCE_CPU_THREADS=1
cargo --config pangrova-worker-native/lance-ffi/.cargo/owned-lance-sdk.toml \
  test --manifest-path pangrova-worker-native/lance-ffi/Cargo.toml \
  --locked compatibility_tests -- --nocapture
```

The managed SQL/JNI path remains covered by
`LanceSqlPublicationE2ETest`, `LanceBatchReaderTest`, and
`PaimonLanceNativeReadE2ETest`. A compatibility fixture pass does not replace those tests.

## Production boundaries

Pangrova accepts only immutable data files with exact object membership and an accepted
catalog manifest. It does not discover filesystem versions, adopt external datasets in place,
or infer ownership from a path. The following remain explicit gaps:

- external Lance registration and copy-by-default import;
- stable business row identity through mutation and compaction;
- Blob v2 managed copy, authorized range reads, retention, and reclamation;
- row mutation, schema evolution, views, system tables, and maintenance;
- V2.1 nested/Blob encoding qualification;
- external native scalar/vector/full-text index qualification.

Until a gap is closed by production wiring and acceptance evidence, the corresponding capability
must remain unsupported. Physical row position is not a stable row ID, and a fixture is not a
release qualification.

### Private Native read contract qualification

The existing Native connector remains the single production entry point and
ABI 14 remains unchanged. The Arrow C Data batch output and forward-only
progress state are shared across both SDK cohorts. A source or export failure
is terminal for a reader handle; a later call cannot accidentally skip
consumed rows. Output allocations remain owned by their C Data release
callbacks after the Rust reader closes.

The independently compiled modern adapter uses the same read-unit shape:
one accepted membership, exact manifest path/tag/hash and V1 schema fence,
explicit fragment ID and physical row bound, projection before the first
read, bounded batch requests and EOF. Actual SDK historical fixtures are
admitted only in the test graph. Their deletion holes remain original
partition-local physical positions, and ordinary projection uses accepted
field IDs rather than historical names. Managed Blob fixture reads resolve
one exact stable visible row and descriptor to a bounded byte stream; null
and empty values are distinct, and external references are not implicitly
authorized. No raw object capability or provider selector is returned.

Ordinary reads admit exact manifest metadata once, then resolve only the
selected fragment's deletion receipt and physical visibility. A partition
page carries one receipt-admission identity and bounded original offsets;
it cannot cross an independent admission with the same manifest digest or
claim stable logical identity. The ordinary path works with or without
stable row IDs. It never builds a table-wide row index. The selected
partition remains capped at 1,048,576 physical rows and each page at 4096
rows. The selected field-ID plan and official FileReaders are reused across
pages, with one aggregate partition metadata budget; ordered pages need
no additional scatter copy. Every page revalidates the exact manifest,
deletion object and selected carrier receipts. This includes position-only
reads of a deletion vector without opening ordinary data carriers.

The independent SDK corpus includes a 1,220,000-row stable table with only
the selected 20,000-row partition's two data-carrier receipts and one
deletion receipt. Its 11,807 visible rows and original positions are
compared against the official scanner, without collecting the entire
table. A 15,000-row non-stable V2.0 table supplies just the selected
7,000-row partition with 4,951 visible rows. Same-size replacement of
admitted manifest, deletion and carrier files must fail a retained
reader instead of following the new object. These are actual local SDK
fixtures, not production cloud revision or throughput measurements.

The modern seam is **not a production route**. Catalog V1 continues to reject
semantic Blob schemas. Explicit stable-ID-to-Blob lookup still builds a
separate lazy snapshot-wide index within its previous row bound; ordinary
physical visibility is not a scalable global stable-ID lookup or mutation
proof. Production modernization must still qualify the full Rust/Native
cohort, canonical receipt inventory and actual source pin ownership,
large partition/receipt metadata and task-wide budgets, object-store
backends, SQL integration and performance. Reused readers currently
revalidate receipts per page and use bounded fully decoded file metadata;
this is deliberately not a production-scale performance claim, modern
write activation, overlay support, or physical GC.

### Single managed writer SDK qualification

The next qualification target is the official **14.0.3** release, not a
second production path. [14.0.0](https://github.com/lance-format/lance/releases/tag/v14.0.0)
introduced non-reusable field IDs;
[14.0.3](https://github.com/lance-format/lance/releases/tag/v14.0.3) includes
Blob 2.2 read/write fixes. The newly released
[15.0.0](https://github.com/lance-format/lance/releases/tag/v15.0.0) changes
the transaction vocabulary and must be assessed separately rather than
combined with this upgrade. This is a selected engineering target, not a
claim that the production archive already contains or qualifies it.

A local test with the actual current Java SDK 0.39.0 demonstrates an important
distinction: adding an all-null column requires no new data carriers, but
after dropping that unmaterialized field, the SDK can reuse its field ID for
a different type. A clean managed dataset therefore requires the official
non-reusable allocator before its first accepted publication.
[Upstream change #8658](https://github.com/lance-format/lance/pull/8658)
introduces the Rust-only `migrate_to_non_reusable_field_ids` operation; Java
and Python honor the allocator after activation. The initial creation and
activation must be fenced and counted explicitly in the existing publication
protocol. Every later accepted manifest must retain the writer feature bit
and monotonic `max_allocated_field_id`. A schema addition allocates through
the format writer, never a caller-supplied ID or a scan of current field IDs.
There is no alternate legacy allocator, hidden-field workaround, or
unqualified public ADD COLUMN path.

The official stable-row write oracle
`LanceStableAppendLifecycleSdkTest` independently prepares two batches
against one exact base after deletion of the highest allocated row ID and
compaction. The prepared fragments do not contain stable row identity
metadata. The commit allocates new identities above the retired ID; the
second official SDK append from the original base may rebase and allocate
after the first. Prior retained versions remain readable with their original
identities. The rebased result is an SDK operation, **not** a successful
Pangrova publication: both the existing reserved candidate check and the
catalog CAS require the original base and exact next visible version.

Qualify the following as one replacement cohort:

| Area | Required implementation and evidence |
| --- | --- |
| Dependency and provenance | Align the production `lance-ffi/Cargo.toml`, lock, `rust-toolchain.toml`, the modern-catalog test graph (currently 14.0.2), and the schema-fence Arrow graph on a single exact release. The [14.0.3 Rust workspace](https://github.com/lance-format/lance/blob/v14.0.3/Cargo.toml) requires Rust 1.94 or newer, Arrow 58, Object Store 0.14.2 and Prost 0.14.1. Pin the complete verified dependency graph. Revise `prepare-lance-sdk.sh`, `.cargo/owned-lance-sdk.toml`, `build-lance-ffi.sh` and `lance-ffi-provenance.py`; the old 0.20 writer-drain patch must not be applied blindly to new source. Re-prove actual write drain and failure ownership before replacing it. |
| Java and native ABI | The [14.0.3 Java POM](https://github.com/lance-format/lance/blob/v14.0.3/java/pom.xml) changes the test SDK to `org.lance:lance-core:14.0.3`, package `org.lance`, and Arrow Java 18.3.0. Update the Lance connector and coordination-control test dependencies and all SDK fixture imports together. Qualify Java Arrow 20 mediation and Arrow C Data transfer/release on actual packages; do not mix Arrow Java versions in the product. If not compatible, keep only the official fixture process isolated. Build and verify the one archive/header through `FindLanceCFFI.cmake`, `lance_c_ffi.h`, `LanceBatchReader`, `LanceBatchWriter`, `LanceDatasetPublication`, `LancePhysicalBatchWriter` and `LanceStorageContext`; require the full Native library and JNI/Flight regression. |
| Storage and publication | Reuse `modern_read.rs` and the exact Object Store adapter as the reader seam. Replace, rather than broaden, the old S3-specific `storage.rs`, `managed.rs`, `preparation.rs`, `cleanup.rs` and physical/dataset FFI paths with one qualified provider-neutral scope. The format SDK receives the existing filesystem authority, selected immutable versions and bounded readers; original reserved write acknowledgements and content checks flow to the existing write journal and V191 exact closure. No ambient credentials, parallel signer, current-key discovery, generic SDK cleanup, or independent SDK head publication. |
| Stable identities and schema operations | The official commit must allocate row IDs from its selected manifest's high-water state; Worker preparation must not invent them. Admit only the exact manifest/transaction for the original current reservation, with complete object receipts, immutable field allocation, stable row lineage, deletion visibility and matching schema semantics. Qualify create/activation, append, update/delete/reinsert, compaction, schema-only add/drop/re-add without ID reuse, rename and retained reads after each operation. A conflicting attempt must prepare anew under a new authorized base, never accept an SDK-produced rebase as the old result. |
| Release gate | Fetch the genuine same-version SDK artifacts, verify checksums and complete builds, repeat bounded local SDK tests, shared versioned S3 and OSS transport tests, PG ownership/replay tests, and packaged Native plus real cloud read/write/retention/large-object acceptance. Keep all stable-row mutation, schema addition and Blob 2.2 publication gates closed until these pass. Once the single modern path qualifies, remove the unshipped legacy implementation and dependency overrides; no new parallel compatibility route. |

The public upstream release, Rust source and Java POM establish the candidate
coordinates and semantics. The 14.0.3 packages and full Native build are not
available in the current qualification environment, so no dependency
replacement or positive modern allocator test is claimed yet.
