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
| Lance C ABI | 13 | `pangrova-worker-native/lance-ffi/include/lance_c_ffi.h` |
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
