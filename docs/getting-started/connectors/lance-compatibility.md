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
