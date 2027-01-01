---
title: "Lance Compatibility"
description: "Pinned Lance SDK and file-format compatibility, accepted fixtures, and fail-closed boundaries"
---

# Lance Compatibility

This page records the compatibility contract for the managed Lance connector. It is a
snapshot of the pinned repository cohort, not a claim of parity with every LanceDB release.
The [Lance connector guide](lance.md) describes the supported SQL operations.

The private scalar index publication API admits BTree. The connector records the selected algorithm in the proposal fingerprint. The Coordinator uses that algorithm in the Worker prepare command and checks it again when reopening the request and verifying the observation.

For a segmented BTree the SDK assigns each physical segment its own ID.
The Coordinator binds every returned path, byte length and SHA-256 digest
to the original prepare response. Only those exact members can be reserved.
An independent Worker must observe every verified segment before the index
becomes visible. Recovery uses the same segment IDs and reservations.

For enrolled S3 scalar reads, the planner can keep a single-table BIGINT
equality filter on one output stage. This preserves the option to read
several segments under one authorization. The Coordinator still checks
the requested snapshot, predicate, complete coverage and current Worker
before selecting the index. An ordinary scan can run without an index
when the installed reader lacks the required coverage profile.

## Pinned cohort

| Component | Pinned version | Evidence |
|---|---:|---|
| Rust Lance SDK | 15.0.0 | `pangrova-lance/Cargo.toml` (official registry cohort) |
| Lance C ABI | 49 | `pangrova-lance/include/lance_c_ffi.h` |
| Arrow Rust crates | 59.3.3 | `pangrova-lance/Cargo.toml` |
| Object Store Rust crate | 0.14.2 | `pangrova-lance/Cargo.toml` |
| Java Lance SDK used by Paimon's independent Lance reader | 0.39 | Paimon connector dependency; not the managed writer |

### Production SDK and retired paths

The production Lance C FFI archive is built from the official Lance 15 cohort and
declares C ABI 49. ABI 48 added bounded managed Blob V3 tree-root corroboration
to the existing V1/V2 evidence. ABI 49 adds an explicit extent-pack stage and
independent observer without changing the original C structs or legacy
semantics. A directly qualified version-zero managed definition uses the original
CREATE reservation to seal version 1 without an accepted parent or parent
pack. The original first conversion still independently reopens the
complete bounded legacy parent; no 4,096-row grant is silently widened.
New managed Blob writes require the original exact signed P2 source role
before input dispatch. Existing historical P1 receipts and already-issued
P1 recovery remain readable/recoverable without permitting new P1
attempts. P2 retained-media writes use the exact same-parent original
hold: inline DATA uses its descriptor proof with no field 11, detached
MEDIA uses the separate authenticated payload member proof (field 11),
and S3 external references
retain their original inherited member. Private OSS materializes only under
its original qualified owner; it does not enable public OSS BLOB_SLICE.
Typed successors reopen the exact accepted extent parent and original prior
pack receipts. See [source-scoped qualification](lance.md#provision-an-exact-source-scoped-extent-qualification)
for the existing operator trust chain. These source routes do not qualify
linked Native execution or an actual provider deployment by themselves.
The source requires a matching ABI49 Native build and canonical protocol;
mixed ABI48/49 processes do not silently join. Ordinary, Iceberg and Paimon exact readers use only
the filesystem ABI. The filesystem transport owns the shared canonical binding
decoder and can open an S3 session without a Lance registry. The Lance ABI
retains its own managed member reader, including the internal selected-partition cursor and original
managed S3 member reader. These use the same official SDK and Worker-owned exact
read lease; they do not expand public READ or materialization qualification. `build-lance-ffi.sh` seals the archive and re-verifies
the archive, header and canonical protocol inputs; the provenance gate rejects
an archive whose exported symbols differ from the header. The private mutation and schema entries require same-revision Native qualification
and the durable catalog publication lifecycle before public use.

The OSS DELETE command uses `lance_ffi_oss_row_delete_from_joined`. The Worker
checks the operation-specific release and binds the exact manifest and DATA
versions to the original V4 readers. Candidate observation also requires the
two exact staged metadata versions. Every operation consumes its own bounded
grant and drains the readers before returning a receipt.

The OSS scalar publication candidate uses a separately signed single-segment
B-tree producer and independent observer. Schema discovery reads the exact
accepted manifest under the observer's original query and registered mTLS proof;
field IDs come from that manifest, not SQL column positions. DDL table metadata
uses the exact catalog definition without requesting an ordinary data-read grant.
The schema observation carries the requested field's canonical SELECT/ALTER scope;
the catalog checks it against current policy before the Worker opens the manifest.
A separately signed OSS reader can use this observed single-segment publication
for whole-table BIGINT equality queries. It verifies the original manifest and
member versions before returning rows. Segmented builds, partial coverage,
ranked search and writes against indexed OSS tables remain outside this grant.

Version 3 realtime publication and store observation require the catalog's original
S3 manifest and DATA receipts. ABI 48 supplies both joined read owners for the
entire operation, including each SDK reopen. The merged base file is read by
version and verified against its original size and SHA-256. A missing version
or a different digest fails the operation. The empty version 2 base cannot
supply a merged file.

The linked C++ qualification probe reads original row positions from historical
datasets and exercises ordinary compaction through ABI 48. It replans the
three fixture groups, reads two closed output members and verifies release of
all 14 source owners. The write probe passes Arrow C Data into the physical
writer and checks the returned receipt against an independent SDK readback.

For a deployment qualified for event tables, the original CREATE query
resolves the target schema for its empty write. That declaration grants no
access to event rows. An event read requires a retained shard selection.

The same execution owns two publications. Version 1 records the empty table.
Version 2 initializes MemWAL against that exact accepted version. The catalog
checks the initialization intent, table identity, schema, storage scope and
execution owner before admitting the second phase. A committed empty write
alone cannot authorize ingestion or offset advancement.

The Worker checks the original catalog revision, tenant and storage provider
before opening an initialization receipt. A route mismatch rejects the
operation. The Worker reports the command and error class without passing
SDK diagnostics or storage credentials to the Coordinator.

The Worker passes the original publication deadline through the C ABI.
Both the replay fence and the new generation fence use the remaining time.
On expiry the writer closes and joins its background work. Cleanup can
outlast the deadline. The caller receives no successful receipt in that
case. When the SDK opens an individual generation, it uses the same
Worker-supplied storage settings as the admitted base.

The Lance 15.0.0 MemWAL qualification checks compaction of a frozen shard
prefix with the SDK's merge insert operation. The base rows and compacted
generations commit together. A separate reader checks both event images in
the reopened base, the later interval in the live shard and the original
pre-compaction version. This test covers the SDK operation. Scheduled
maintenance and release approval require separate verification.

The MemWAL writer reserves the SDK's primary-key Bloom filter inside the
admitted memtable budget. Reopening a prepared index verifies its persisted
metadata, including the SDK's millisecond creation timestamp. BM25 validation
uses at most a quarter of the admitted decoded-byte budget for its index cache.
When the SDK combines adjacent reads, each physical request remains pinned to
the originally observed object revision.

The former owned 0.20 SDK path is retired: its vendored SDK tree, owned
`object_store` patch, writer-drain patch and the private `lance_modern_*` read ABI
no longer exist, and the modern qualification crate is the production crate. There
is one archive and one ABI; no legacy compatibility path is retained.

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
| `LIST` and `STRUCT` | Fixture verified | Conditional | Rejected by pinned SDK structural encoder | [Ordinary S3 V2.0](lance.md#reading-nested-values-on-versioned-s3) supports named struct fields and integer arrays across append and historical reads. Direct STRUCT projections can prune unreferenced immediate children on ordinary exact partitions. LIST access keeps the complete column. |
| Arrow `MAP` | Rejected | Rejected | Rejected | Managed CREATE and write allocation reject `MAP`, including nested Maps, before publication; pinned SDK rejects `Map` |
| Legacy blob-marked `LargeBinary` | Not qualified | Fixture verified | Not qualified | V2.0 file encoding can be produced independently; managed dataset publication rejects `blob_dataset_version` |
| Blob v2 (`lance.blob.v2` extension) | Not supported | Not supported | Not supported | Separate [managed S3 writes and reads](lance.md#managed-blob-v2-on-s3) use the official V2.2 SDK outside the file versions shown here |
| Stable row IDs | Not qualified | Fixture verified | Fixture verified | The ordinary managed SDK writer allocates stable IDs for exact retained snapshots |
| Deletion files | Not qualified | Fixture verified | Fixture verified | Bounded ordinary DELETE can retain inline vectors or remove complete fragments |
| SDK scalar/vector indexes | Not qualified | Not qualified | Not qualified | Managed publication rejects manifests with `index_section` |
| Unknown reader/writer feature flags | Rejected | Rejected | Rejected | SDK open fails before Pangrova can accept the dataset |
| Table config feature flag | Not qualified | Not qualified | Not qualified | No compatibility claim |
| External snapshot registration/import | Not implemented | Not implemented | Not implemented | No public entry point |
| `DELETE` | Unsupported | Conditional | Not qualified | Stable-ID selection on [bounded ordinary S3 or separately qualified OSS tables](lance.md#deleting-rows) |
| Row `UPDATE`/`MERGE` | Unsupported | Conditional | Unsupported | [Stable row replacements](lance.md#updating-rows-on-versioned-s3) require an exact ordinary parent, with at most one eligible B-tree on S3 or separate operation-specific qualification and no index on versioned OSS |
| Column DDL before first publication | Not applicable | Catalog-only V0 | Not applicable | ADD, DROP, RENAME, and exact CHANGE TYPE of an unpublished definition; no physical manifest mutation |
| Published column DDL | Unsupported | Not qualified | Not qualified | Ordinary managed S3 V2.0 permits exact top-level RENAME, DROP and nullable scalar ADD under the [connector conditions](lance.md) |
| Views, system tables, maintenance | Unsupported | Unsupported | Unsupported | No general production qualification |

The file format version V2.0 is not the Blob v2 logical type. The current upstream
[Blob v2 specification](https://lance.org/format/table/blob/) describes a logical
`lance.blob.v2` extension and descriptor layout requiring file version 2.2 or later.
The pinned fixture uses older blob-marked binary metadata and does not test this extension.

### Independently qualified upstream Blob v2 and stable-row oracle

The separate official **PyLance 14.0.3 / PyArrow 20.0.0** fixture tests file format 2.2.
It does not change the pinned Pangrova runtime or activate any connector capability.
This is the historical format corpus used by the independent newer SDK reader;
it is not the version selected for the eventual production dependency upgrade.

Run in an isolated Python environment:

```sh
python -m venv .lance-oracle
. .lance-oracle/bin/activate
python -m pip install -r pangrova-lance/sdk-tests/requirements-blob-v2-oracle.txt
python pangrova-lance/sdk-tests/blob_v2_format_oracle.py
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

| Contract | Pinned 0.20.0 | Qualified independent upstream 14.0.3 |
|---|---|---|
| Arrow Rust / Object Store | 53 / 0.10.2 | 58 / 0.14.2 |
| File versions exposed by the SDK | Legacy, 2.0, 2.1 | Includes 2.2 and its Blob v2 encoder |
| Blob representation | Legacy binary field marker and two-field position/size descriptor | Semantic `lance.blob.v2` logical extension and five-field physical descriptor |
| Managed storage | Legacy storage class and Blob dataset metadata | Managed Blob manifest feature flag and explicit/implicit descriptor bases |

See the exact published source:
[0.20.0 field contract](https://docs.rs/crate/lance-core/0.20.0/source/src/datatypes.rs),
[0.20.0 file versions](https://docs.rs/crate/lance-encoding/0.20.0/source/src/version.rs),
and [14.0.3 feature flags](https://docs.rs/crate/lance-table/14.0.3/source/src/feature_flags.rs).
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

### Independent pinned Java SDK evidence

The actual `lance-core:0.39.0` Java JNI test dependency is a separate older
SDK, not the modern managed Native reader/writer. Its Maven cohort resolves
Arrow vector and C Data to Pangrova's 20.0.0, with the SDK's Arrow Dataset
15.0.0 dependency. The Java `V2_2` enum represents an experimental file
version: this SDK emits an unstable-version warning when writing it.
It does **not** establish modern semantic Blob v2 compatibility.

The real `LanceJavaSdkCompatibilityTest` creates isolated SDK datasets and
checks actual persisted fragments, descriptors and rows:

- Both V2.0 and experimental V2.2 accept legacy blob-marked `LargeBinary`.
  Their scans expose the older two-field position/size descriptor, not the
  modern five-field descriptor. Bounded 64 KiB reads, payload SHA-256,
  exact seeks and historical stable-ID reads after local row deletion pass
  for a 2 MiB test payload. Concurrently open current and historical handles
  for the same stable ID also preserve independent cursors and exact selected
  range digests with bounded reads. The historical handle remains readable
  after the current handle closes.
- The Java BlobFile API alone conflates null and empty. The actual V2.0
  descriptor identifies null with its historical position/size sentinel;
  V2.2 legacy descriptor scans retain the outer null. The fixture validates
  descriptors first and reads exact singleton stable row IDs. Ordinal batch
  Blob selection on stable-ID datasets did not provide a reliable
  cardinality/row correspondence and is not a qualified route.
- The Java SDK accepts the newer semantic Blob extension's minimal and
  ranged logical schemas as ordinary STRUCT child carriers. Actual V2.2
  file field mappings omit the semantic parent descriptor column. A
  successful write or visible extension metadata is not a valid modern
  Blob v2 publication; the test checks physical layout without performing
  an unqualified semantic payload scan.
- Scalar V2.0 and experimental V2.2 datasets support upstream stable row
  IDs through merge-insert (update and insert), deletion, computed column
  addition, rename and compaction. The surviving logical IDs and values
  stay stable as physical row addresses change; the exact V1 historical
  schema and rows remain readable.

The ordinary writer also exercises `ordinary_create_row_delete_reopens_survivors_and_unchanged_parent`.
This check reads each business key from a real two-file snapshot, resolves its
stable ID independently, then reopens both the parent and the surviving rows.
The assignment of stable IDs can vary with file order.

Java SDK 0.39.0 cannot open a snapshot carrying the inline deletion reader flag
(`1 << 19`). Consumers of these versions need an SDK that supports inline
deletions. The independent Rust SDK 15 check reads ten exact snapshots
from the SQL deletion test. It checks the empty snapshot, the first append
after deleting every row, and appends with retained inline deletions. Each
new row receives an ID above the previous allocation boundary. Earlier IDs
stay reserved even after the last fragment disappears. A whole-table
replacement allocates fresh fields and rows. Its first append preserves the
replacement IDs. C ABI 48 passes the original operation to the finalizer so
an append sidecar cannot be used to replace a dataset.

The same Java JNI cohort has an upstream OSS provider with explicit endpoint,
region and credential options. An isolated SDK open confirms that omitting the
endpoint is rejected and that an explicit OSS endpoint selects the bucket's
virtual-host address rather than an S3 alias. This test did not reach an object
service: the virtual-host form of an IP-literal endpoint was rejected, and the
isolated localhost subdomain was unresolved. Java storage options and their
refresh callback configure the upstream client; they do not inject Pangrova's
shared object-store transport or original immutable write receipts. Any future
SDK upgrade needs a supported filesystem adapter with those exact contracts,
not just successful `oss://` dataset construction.

These independent Java observations do not qualify the pinned Rust 0.20
Native manifest producer, owned Blob sidecars, provider exact revisions,
row-ID allocation authority, public SQL mutation, or physical reclamation.
Neither a file version nor an upstream successful operation bypasses the
existing managed-source admission fences.

```sh
mvn -pl pangrova-connector/pangrova-connector-lance -am \
  -Dtest=LanceJavaSdkCompatibilityTest -Dsurefire.failIfNoSpecifiedTests=false test
```

### Durable schema identity during the SDK upgrade

Accepted manifests, indexed scan splits and distributed write receipts contain the
historical `physical_schema_sha256`. It is SHA-256 of the metadata-free Arrow IPC V5
message produced by Arrow Rust 53.4.1, not a fingerprint that may silently change with
the current SDK. Modern Arrow allocates dictionary IDs in traversal order, whereas
53 preserves the IDs in the schema (including repeated zero values). A direct change
of IPC writers can invalidate an accepted snapshot without changing its data.

The schema-only V1 codec is now independent of Arrow IPC and array execution; it uses
the fixed Arrow Schema 53 model and FlatBuffers 24.12.23. This is important because
Arrow 53's `chrono <0.4.40` and Arrow 58's `chrono >=0.4.40` requirements cannot
coexist in one Cargo graph. The historical codec preserves the original FlatBuffer
table write order, defaults and dictionary IDs. Existing production fingerprint calls
use that codec; the Native archive provenance also includes its source and manifest.

Reproduce the persisted V1 schema corpus and the modern Arrow C Data checks
from the repository root with the pinned Rust toolchain:

```sh
(
  cd pangrova-lance
  cargo test --locked --no-default-features --features qualification qualification::arrow_fence_v3_tests::
)
```

The qualification suite checks the V1 digests recorded with Arrow 53 against
the current Arrow 59.3.3 cohort, along with the separate V3 identity and C
Data ownership. It runs in the one Lance crate; no separate schema-fence
Cargo manifest or older Arrow array engine is needed.

The old codec is a compatibility contract, **not** a new Blob-v2 fingerprint.
Modern semantic schema extensions and new types require an explicit versioned schema
authority; they must never be stripped and accepted as legacy data. The standalone
V2 semantic schema oracle uses SHA-256 over its own versioned domain and the Arrow 58.4.0 IPC schema. The newer V3 oracle uses a distinct domain
and pinned Arrow 59.3.3 IPC. Both keep schema and nested field metadata, including
extension names and table policies; the exact manifest digest still governs Lance
field IDs and physical carriers. Neither V2 nor V3 is interchangeable with V1 or
yet admitted by the production catalog, read splits, or write receipts. Their
private digests must never be implicitly reinterpreted across versions. C Data
carries no IPC dictionary ID. For external C Schema imports the V1 import semantics are retained; managed manifest schemas
require the exact SDK field conversion semantics.

### Official cohort acceptance sequence

The Rust Lance family (core, table, file, encoding, IO and Arrow) is now the official
15.0.0 cohort in production; the production C ABI, canonical Pangrova protocol, and
filesystem SPI remain the cross-language and cross-provider boundaries. The sequence
below records the acceptance requirements that governed that migration.

| SDK boundary | Official 15.0.0 migration requirement |
|---|---|
| Managed manifest authority | `CommitHandler` now returns `ManifestLocation` with opaque ETag/identity, receives the transaction during commit, and exposes version-exists, detached/list-since and predecessor APIs. Override every authority-sensitive path; never fall back to SDK latest/list/delete discovery, and keep catalog CAS as the sole publication authority. |
| Filesystem SPI | `object_store` 0.14.2 has u64 ranges/sizes, `ObjectStoreExt`, `delete_stream`, static listing streams and typed copy/rename options. Use one scoped provider-neutral implementation and its exact revision receipts, not another S3/OSS client in format logic. Preserve frozen accepted manifest and immutable transaction protections. |
| Physical file and writer | Reader/writer modules move from `v2` to the public version-dispatching APIs. File reader async decode/metadata-index paths and writer `FileWriteSummary` must retain exact range, projection, memory limits, row counts and receipt identity. Modern writer drain/abort behavior must be qualified against the original append/abort/recovery contract before retiring the owned patches. |
| Native and persistence | Preserve the established C ABI symbols and C Data release ownership through ordinary legacy reads/writes; any additive interface receives explicit version negotiation; preserve V1 accepted snapshot digests, manifest naming, transaction bytes/replay and source incarnations. Compare exact same-SHA Rust → C++ → JNI → SQL qualification before upgrading dependencies. |
| Modern format enablement | Add versioned semantic Blob v2 schema identity, descriptor-to-object range resolution through the SPI, stable-row ID/physical address separation, exact owned revision inventory and retention evidence. Roll out read compatibility before writes; no external-object deletion or legacy GC inference. |

#### Native OSS adapter cutover

Use the selected exact official SDK cohort rather than an unpinned upgrade.
The [Lance 15.0.0 workspace](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/Cargo.toml)
requires Rust 1.95 or newer. Its
[release lock](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/Cargo.lock)
uses Arrow 59.3.3 array/schema/IPC/select, DataFusion 55.2.0 and Object Store
0.14.2. Pangrova already pins Rust 1.98.1. The independent
`sdk-tests/modern-catalog` lock covers only the table/file proof, not the full
managed engine. Resolve the production family together, preserve archive
provenance and keep the canonical wire codec and historical V1 digest unchanged.

Do not select Lance's default OSS store merely by adding the `oss` feature
or setting storage options. Its provider registration is a useful integration
seam, but no SDK path selection grants an accepted historical version. Use a
registry scoped to the admitted source and its storage capabilities (see
[ObjectStoreProvider registry](https://docs.rs/lance-io/latest/lance_io/object_store/providers/struct.ObjectStoreRegistry.html));
validate the exact API against the selected pin. Bind that registry to the
SDK session, all managed and physical readers/writers, and authorized base
paths. No SDK/default registry, default commit handler, or ambient credential
fallback may reopen an accepted file. `ObjectStoreParams.object_store` is
deprecated in the modern API; do not build the new design around that escape
hatch. The default OpenDAL adapter is not the shared Pangrova transport.

| Cutover batch | Existing boundary and acceptance |
|---|---|
| 1. Dependency and legacy ABI | Completed: the production crate resolves the official 15.0.0 cohort, the owned SDK lock and its patches are removed, and `lance-ffi-provenance.py` verifies the official resolution and the complete declared ABI symbol surface of the sealed archive. |
| 2. Exact read-only adapter | Replace the default registry calls in `storage.rs` consumers, `managed.rs`, `physical.rs`, `physical_write.rs`, `preparation.rs` and `lib.rs`; keep read and write capability selection separate. Carry catalog/tenant, route scope, accepted membership, physical relative key, opaque provider version and size into the same scoped Native filesystem SPI. Extend `ScopedObjectVersionReader`/`StorageReadLease` for the general accepted-object route; reuse the existing Rust S3 exact reader and private C++ OSS 1.10.1 V4 transport. Any required Rust-to-C++ call surface is joined, bounded and versioned, with host ownership through all callbacks; no nested Rust runtime re-entry for S3, second OSS transport, or detached task past drain. |
| 3. Complete accepted membership | `FrozenManifestStore` presently freezes only manifest bytes; ordinary data requests and `list` still delegate to the physical store. Use the actual V191 `SourceExactClosureAuthority` and `CatalogObjectMembership` seal, plus authorized exact transaction and other format dependencies. Reuse the modern accepted-object and file fixtures. Every SDK stat, range, multi-range and authorized base lookup must select the receipt, including implicit metadata/dictionary/Blob/row-lineage carriers. Bound metadata/receipt pages and range coalescing, charge actual bytes once, preserve task deadline and cancellation, use cached keys only with original immutable route/version and snapshot authority. No `latest`, unqualified listing, copy or deletion fallback; a missing member fails the qualification. |
| 4. Original write receipts | Current `AtomicCommitStore` and `CatalogCommitHandler` require provider conditional create; `preparation.rs::candidate_reference` observes current-key metadata. These paths are not OSS-compatible. Reserve unique never-reused physical keys within the existing fenced attempt/publication authority, capture the original provider response for every new data, transaction, manifest and other owned object, and independently verify exact version/size/SHA-256. Preserve the original joined producer ACK and V191 closure enrollment instead of filling the legacy `s3_version_id` from a HEAD; qualify the existing durable write reservation/receipt authority extension before adding any new persistence. The catalog remains the only head CAS; no SDK publication or rebase against provider latest. Prefer the same reservation-addressed write contract for new exact S3 and OSS cohorts, preserving the legacy S3 conditional cohort separately. Start with bounded single-object writes before qualifying durable multipart ownership. |
| 5. Real runtime gates | The repository's private native OSS range target is not linked in the default Worker. Integrate the pinned SDK and common transport into the Native build with the same libcurl/OpenSSL, global owner and symbol visibility; update CMake, dependency cache keys and archive/runtime provenance. Verify Linux x86-64/arm64 and macOS supported targets, independent Worker/JNI/SQL harness, current catalog gates and capabilities on the same committed revision. No public OSS support or physical cleanup before actual local packaged-runtime ownership and recovery acceptance; real cloud tests are separate. |

The [Object Store API](https://docs.rs/object_store/0.14.2/object_store/trait.ObjectStore.html)
can carry original versions on GET and PUT results. This alone does not prove
that an adapter's SDK multi-range calls use a historical version, that a
provider's completion actually yields a version, or that a caller captures it.
OSS [PutObject](https://www.alibabacloud.com/help/en/oss/developer-reference/putobject)
returns a version on an enabled bucket but cannot enforce forbid-overwrite
there. Its [multipart completion](https://www.alibabacloud.com/help/en/oss/developer-reference/completemultipartupload)
returns a version from the original completion; neither a later HEAD nor
an upload ID substitutes for that acknowledgment. A missing/null receipt or
unjoined operation remains unknown. The same provider SPI must own explicit
upload-ID/part reservations, bounded part buffering, completion and abort;
publication, retention and reclamation continue under existing metadata authority.

Run the isolated actual modern catalog proof before building the complete runtime:

```sh
(
  cd pangrova-lance
  CARGO_BUILD_JOBS=1 cargo test --locked --features catalog
)
```

Then generate the existing independent fixture corpus and run the physical,
lineage and schema fixture suites using their documented commands below.
Re-run the existing schema/reader-output tests,
`pangrova-lance/bin/build-lance-ffi.sh`,
`pangrova-velox/test-tools/oss-range-qualification/run.sh`, and the
Native platform/sanitizer and packaged Java integration jobs. Extend their
fixture matrix before activation: S3 and OSS exact HEAD/GET with replacement,
original PUT/completion acknowledgments, lost ACK and retry, finite metadata and
range accounting, read/close/drain, accepted old and new snapshots, rollback,
independent owner CAS, retained Blob/row-ID/index objects, and final exact
reclamation only after all roots and execution owners are resolved. Test local
wire behavior and external real providers separately. Provider-independent SDK
corpus, virtual-host DNS routing or successful file construction are not substitutes
for either full packaged runtime or real cloud acceptance.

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
(
  cd pangrova-lance
  cargo test --locked
  CARGO_BUILD_JOBS=1 cargo test --locked --features catalog
)
```

The catalog feature uses the exact official Lance 15.0.0 table/file SDK, without
the full execution engine, as an independent read-only accepted-membership oracle.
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
/tmp/pangrova-lance-legacy/bin/python pangrova-lance/sdk-tests/modern-catalog/physical_fixtures.py legacy "$fixture_root"
python -m venv /tmp/pangrova-lance-modern
/tmp/pangrova-lance-modern/bin/pip install -r pangrova-lance/sdk-tests/requirements-blob-v2-oracle.txt
/tmp/pangrova-lance-modern/bin/python pangrova-lance/sdk-tests/modern-catalog/physical_fixtures.py modern "$fixture_root"
PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT="$fixture_root" CARGO_BUILD_JOBS=1 \
  cargo test --locked --manifest-path pangrova-lance/Cargo.toml --features physical-fixtures
/tmp/pangrova-lance-legacy/bin/python pangrova-lance/sdk-tests/modern-catalog/physical_fixtures.py verify-reverse "$fixture_root"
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
mapping, base ID and object receipt. Some historical 14.x files contain a malformed
unloaded descriptor footer
([upstream issue #10944](https://github.com/lance-format/lance/issues/10944)).
Official Lance 15.0.0 includes the
[upstream reader correction](https://github.com/lance-format/lance/pull/10946).
Use the official reader and the accepted manifest field-ID projection API, not
a local footer rewrite, without changing file bytes or consulting the latest
snapshot. The independent reader continues to require the exact manifest and
physical mapping before accepting an ordinary projection.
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

#### Official Blob bytes through the shared S3 and OSS storage SPI

A separate compositional qualification generated the actual four physical
snapshots above with official PyLance 14.0.2 and PyArrow 20.0.0, covering
descriptor kinds 0–5. It also generated two managed Blob datasets with
nonuniform payloads: implicit kind 4 (128 bytes) and explicit base ID 7,
kind 5 (4096 bytes). The SDK read a 29-byte range from each by stable row
ID, then independently reopened its original and renamed schemas. In the
implicit dataset, row ID 3 survived compaction and schema rename from version
1 to version 5 with a changed physical address and the same Blob descriptor;
explicit-base row ID 4 retained its descriptor from version 1 to version 2.
The selected bytes matched the corresponding physical sidecar ranges. The
independent scalar mutation oracle also retained all seven surviving stable
IDs through version 1 to version 7 and reopened the original historical schema.

The separate byte-transport check used those original SDK-authored sidecars
through Pangrova's shared exact-object SPI, the official AWS SDK 2.54.17
(Apache HTTP 5) and Alibaba OSS SDK 0.6.1 against independent local HTTPS
fixtures. It verified each original versioned write acknowledgment and exact
readback, wrote a separate same-length current replacement, observed the
new current version, and read the original selected 29-byte range again in
bounded 16-byte windows. Both descriptor kinds matched the actual SDK's
SHA-256 on both providers (four results); the providers issued 84 and 86
signed requests respectively, including the S3 expected bucket owner.
No physical deletion was performed.

This was a composition of local format generation and actual provider byte
transport, **not** an SDK-driven remote Lance table read/write or a managed
publication. It does not connect the modern Lance Object Store interface to
the Worker authority, establish accepted snapshot membership, enable stable
row mutation or Blob 2.2 reads, qualify real cloud services, or measure
large-object throughput. Production modern SDK integration still requires
its own same-revision qualification.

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
/tmp/pangrova-lance-modern/bin/python pangrova-lance/sdk-tests/modern-catalog/lineage_fixtures.py "$lineage_root"
PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT="$fixture_root" \
PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT="$lineage_root" CARGO_BUILD_JOBS=1 \
  cargo test --locked --manifest-path pangrova-lance/Cargo.toml --features lineage-fixtures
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
/tmp/pangrova-lance-modern/bin/python pangrova-lance/sdk-tests/modern-catalog/schema_evolution_fixtures.py "$schema_root"
/tmp/pangrova-lance-modern/bin/python pangrova-lance/sdk-tests/modern-catalog/partition_fixtures.py "$partition_root"
PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT="$fixture_root" \
PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT="$lineage_root" \
PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT="$schema_root" \
PANGROVA_LANCE_PARTITION_FIXTURE_ROOT="$partition_root" CARGO_BUILD_JOBS=1 \
  cargo test --locked --manifest-path pangrova-lance/Cargo.toml --features schema-fixtures
```

The corpus checks 21 real historical Python SDK snapshots plus the official
isolated Rust manifest reorder. It compares logical IDs, schema, exact
physical receipts, typed values and stable-row visibility. Production
schema-change publication, concurrent DDL/commit recovery, arbitrary nested
cross-file validity merge, special encodings, real S3/OSS and physical GC
remain outside this independent qualification.

The requested metadata-only rename and drop have a separate, non-public structural
candidate gate. V189 retains its exact requested target without altering the
accepted head. The gate requires the catalog's original accepted manifest
revision and data-dependency membership seal, the exact reserved candidate
manifest and transaction receipts, a complete ordered field-identity tree
under the same qualified semantic codec, and unchanged data dependency
membership. Shared `CatalogObjectMembership.verifyExact` converts typed
S3/OSS filesystem receipts into the existing streaming v1 digest only after
checking provider, route scope and exact object key; it does not observe the
provider or grant a deletion right.

V206 extends the same immutable intent to top-level user-column removal. It
does not rewrite existing rename intents or change their replay identity. The
ordered target field tree must be exactly the original tree without the
requested field ID and its descendants, and at least one user field must
remain. All other field IDs, types, nullability, semantic metadata and physical
data, row-lineage, deletion and Blob carrier dependencies must remain unchanged.
The [official Lance schema](https://lance.org/format/table/schema/) describes
field identity and the
[data evolution guide](https://lance.org/guide/data_evolution/) separates
logical drop from physical reclamation. The local pinned SDK 0.39.0 oracle
observed unchanged data bytes and stable row IDs after dropping a co-located
field, while dropping a separately materialized field removed carriers from
the new manifest. The latter is outside this private cohort; the original
membership remains retained. Neither a drop intent nor structural proof
authorizes publication, physical cleanup or public Native DDL.

Historical Lance 0.20 winner-sidecar receipts alone do not identify the complete
original provider revisions of every manifest and data dependency. An unscoped or incompletely admitted historical publication cannot
be promoted by observing today's object keys. Actual Native manifest/transaction
validation, complete producer object receipts and the fenced schema-specific
acceptance/abort lifecycle are required for each published schema change.

V191 retains a private, pre-issuance complete closure cohort in the same
fenced catalog authority. Normal Native preparation now registers object pages
against the exact original joined response and durable invocation, rather
than merely finding a joined invocation for the page cursor. The existing
producer cannot attest a complete closure; a deliberately enrolled V191
candidate therefore cannot issue a legacy preparation call. Existing
publications are not enrolled automatically, and this adds no public
schema-change, Blob, exact OSS or cleanup capability.

V195 retains the original accepted snapshot identity and exact owner tombstone.
Acquisition and validation require the live table generation and visible
version. After the owning lifecycle has proved drain, release of an exact
accepted identity is metadata-only and does not follow a reconfigured storage
route. A released owner cannot be resurrected, and all original receipts,
historical roots and physical cleanup gates remain unchanged.


### Legacy null normalization

The independent Legacy fixture confirms that the pinned SDK normalizes a null `LIST` parent
to an empty list and a null child value inside a valid `STRUCT` to the child's default value.
Pangrova must not claim byte-for-byte null preservation for Legacy nested data. V2.0 is the
preferred compatibility target until a newer qualified encoder is approved.

The independent local PyLance 15.0.0 / PyArrow 20.0.0 V2.2 fixture in
`ordinary_scalar_history.py` also verifies a struct containing a fixed-size
Float32 vector and a list of fixed-size vectors with explicitly nullable
Float32 items. A fresh process reopens versions 1, 2, then 1 and checks the
exact Arrow schema, nested values, empty list, duplicate IDs and row order.
This is not managed V2.2 qualification. Required Float32 items are not
qualified: with this SDK version, a required fixed-size-list item was reopened
as nullable, so exact schema preservation for that declaration failed.

## Independently generated fixtures

The fixtures are generated at test runtime by the pinned SDK, not by Pangrova's production
writer. They use fixed values and temporary object stores, so no generated binary is committed.

| Fixture | Generator test | Verified property |
|---|---|---|
| Legacy/V2.0 nested list and struct | `legacy_and_v2_nested_datasets_round_trip_through_the_sdk` | Values round-trip; Legacy null normalization is asserted explicitly |
| V2.1 scalar | `v2_1_scalar_dataset_round_trips_through_the_sdk` | Scalar values round-trip through the SDK and managed object validation accepts the manifest shape; no managed V2.1 read/write qualification |
| Arrow map | `arrow_map_is_rejected_by_the_pinned_sdk_schema_contract` | SDK schema conversion rejects `Map` |
| Legacy blob-marked V2.0 file | `legacy_blob_marked_v2_file_is_accepted_and_manifest_is_rejected_by_managed_publication` | V2.0 file writer accepts small/null/large binary values; managed manifest validation rejects Blob datasets |
| Unknown feature flags | `unknown_reader_feature_flags_are_rejected_before_dataset_open` | SDK open returns `NotSupported` before dataset access |

The tests live in
the historical independent SDK qualification. Current official SDK fixtures
are under `pangrova-lance/sdk-tests/modern-catalog/`. Managed rejection is centralized
in `src/write/preparation.rs`, which checks SDK index/Blob metadata and fragment
deletion/row-ID objects before publication.

## Reproduce the focused checks

Use the repository's pinned Rust toolchain and protobuf compiler:

```sh
export PROTOC=/path/to/protoc
export PROTOC_INCLUDE=/path/to/protobuf/include
export LANCE_CPU_THREADS=1
cargo \
  test --manifest-path pangrova-lance/Cargo.toml \
  --locked compatibility_tests -- --nocapture
```

The managed SQL/JNI path remains covered by
`LanceSqlPublicationE2ETest`, `PaimonLanceNativeReadE2ETest`, and
`NativeDatasetControlBootstrapTest`. A compatibility fixture pass does not replace those tests.

## External registration evidence

An internal PostgreSQL registration can preserve an observation of a specific external
Lance version on versioned S3 or OSS. It checks the catalog's `external_read_root`, a separate
managed warehouse, and an exact catalog deployment. For each supplied manifest or data
file, the observer verifies the original provider version, size and SHA-256 against the
provider body within a caller-supplied byte budget. Each independent read checks
that its storage adapter supports exact version reads before fetching metadata.
The returned path, length and immutable version ID must match the receipt, even
for an empty file. Data files are hashed in ranges of at most 8 MiB. The selected
manifest must match the registered version and digest. An observed registration can enroll the catalog name and
immutable evidence in one transaction after storage verification, or attach the same
evidence to an already active registration. Admission rechecks the catalog and exact
registration under the final transaction; this remains a private metadata authority.

For OSS this operation uses the distinct `external_read_root=oss://...` and its explicit
`external.storage.oss.endpoint`, `region`, `path-style-access`, `tls-enabled`, and optional
`addressing-mode` route settings. They are validated by the same immutable OSS routing
contract and matched to the caller's scoped, resolved filesystem profile. The managed
Lance warehouse remains local or S3. OSS admits only the atomic verified observation
operation, not metadata-only registration, public SQL reads, Native managed OSS, or an
ambient credential fallback.

A Dataset evidence owner can reopen the recorded observation after the SQL name is
unregistered or reused. Releasing one owner preserves other owners and leaves the
external objects untouched. An availability check reads the recorded object versions.
Deleting an original version makes that check fail even when a newer object occupies
the same key. The external storage administrator controls object retention. The
registration does not certify an exhaustive manifest traversal or expose a public
Dataset SQL or Flight route.

`ExternalLanceEvidenceIntegrationTest` replaces every current MinIO object and uses
the PostgreSQL evidence to reconstruct the original files for two snapshots. The
fixture comes from PyLance 14.0.3 and PyArrow 20.0.0. From the repository root,
verify the SDK's historical rows (7 for version 1 and 7, 9 for version 2) with:

```sh
python pangrova-lance/sdk-tests/modern-catalog/external_observation_fixtures.py verify \
  pangrova-testing/pangrova-testing-integration-tests/src/test/resources/lance/external-observations-14.json
```

The verifier accepts `--restored DIRECTORY` to check the two restored snapshot
directories from a JUnit run with temporary-directory cleanup disabled. For each
explicit version it verifies the exact file set and bytes, then reads that
version's schema, fragment data files, count and rows with the same release.
This is not a Java reader or cross-version compatibility claim.

For the separate ordinary CREATE, APPEND and OVERWRITE row oracle, run
`ordinary_scalar_history.py NEW_DIRECTORY` from the same scripts directory
with PyLance 15.0.0 and PyArrow 20.0.0. It checks the actual manifests and data
files before and after OVERWRITE, reopens versions 1, 2, 3, then 1, and writes
the resulting BIGINT projections as Arrow streams. The connector test fixture
`LanceScalarHistoryRows NEW_DIRECTORY` consumes these with Java Arrow 20.
To verify one **existing** local restore from the original S3 process fixture
without generating a table or exporting new data, pass its recorded manifest
SHA-256, exact version, SQL type and expected values. For example, for the
first INTEGER publication in `PackagedLanceS3Publication`:

```sh
python pangrova-lance/sdk-tests/modern-catalog/ordinary_scalar_history.py \
  --restored "$RESTORED_VERSION_1" --version 1 --manifest-sha256 "$RECORDED_SHA256" \
  --id-type int32 --ids 17 31 89 131
```

The check rejects extra files, a mismatched manifest, changed row multiplicity
or a wrong type. It takes no provider URL or credential and never selects the
current head. The original process fixture, not this projection, verifies the
remote object versions and bytes.
These readbacks test SDK semantics; neither substitutes for a public SQL run
or for publication by the Meta-backed system.

## Production boundaries

The internal materialization source-retention contract records the accepted
version, membership and manifest identity separately from the schema fingerprint.
Its attempt-scoped owner is durable and release targets the exact historical
publication, not a same-name replacement. Legacy numeric-only materialization
references cannot acquire a qualified hold. This does not qualify Native CTAS
materialization dispatch: it remains closed for Lance until the protected source
selection is enforced across planning and Worker execution. Ordinary qualified
Lance SQL reads and the separate Dataset retention contract are unaffected.

Pangrova accepts only immutable data files with exact object membership and an accepted
catalog manifest. It does not discover filesystem versions, adopt external datasets in place,
or infer ownership from a path. The following remain explicit gaps:

- external Lance registration and copy-by-default import;
- stable business row identity through mutation and compaction;
- Blob v2 managed copy, authorized range reads, retention, and reclamation;
- row updates, merges, unrestricted DELETE predicates, published type changes, views, system tables, and maintenance;
- V2.1 nested/Blob encoding qualification;
- external native scalar/vector/full-text index qualification.

Until a gap is closed by production wiring and acceptance evidence, the corresponding capability
must remain unsupported. Physical row position is not a stable row ID, and a fixture is not a
release qualification.

### Private Native read contract qualification

The Native connector requires the exact C ABI version declared by its build (20). Its exact S3 readers validate Iceberg and Paimon
files against their respective publication profiles and retained table roots. Existing
reader and writer function signatures are preserved. The Arrow C Data batch output and forward-only
progress state are shared across both SDK cohorts. A source or export failure
is terminal for a reader handle; a later call cannot accidentally skip
consumed rows. Output allocations remain owned by their C Data release
callbacks after the Rust reader closes.

#### Exact partition read planning (runtime command 24)

`RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ` is implemented on the production
archive. `lance_ffi_plan_partition_read(storage, request, request_len, out_result)` decodes
the canonical `DatasetPlanPartitionReadRequest`, revalidates the catalog binding, tenant,
dataset URI, exact source revision scope and the original manifest receipt, and admits the
accepted manifest through the official Lance 15 read session. It observes that manifest at
the receipt's exact storage version, selects the requested partition, applies the final
physical projection and returns the SDK-selected physical objects. The planner issues no
data read and creates no provider receipt.

The result echoes `manifest_partition` and `physical_projection` verbatim, lists every
selected object with its relative path and expected size in strictly ascending relative-path
order, and sets `sdk_joined`. The Native control boundary revalidates the same echo, the
ascending order and the canonical unknown-field policy before answering, and the Worker
treats `sdk_joined` as the release evidence for its reserved metadata budget.

The coordinator plans these receipts once per stage scheduling, after the final bound plan
exists and outside the bounded split-enumeration budget: `NativeDatasetReadReceiptPort.planReadSplit`
enriches every eligible ordinary Lance split before its task is issued. Stages that carry
operator bindings, a write configuration, durable replay, index-evaluated or otherwise
non-ordinary splits keep their current shape.

The independently compiled modern adapter uses the same read-unit shape:
one accepted membership, exact manifest path/tag/hash and V1 schema fence,
explicit fragment ID and physical row bound, projection before the first
read, bounded batch requests and EOF. Actual SDK historical fixtures are
admitted only in the test graph. Their deletion holes remain original
partition-local physical positions, and ordinary projection uses accepted
field IDs rather than historical names. Managed Blob fixture reads resolve
one exact stable visible row and descriptor. Consumers can stream any half-open
byte range within that Blob, including an empty range at EOF. Offsets are
relative to the selected value, including for sidecars shared by multiple
rows. The adapter validates the bounds before reading payload bytes and
fetches only the selected interval in bounded chunks. Null and empty values
are distinct, and external references require separate authorization. No raw object capability or provider selector is returned.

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

The production scan partition contract currently carries the accepted
snapshot, fragment ID, physical row count and manifest/V1 schema digests,
not the fragment's exact physical object receipts. The existing accepted
source closure authority (V191) can return the original manifest and visit
its complete retained exact member set. A modern reader must consume only
the selected bounded receipts under the existing task and source-retention
owner; it cannot reconstruct them from current provider observations.

The current Native scoped object reader offers joined bounded range reads,
but its local open and empty range are not a positive historical metadata
observation. The modern Object Store interface requires actual exact
version and size verification, including empty objects. Qualify that
generic provider stat operation under the same task/credential lease and
operation/byte accounting before using the adapter; do not synthesize metadata
from the requested receipt or create provider clients in Lance format code. The
current split enumerator also equates physical row totals with the accepted
no-deletion table row count. Before admitting modern deletions, qualify
separate physical and visible row totals from the actual accepted manifest
and retain strict coverage of both.

### Single managed writer SDK qualification

The selected replacement target is official
[Lance 15.0.0](https://github.com/lance-format/lance/releases/tag/v15.0.0),
not a second production path. It includes the upstream correction for historical
Blob v2 file footers and inherits non-reusable field IDs from 14.0.0. The new
transaction action model is an explicit migration boundary: preserve exact
original ordinary append/overwrite receipt bytes and do not admit a composite
action merely because the SDK can decode it. This is an engineering target,
not a claim that the production archive already qualifies it.

The independent transaction oracle reads actual ordinary creation and append
sidecars generated by the separately pinned 0.20.0 and 14.0.3 SDKs through the
15.0.0 transaction decoder. It checks original bytes, operation, rows and
source version; the typed composite-operation round trip remains outside the
ordinary SQL publication contract. To reproduce from the repository root,
first create the separate legacy and modern environments shown above.

```sh
legacy_txn="$(mktemp -d)"
modern_txn="$(mktemp -d)"
/tmp/pangrova-lance-legacy/bin/python pangrova-lance/sdk-tests/modern-catalog/transaction_fixtures.py 0.20.0 "$legacy_txn"
/tmp/pangrova-lance-modern/bin/python pangrova-lance/sdk-tests/modern-catalog/transaction_fixtures.py 14.0.3 "$modern_txn"
PANGROVA_LANCE_TRANSACTION_LEGACY_FIXTURE_ROOT="$legacy_txn" \
  PANGROVA_LANCE_TRANSACTION_MODERN_FIXTURE_ROOT="$modern_txn" CARGO_BUILD_JOBS=1 \
  cargo test --locked --manifest-path pangrova-lance/Cargo.toml --features transaction-compatibility
```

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

For a published dataset with an existing, authorized nullable-field proposal,
the catalog persists the field allocation ID and Arrow declaration across owner
changes. The Worker passes both through JNI to the Lance writer. The writer
checks the proposal against the allocator in the exact accepted manifest.
Adoption requires an independent read of the candidate manifest and transaction,
the original fields in order, the allocated root field, the expected schema
digest, and the original row count and data-object receipts. SQL ALTER requests the first page of the exact retained S3 manifest with its
ordered original fields. The Worker reports the next field ID only when the
official manifest tracks a non-reusable allocation boundary. A deleted field or
a nested field can occupy an ID above every visible top-level field. The
Coordinator never derives the next ID from the visible columns. Reopening an
existing proposal preserves the recorded ID and Arrow declaration.

To verify the Worker JNI boundary, use the schema fixture produced by
`official_schema_rename_drop_and_historical_reads_via_c_abi`. Keep its MinIO
container running and invoke the following from the repository root before the
fixture's preparation deadlines expire. Use the Worker test classpath from the
same build, including its packaged Native library.

```sh
dependencies="$(mktemp)"
mvn -q -pl pangrova-worker dependency:build-classpath -Dmdep.includeScope=test -Dmdep.outputFile="$dependencies"
worker_test_classpath="pangrova-worker/target/test-classes:pangrova-worker/target/classes:$(cat "$dependencies")"
java --add-opens=java.base/java.nio=ALL-UNNAMED -cp "$worker_test_classpath" \
  org.pangrova.worker.dataset.LanceSchemaEvolutionSdkProbe \
  "$PANGROVA_LANCE_SCHEMA_ABI_FIXTURE_ROOT"
```

The probe compares both candidate digests and the complete independent
observation with the official writer's receipts at versions 2, 3 and 4.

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
| Dependency and provenance | Completed: `pangrova-lance/Cargo.toml`, its lock and `rust-toolchain.toml` pin the official 15.0.0 family; the historical schema oracles stay isolated from the live array engine; `build-lance-ffi.sh` and `lance-ffi-provenance.py` seal and verify the production archive and its complete ABI surface. |
| Java and native ABI | Resolve the official 15.0.0 Java artifact, its published POM and package/API contract. Update the Lance connector and coordination-control test dependencies and all SDK fixture imports together. Qualify Java Arrow 20 mediation and Arrow C Data transfer/release on actual packages; do not mix Arrow Java versions in the product. If not compatible, keep only the official fixture process isolated. Build and verify the one archive/header through `FindLanceCFFI.cmake`, `lance_c_ffi.h`, `LanceBatchReader`, `LanceBatchWriter`, `LanceDatasetPublication`, `LancePhysicalBatchWriter` and `LanceStorageContext`; require the full Native library and JNI/Flight regression. |
| Storage and publication | Reuse `src/table/snapshot.rs` and the exact Object Store adapter as the reader seam. Replace, rather than broaden, the old S3-specific binding, managed write, preparation, cleanup and physical/dataset FFI paths with one qualified provider-neutral scope. The format SDK receives the existing filesystem authority, selected immutable versions and bounded readers; original reserved write acknowledgements and content checks flow to the existing write journal and V191 exact closure. No ambient credentials, parallel signer, current-key discovery, generic SDK cleanup, or independent SDK head publication. |
| Stable identities and schema operations | The official commit must allocate row IDs from its selected manifest's high-water state; Worker preparation must not invent them. Admit only the exact manifest/transaction for the original current reservation, with complete object receipts, immutable field allocation, stable row lineage, deletion visibility and matching schema semantics. Qualify create/activation, append, update/delete/reinsert, compaction, schema-only add/drop/re-add without ID reuse, rename and retained reads after each operation. A conflicting attempt must prepare anew under a new authorized base, never accept an SDK-produced rebase as the old result. |
| Release gate | Fetch the genuine same-version SDK artifacts, verify checksums and complete builds, repeat bounded local SDK tests, shared versioned S3 and OSS transport tests, PG ownership/replay tests, and same-revision packaged Native with local SDK S3/OSS read/write/retention/large-object fixtures; real cloud testing is separate. Keep all stable-row mutation, schema addition and Blob 2.2 publication gates closed until these pass. Once the single modern path qualifies, remove the unshipped legacy implementation and dependency overrides; no new parallel compatibility route. |

The historical 14.0.3 independent graph previously qualified 41 tests. The
15.0.0 graph is a separately pinned replacement and must rerun its own file,
transaction, resolver and C Data tests over the unchanged official SDK corpora.
The dedicated **Lance SDK compatibility** workflow generates the genuine
published Python SDK corpora in separate environments and executes the full
independent Rust regression with the repository-pinned toolchain. With that
toolchain and Python 3.12 installed, run the same gate locally:

```sh
bash pangrova-lance/bin/build-lance-ffi.sh
```

Use a new isolated directory. The official x86 bitpacking crate requires
substantial compiler memory; the GitHub-hosted Linux runner provides a separate
build environment. Neither independent graph establishes production archive,
allocation/publication, the real joined C++ owner, or Native/SQL qualification.
