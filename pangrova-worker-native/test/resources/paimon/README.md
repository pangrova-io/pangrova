# Actual Paimon SDK Avro metadata

These four immutable objects were produced by Apache Paimon 1.4.1 using its
ordinary batch writer and the default Avro/Zstandard manifest settings. The
source tables have `id BIGINT`, `region STRING`, `label STRING`, partition by
`region`, one bucket keyed by `id`, and Parquet data files. Two commits write
`(1, east, old)`, `(2, west, NULL)`, then `(1, east, new)`. The primary-key
variant additionally keys by `(region, id)`. No metadata records were fabricated.

The two entry objects each contain two ADD records; each list object contains
one manifest reference. Native tests read all nested fields and nullable arrays.
The ordinary append/primary-key SQL paths now compare the complete twenty
columns with the SDK across commits. The repository validation inventory records
the exact affected-scope results; these fixtures alone do not prove the broader
type, filesystem or final production acceptance matrices.

The source configuration and two commits are listed above. The runtime source
version is pinned by Maven; the capture date is 2026-10-21. The source properties, metadata
schema, entry serializers and field values were checked against that SDK's source
JAR. Field encoding follows the [Avro object container specification](https://avro.apache.org/docs/1.12.0/specification/).

| Object | SHA-256 | Bytes |
| --- | --- | --- |
| `append-manifest-entry.avro` | `115c498104cb8006deb2ada92b43b479cb9272e509e9be511d6fdb6bc7f4c6ad` | 2176 |
| `append-manifest-list.avro` | `53abe36924052d41a6f31ae98c991e76f1a5884af9baf9cca7779e73887ea314` | 1121 |
| `primary-key-manifest-entry.avro` | `35a03f5495336f550879b45e0dc95fa3457893a60c9f5990ccebac677924efb2` | 2183 |
| `primary-key-manifest-list.avro` | `9eeb0ba713111e9e83743957becc530600da4b855c7b6fae681801cbc4f65b9d` | 1122 |

The `*-files-oracle.json` files pair the original entry objects with their
original snapshot JSON, schema JSON, complete SDK physical-identity SHA-256s,
and all twenty `FilesTable` output values for those exact physical files.
Only output `file_path` prefixes are replaced with `file:/fixture/`; the data
file names, original metadata bytes, statistics and creation timestamps are
unchanged. Snapshot URIs are supplied by each test's temporary directory.
Creation timestamps use `Timestamp.getMillisecond()` in the golden values.
Native reads the original Avro object; the golden result values are never
included in its read context. The identity framing is big-endian length-prefixed
UTF-8/bytes following the complete SDK `FileEntry.Identifier` fields.

- `append-files-oracle.json`: SHA-256 `08caefd64e7dd44cf45bffe432ed44d22cb917cb3750ec078a010dbdeb776183`.

- `primary-key-files-oracle.json`: SHA-256 `53c9f18c446874eaeb56fd8422814ac23aa9f9cc564e71040faa19085ac2d12a`.

`projected-manifest-entry.avro` is a controlled metadata edge fixture written
by the same SDK's `ManifestFile.write`, derived from one original primary-key
entry through `DataFileMetaSerializer.toRow/fromRow`. It sets level 3,
`extraFiles=[companion.index]`, embedded index bytes `01 02 ff`, source COMPACT,
an external `file:/fixture/external/` path, first row ID 900, a null delete count,
and `writeCols=[id,label]`. The SDK-computed complete file identifier is frozen
in `projected-files-oracle.json`; its changed result values come from the
round-tripped SDK `DataFileMeta` getters. This is a serializer/Native boundary
fixture, not evidence of a committed projected-write data file or of compaction
SQL. Native verifies every non-null output array element, not only array size.

- `projected-manifest-entry.avro`: SHA-256 `8eebabd2204542c0370658d4ba2dff7a8b16fb1978dcc5753137671d10f35f4a`.

- `projected-files-oracle.json`: SHA-256 `b96e28f1d276b43179546f695403963bbeb1778538776a99301453c874f418c2`.

## Exact retained source descriptors (Paimon 2.1.1)

`exact-source-sdk-2.1.1.tsv` contains twelve unmodified serialized Java DataSplit
messages from three accepted immutable snapshots for each provider. Each row
records capture filename, original message SHA-256, canonical Java split ID,
provider, exact file URI, original object version, file length, physical row
count, and the complete original protobuf bytes encoded as hexadecimal.

These are genuine local PG16.16 retained publications using Apache Paimon 2.1.1
and official AWS SDK 2.54.17 or Alibaba OSS SDK 0.6.1 against signed local provider
fixtures. The ordinary `PaimonSdkSessionTests.verifyNativeDescriptors` path
checked the original PG accepted member, SDK file shape/row count, canonical
codec, and exact Parquet header read before capture. No fixture was synthesized
from the expected split ID. The table-root retained scope is not a Native reader
admission grant. Native independently checks all twelve identities and rejects
admission through the still Iceberg-only ordinary reader gate.

## Exact fixed-primary-key merge groups (Paimon 2.1.1)

`exact-mor-sdk-2.1.1.tsv` freezes the actual official SDK corpus from
immutable snapshots 1 (historical), 3 (before COMPACT) and 4 (after COMPACT).
The source uses fixed two buckets, `id` as primary key, Parquet,
DEDUPLICATE and no deletion vectors or changelog. The SDK reads six historical
rows and nine visible rows before and after compaction. Snapshot 3 contains
six files and eighteen physical rows; snapshot 4 contains two files and nine
physical rows. Each of the eight distinct original files was separately
written and reopened by official S3/OSS SDK fixtures, with the exact version
and byte size confirmed by independent reads.

The production Java `DataSplitProtoCodec` and `ExactSourceReadContract`
encode those SDK member facts and provider receipts into twelve original
canonical groups (three snapshots × two buckets × two providers). The fixture
is textual, with capture, provider, snapshot, original split ID, member count,
serialized DataSplit, and serialized Worker-local storage binding in each row.
The Worker bindings use the catalog warehouse as their root. The Worker storage
scope resolver validated the SDK table as a child of that warehouse for each
provider. All serialized SDK splits, member versions and split IDs are preserved.
The bindings use only inert test credentials and local fixture endpoints.
Native tests check full member identities, ordering, and original task
integration for S3, and private identity/route handling for OSS. No provider
endpoint is contacted by these descriptor/reader-construction tests. These
fixtures alone do not establish a running Native MOR merge or production
qualification.

SHA-256: `3cf0d10028078418892c60a2369ad63a51fa6a96c25a5d67ae2d8bee2ca497fe`.
