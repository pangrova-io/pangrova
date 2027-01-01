# S25 worker registration, liveness and discovery wire evidence

Isolated **test companion only**, importing the single canonical product
`meta_types.proto` from the root Protocol module (SHA256
afbf992d1f11432d40d334fd10b6b38806f6cb15cf8b1582d941f91eebf68d97).
The previous local S05 schema has been retired. ReadRoute and AnchorInstant
retain exact field numbers and reciprocal vectors. No new production Registry
service, authority, auth policy or activation.

Actual generation: pinned protoc 36.2, JDK17 generated Java, Rust1.98.1
prost/prost-build 0.14.6. Java construction uses the original
CapabilityInventoryCodec.encode(ActualNativeCatalogue.inventory()) and
actual WorkerRegistrationRequest, WorkerExecutionIdentity,
WorkerShuffleDeployment, StagePreparationCapability and metadata
validation. No invented inventory. The current original v2 Native handshake descriptor
SHA256 is f2c3a8c15e062f0d6cb82aaf8d9a5753040f11fe358a0773b4d90546ddf0ed1d,
including the exact R07 CREATE reservation fields and R09 retained media
payload proof. The Java fixture asserts this local identity before generation.
A stale generated Runtime class produced historical descriptor 31323c2d…
(without the two CREATE reservation fields); those historical compact vector
hashes correctly failed against the current fixture. The refreshed compact
hashes preserve all 49 names, semantic outcomes and byte lengths; current
reciprocal generation passes the same unchanged hash gate. The Rust fixture uses exact same
synthetic actual Java-generated inventory bytes by equality, not a general
Rust semantic capability decoder. No actual endpoint host DNS check is
claimed by this test. Transport metadata cap in companion is a conservative
binary size check; Java additionally applies the actual legacy JSON limit.
Production packed-byte bounds and general cross-language validation must
be fixed and qualified by S05, not inferred from these samples.

The generated typed fixture keeps stable registration fields separate from
soft heartbeat values and diagnostic observedAt. Hard generation, signed
positive fencing token, revision, registeredAt, committed expiry and lifecycle
are separate values. Optional scalar presence distinguishes explicit
zero endpoint and false CDC from missing; cache summary optional presence
distinguishes absent from reported empty. Exact Stage mode+scope+MIME requires
private COPY port, optional shuffle requires correct mode/provider.
Static original fields were separately reflected from original source
(S25 field oracle 22 components, 32 original JDK tests and 7 reference tests).
New generation/revision are uint64 nonzero, with test values above 2^63;
token uses original positive signed int64. Epochs remain independent.
Strict canonical test bytes checked by exact decode/re-encode, Java
recursively rejects unknown fields (Prost discards and thereby fails byte
comparison). This is candidate strict versioned fixture behavior, not
a general protobuf interoperability guarantee.

Test observation page binds exact route and applied revision, rejects
wrong revision and duplicate logical Worker ID, checks member revision
not after snapshot. Known absent/fenced examples bind exact route,
revision and requested worker context (fenced echoes all three identity
components, generation and token); unknown/resync remain distinct
nonauthoritative outcomes. This finite corpus is not a watch server;
fixed revision pagination, reconnect/compression, committed operation
replay and lease safety remain previous independent model obligations,
then actual Meta implementation + distributed qualification as specified
in V17. Fixture cap of 128 members and 100 cache paths is a test bound,
not newly frozen production policy. No actual signed JWT or role claims,
remote enrollment, renewal, replay, state mutation or physical drain.
Renew "eligible" means exact fixture input match, never ACK or receipt
of mutation, and stale old token/incarnation/generation is distinct
from unknown. Test-only identity/digest values are synthetic.

Actual final execution: 38 Java-generated vectors independently parsed
and validated by real Rust Prost; 11 independently Rust-generated
vectors parsed/validated by real Java; seven common vectors fully
independently constructed with byte-for-byte equality. Negative
cases include wrong/missing optional fields, stale generation/token and
incarnation, malformed identity, missing operation, wrong snapshot
revision/duplicate worker, absent identity/revision mismatch, fenced
missing route, wrong domain/incarnation/generation/token, unknown tag and duplicate oneof, invalid CPU, and bound
checks. All 49 validations passed. Large raw vectors and the actual
synthetic inventory are local evidence only; compact per-vector length
and SHA256 are in vector-sha256.tsv. Generator uses same exact imported
schema; no duplicate definition. Generated descriptor SHA256 is
e6e0df72ec474ef50971f2c8a3dcd8927b5713856c186cf9d1aab7d6e40da393,
verified by the runner. The actual native capability fixture and shared
AnchorWireOracle are required to reproduce; do not ship fixture as API.

## Reproducing the evidence

The adjacent executable run-worker-wire-probe.sh resolves the shared
S05 schema and AnchorWireOracle in the parent qualification/wire directory
(one source only), verifies original R0 locked dependency digest, exact
shared source hash and generated descriptor, and extracts nine pinned
original Java source blobs from 21d5bdfc. Provide SOURCE_REPO, an empty OUT,
PROTOC, JAVA_HOME, ORIGINAL_JAVA_CP_FILE (actual original generated v2
classes, dependencies, Native catalogue test-kit capture artifact), RUSTC,
R0_LOCK, RUST_DEPS, PROST_RLIB and PROST_BUILD_RLIB. The optional
S05_WIRE_DIR is for isolated candidate testing against the single actual
shared source, never for arbitrary replacement (the hash is checked).
The complete runner was executed from empty OUT against the actual
committed shared candidate: 49 reciprocal generated vectors matched the
compact golden hashes. The raw vector TSVs, binary descriptor, generated
source and compiler outputs are not versioned here.

Current canonical-root replay: all 49 reciprocal vectors matched unchanged sealed hashes.
