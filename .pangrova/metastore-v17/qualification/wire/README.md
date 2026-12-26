# V17 S05 isolated current execution-anchor wire candidate

This remains **qualification evidence**, not a deployed service or proof of
a current actor/authority. The sole product IDL is now the original root
`pangrova-protocol/src/main/proto/pangrova/protocol/meta/v1/` namespace:
`meta_types.proto`, `meta_service.proto` and isolated peer-role
`meta_peer.proto`. The former local S05 anchor schema is removed; these
runners generate from the same canonical source. Existing semantic field
numbers/reciprocal vectors remain exact. Peer service is separate to prevent
client-role dispatch to Raft operations.

## Original contract and proposed wire boundaries

The original immutable source is main `21d5bdfc80b46f3a6c75f0af0f29e894badd2674`.
`ExecutionAnchorStore.current(executionId)` returns a live original
`ExecutionAnchor` or an empty optional; PostgreSQL's original `SELECT_CURRENT`
filters `expires_at > clock_timestamp()`. The six exact fields of the actual
Java `ExecutionAnchor` record are preserved, including untrimmed nonblank
execution ID, owner ID, owner incarnation, signed-positive `long` fencing
token, and full `Instant` acquisition and expiry precision. The Java oracle
constructs the original source record, not a substitute DTO. Rust validates the
same protocol values, including Java's whitespace definition, without coercing
signed-positive fencing tokens to unsigned tokens. Timestamp scalar presence
is explicit; seconds zero and nanoseconds zero are real values.

The provisional `ReadRoute` values separate cluster incarnation, group ID,
stable scope ID, deployment authority epoch, scope owner epoch and directory
revision. IDs are opaque authority-issued bytes, not client-invented routes or
assumed UUIDs. Revisions and epochs use unsigned 64-bit comparison; this is
separate from the original signed-positive anchor token. A request may carry a
minimum applied revision only from a prior verified observation of the exact
same route. A wrong cluster, group, scope, epoch, revision or execution ID is
not a successful read. `CurrentAnchorObservation` binds the execution ID even
when no current live owner exists, and carries the actual group-applied revision
and observation instant. **ABSENT means no live anchor at the authoritative
sampled time, not that the durable row, historical receipt, physical work or
retention protection is absent.** Unavailable/no-quorum/stale-route/permission
failure/deadline have no authoritative observation and cannot mean absence.

The future actual service must authenticate the Coordinator's identity and
scope out of band, verify current directory/route and perform a real consensus
read barrier at the current group; the effective deadline is the minimum of
the original absolute request deadline and actual RPC budget. It must not use
local cache/leader guesses, a stale watch, client wall time or a different route
to authorize a read. This candidate's structural checks compare observed time
against the deadline and the actual anchor's acquisition/expiry; neither a
validated read nor any old observation grants a new lease, permits a physical
side effect, or substitutes for `JdbcExecutionTransactionFence.requireCurrent`
inside the same publication transaction. No mutation or arbitrary KV command
is defined by this candidate.

## Strict candidate encoding and measured scope

For this provisional internal v1 wire, reject invalid UTF-8, absent required
fields, unknown fields (recursively), unknown enum values, duplicate singular
or oneof fields, nonminimal varints, and noncanonical field order. Both Java
and Rust decode and compare exact re-encoded bytes; Java also recursively rejects
unknown fields because it retains them while Prost discards them. The actual
future bounded gRPC marshaller/codec must perform this check on **raw bytes
before** the standard generated decoder can merge duplicates or discard
unknowns. Merely compiling ordinary grpc-java/Tonic service stubs does not
implement that prerequisite. There is no runtime backward-compatibility decoder; this is not a general
canonical hash for mutations.

Candidate resource bounds are 16 KiB raw frame, 4096 UTF-8 bytes per text ID,
and 128 bytes per opaque route ID. These are explicit qualification limits,
**not frozen production limits**: S02/S05 must confirm the complete original
allowed identity/cardinality and configured bounds before promotion.

Actual local evidence: pinned protoc36.2, Java 17.0.21.1, protobuf-java4.36.2,
Rust1.98.1, Prost0.14.6, generated grpc-java1.76.0 Java compile, generated
Tonic0.14.11 Rust metadata compile. Independently constructed 54 Java and 54
Rust vectors each pass their own validator and reciprocal other-language decode
(no skipped cases); the complete encodings are byte identical (SHA-256 `740dfa5c5c8ee87849ff2094443f962bdfaaf014f067e4e83eb85452cd73b2dd`).
The golden TSV uses an explicit `-` only for an empty wire byte array; the actual encoded bytes remain unchanged.
The historical isolated descriptor SHA-256 was
`d05275c7c28d3ac764cdf51134eb57acfdb6e54e213688ecc464f6ab82ff78f7`.
The now-canonical anchor descriptor SHA-256 is
`95ab6f8a67d091cedacb008f4eb974a0d696f25c825c91576a3b04d2ee2641bc`; the full Meta v1
repository descriptor is `24e3abf8983d70b9f81bfe0a0cdbbc31bdfe3bbb1a9625a6ae4de400f827558c`.
The current canonical replay passed all 54 in each direction and the original
sealed payload TSV is byte-identical. Vectors include
high unsigned revision/epoch values, original signed `Long.MAX_VALUE` token,
sub-microsecond precision and explicit zero, Unicode/non-ASCII identity,
authoritative absence vs no quorum, wrong owner scope, expired-at-observation,
revision regression, missing/malformed fields, oversized frames, duplicate and
unknown field encodings and nonminimal varints. These are synthetic fixtures,
not a real quorum/read-index server, mTLS authorization, failover, persisted
state-machine or physical data-path qualification.

## Reproduce without a second dependency lock

Run the existing locked R0 Rust dependency probe first. The runner takes its
exact `R0_LOCK` bytes and matching compiler/runtime rlibs, and the original resolved Java
protobuf/gRPC jars explicitly; it does not fetch or mutate that cache, and
creates outputs only in a requested empty `OUT` directory. Set the executable
and dependency variables listed in `run-anchor-wire-probe.sh`, using the existing
pinned R0 dependencies and toolchain, and `SOURCE_REPO` to the original Git
checkout. Then run `bash run-anchor-wire-probe.sh`. It generates both language
types from the single canonical product schema, compiles original anchor source from
the immutable base, compiles the generated service stubs, executes both
independent vector generators and checks both reciprocal decodes and the sealed
`golden-vectors.tsv`. No certificates, private paths, binaries or local cache
artifacts are part of this evidence bundle.

The reciprocal wire replays use the exact historical R0 dependency selection
(47b81c7b…; recover its lock bytes from the qualified earlier commit), solely
for the pinned Prost/Tonic codegen/runtime and original fixture oracle. The current
product workspace uses the separately approved AWS-LC/JSON R0 lock; these local
wire replays do not certify that new provider or live actor authority.
