# Indexing Module Boundaries

The [architecture rules](../.pangrova/rules/architecture.md) define module ownership and dependency constraints.
Four real artifacts exist today:

| Artifact | Current ownership |
|---|---|
| `pangrova-indexing-api` | Calling model, strategies, and payload-serializer extension contracts; production dependencies are only Common and Connector API |
| `pangrova-indexing-codec` | Predicate encoding, public index file framing, CRC, type-encoding helpers, and the serializer registry |
| `pangrova-indexing-strategies-builtin` | The nine existing Java strategies plus payload serializers, value normalization, and the Bloom pre-parse representation |
| `pangrova-indexing-lifecycle` | Build, evaluation, caching, and lifecycle; depends on independent Persistence ports. Planner owns Calcite vector recognition and retrieval-plan selection and consumes only Indexing API contracts. |

Server discovers the strategies actually loaded through `IndexEngineRegistry` and
populates `TypeSerializerRegistry` with those instances. Each strategy supplies a
payload codec paired with its own original build result. An empty production
registry, duplicate types, or a missing codec fails initialization. The builtin
artifact publishes the service descriptor, and Server consumes it as a runtime
dependency. Strategies hold no threads or connections.

Build orchestration, attempts, and mapping conversion belong to `core.build`;
circuit breaking and evaluation metrics belong to `core.evaluation`; file I/O and
caching belong to `core.storage`; schema-change handling belongs to
`core.evolution`. Business packages borrow only Persistence persistence ports.

`IndexStrategyProvider` has no separate read-only preprocessing hook. Evaluation
must preserve types, no-false-negative semantics, concurrency-safe reads, and
complete memory estimation. Bloom estimation includes the serialized array, the
independent parsed array, and estimated object overhead. Corrupt data must not
enter the cache; evaluation returns UNKNOWN, while cancellation and authorization
errors still propagate. No exact JVM object layout or performance improvement is
promised.

The public file magic, version, type stable ID, schema hash, writer build ID, and
CRC algorithm are unchanged. Core owns the pure value state
transitions of IndexDescriptor; persistence publication must still pass the
current authority, generation, and transaction fencing.

The coordinator-side Java L2 evaluation service has been removed: the coordinator
performs L0 (min/max metadata) and L1 (native connector) pruning only, and L2
evaluation runs on workers. The actual Worker hint chain is: SplitFetcher writes
the hint into Proto, the Worker submits the task through JNI, and the C++
VeloxTaskRunner invokes IndexHintFilter.

Follow-up work includes persistence capability port subdivision and tightening
default semantics, full-role
assembly, and an unsupported-capability inventory. Actual validation and
per-class disposition are governed by the current code and tests.

Encoded-data ownership has been tightened: Bloom/N-gram output can be written as a
snapshot or as an independent read-only ByteBuffer; builtin evaluation uses a
read-only view. Bitmap EQ/IN uses fixed-point membership, and R-tree
construction/encoding uses coordinate access; modifying the snapshot does not
change the original payload. BitSet and nested postings likewise isolate input
and output mutations. These component-level loops do not change the unsupported
status of the Java evaluation described above and do not prove immutability of
arbitrary Comparable keys. Buffer ownership is covered by the current Codec and
evaluation tests.

Multi-column BTree keys are now owned by `CompositeIndexKey` in the API, and the
Codec encodes the full tuple with tag 11; the former Provider-private key classes
have been deleted. Tuples accept only the immutable scalar types listed in the
documentation and reject null, nested, oversized components and incompatible
shapes. The builder validates page size and row shape; an empty key set lacks
NULL coverage information and cannot directly conclude SKIP. Real SQL index
creation and published-file readability are verified independently; Native BTree
pruning remains unwired. See the current `CompositeIndexKey` implementation and
tests for details.

## Index metadata and build ownership

The `pangrova-metastore-indexing-api` module defines build claims, file
mappings, generation manifests, publication requests and events. The
Coordinator resolves the authorized table and submits typed requests to
MetaServer. A declaration records the selected source and build generation.
Only the published generation bound to the current declaration can be ready.

Each submission has its own attempt ID. A replacement cannot clear a previous
attempt's cancellation or inherit its claim. A failed release must remain
visible even if the build was cancelled or the generation changed. File
positions remain consecutive across batch flushes within the same attempt.

The managed Iceberg scalar publication command accepts local mappings.
Remote artifact versions require an exact custody receipt. End-to-end
publication from the SQL build path and recovery after an interrupted upload
still need qualification. See [Indexing architecture](../docs/architecture/indexing.md)
for the authority checks and lifecycle requirements.
