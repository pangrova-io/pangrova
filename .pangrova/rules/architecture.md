# Architecture

## Ownership

Follow the [product boundary](../../docs/architecture/product-boundary.md).
The [module manifest](../modules.yaml) owns package roots, providers and
dependency direction. Keep the contract at the provider's public entry point.
Consumers depend on that contract. Process hosts select implementations and
own their lifecycle. Keep provider SDKs out of public contracts.

Prefer an existing module. Split for an independent API, runtime, classloader,
packaging or resource lifetime. Keep package ownership unambiguous and imports
acyclic. For an ownership change, align the POMs, manifest and assembly, then
regenerate the baseline with `.pangrova/scripts/generate-module-baseline.py`.

## Durable state

Each fact has one authoritative writer.

| Owner | Responsibility |
|---|---|
| Business domains | Models, policies, operations and conflict handling |
| MetaClient | Typed requests, routing, deadlines, pagination and result lookup |
| MetaServer | Trusted identity, current authorization, ownership, constraints, receipts and recovery |
| Connector and format SDK | Native schema, snapshots, manifests and publication semantics |
| Object storage | Data, immutable definitions, large histories and evidence at exact versions |

Route new internal control state through MetaServer. Keep external connectors
independent. The Rust service uses OpenRaft and local RocksDB. Use typed keys
and bounded point, batch or ordered reads in one qualified group view. Resolve
names to stable identities where reuse could transfer old permissions. Recheck
authorization and version before disclosing candidates. Caches and telemetry
cannot confer authority. Distinguish absence, denial and unavailable state.

At apply, check the expected identity, generation, revision, owner, lease and
permission basis as applicable. Check uniqueness and derive index changes from
the old and new rows. Persist rows, indexes, receipts, full applied LogId and
any membership change in the same group batch. Restore a consistent snapshot
before replay. Coordinate cross-group changes through explicit durable steps.

Persist intent before external effects. Resolve uncertain outcomes by original
operation ID and digest. Never infer failure from a missing acknowledgement.
Keep referenced versions protected until readers and outstanding work drain.
Require exact object versions, conditional deletion and current authority.
Use source-certified progress for synchronization.

## Execution

The Coordinator authorizes, plans, admits and dispatches. Workers own data
movement and computation. Relational writes run through Worker execution,
then a fenced, journaled publication. Apply row policies and masks to the
correct inputs and preserve unaffected rows. Keep one current execution owner.
A lease expiry alone cannot prove physical work has stopped.

Security owns policy decisions. A model response or search index supplies
candidates only. AI actions follow the same validation and authorization as
other requests. Training and inference platforms remain external.

## Java / Native boundary

The Worker loads the packaged JNI library. Protobuf carries commands, Arrow C
Data or typed IPC carries data, and Velox owns execution vectors. Keep the
Coordinator independent of Worker implementation and JNI. Make buffer ownership
and copies explicit.

Only JNI entry points export Java symbols. Keep engine, UDF and Lance free of
command internals. Share physical type projection in `engine/velox/type/`,
Arrow validation in `engine/columnar/` and byte budgets in `engine/resource/`.
See [Native boundary checks](../scripts/check-native-boundaries.sh) for allowed
seams and [include checks](../scripts/check-native-includes.py) for cycles.
