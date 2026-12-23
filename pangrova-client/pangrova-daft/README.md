# Pangrova Daft (qualification candidate)

Independent optional adapter pinned to Daft 0.7.26 (custom DataSource API is early development). Use the same version of the original Pangrova wheel with B1 integrations and Arrow 20. No Daft or Ray dependency is installed by the core client. Install a named local worker factory that obtains credentials inside each executor. Provide the exact authorized Arrow schema and fixed Dataset selection; the adapter rejects nonrepresentable metadata/nullability/types, not silently casts.

`read_dataset(selection, WorkerClientFactory("my_package.worker", "client"), schema, partitions=4)` uses the original bounded Reader. A snapshot requires one task; a materialized range is split using the original stable logical shard contract, skipping empty ranges. Discovery/predicates, nonidentical projections, limit/aggregate pushdown are deliberately rejected; physical-member delivery requires application-confirmed checkpoint semantics, not inferred ACK from Daft iteration. No direct object URIs. No exactly-once or zero-copy claim. Distributed runner qualification is separate.

Upstream v0.7.26 `daft/io/source.py`, `daft/io/pushdowns.py`, `daft/recordbatch/recordbatch.py` define the APIs used. Tests are split into dependency-free bridge tests and real Daft/Arrow contract test; absence of the exact wheel is not a pass.
