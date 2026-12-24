# Pangrova Daft (qualification candidate)

Independent optional adapter pinned to Daft 0.7.26 (custom DataSource API is early development). Use the same version of the original Pangrova wheel with B1 integrations and Arrow 20. No Daft or Ray dependency is installed by the core client. Install a named local worker factory that obtains credentials inside each executor. Provide the exact authorized Arrow schema and fixed Dataset selection; the adapter rejects nonrepresentable metadata/nullability/types, not silently casts.

`read_dataset(selection, WorkerClientFactory("my_package.worker", "client"), schema, partitions=4)` uses the original bounded Reader. A snapshot requires one task; a materialized range is split using the original stable logical shard contract, skipping empty ranges. Optimizer projection accepts only a nonempty subset of the already authorized selection in original source-field order. MATERIALIZED mode narrows the original range request without changing its ordinal bounds; SNAPSHOT reads the original authorized projection and projects verified Arrow batches locally. Native Daft residual predicates and limits are evaluated by the pinned Daft engine over the original authorized scan contract; a zero limit needs no input reads. Partition-filter and aggregation pushdowns, and direct zero-column scan requests, remain explicitly rejected. Physical-member delivery uses the independently qualified read-only source described below. Durable consumption still requires application-confirmed checkpoint semantics, not inferred ACK from Daft iteration. No direct object URIs. No exactly-once or zero-copy claim. Distributed runner qualification is separate.

Upstream v0.7.26 `daft/io/source.py`, `daft/io/pushdowns.py`, `daft/recordbatch/recordbatch.py` define the APIs used. Tests are split into dependency-free bridge tests and real Daft/Arrow contract test; absence of the exact wheel is not a pass.

Pinned optimizer evidence: [projection rule](https://github.com/Eventual-Inc/Daft/blob/v0.7.26/src/daft-logical-plan/src/optimization/rules/push_down_projection.rs#L147-L170) preserves source-field order while pruning the schema; [filter rule](https://github.com/Eventual-Inc/Daft/blob/v0.7.26/src/daft-logical-plan/src/optimization/rules/push_down_filter.rs#L176-L214) may remove the residual when strict pushdown is unsupported, so we do not ignore it. [Join regressions](https://github.com/Eventual-Inc/Daft/blob/v0.7.26/tests/io/test_datasource_join.py) exercise pruning. The pinned native Python scan [executor](https://github.com/Eventual-Inc/Daft/blob/v0.7.26/src/daft-micropartition/src/python.rs) applies the residual filter to scan input before final projection. We retain the authorized predicate fields, even when omitted from the final projection; final filtering stays in the same Daft evaluator. No predicate expression is turned into SQL or claimed as server pushdown. Pinned Daft also applies its native local ScanTask limit after residual filtering and preserves a separate global Limit because the Python DataSource cannot absorb the global limit. Zero limit is typed empty without opening source tasks; a positive limit may intentionally stop a read prefix, releases original scope, and never acknowledges application progress. A native explicit sort remains upstream of its global top-N semantics; this adapter claims no stable order for an unordered selection. Partition-filter and aggregation pushdowns remain unsupported; normal Daft count and aggregation execute above the authorized source. Low-level task batches are native residual inputs, not completed filtered or globally limited results. Formal Daft engine tests require real pinned wheels.


### Qualified physical Dataset members

For an independently qualified physical selection, use
`discover_physical_sources(selection, factory, expected_schema)` and consume
one returned `(next_cursor, source)` page at a time. A source retains the
original complete physical projection and applies a legal optimizer projection
locally after original page validation. The logical member identity is
independent of page size; metadata continuation is not a consumption cursor.
Reads replay the original member, never emit invented ordinals or application
acknowledgments, and fail when an incomplete member exhausts its budget.
For durable confirmed cursor progression, use the core application checkpoint
API rather than treating successful DataFrame execution as a commit.
