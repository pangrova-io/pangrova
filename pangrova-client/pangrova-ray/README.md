# pangrova-ray (development)

A separate optional Ray Data integration for an exact Pangrova published Dataset.
Core `pangrova` never imports or depends on Ray. This package pins Ray 2.60.1's
Datasource/ReadTask DeveloperAPI, and uses the existing Arrow 20 SDK contract.

Build an `InputSelection` and a trusted `WorkerClientFactory` from the original
SDK. Install the factory's module on every worker. It obtains its credentials
locally; only a module/function name, immutable manifest, projection and
bounded plan are serialized. No live Client, token, ticket or socket is
accepted. Caller-provided Arrow schema is checked against every returned batch.

```python
from pangrova_ray import RayReadPlan, read_dataset
plan = RayReadPlan(selection, worker_factory, expected_schema,
                   logical_shards=8, max_block_bytes=16 * 1024 * 1024)
ds = read_dataset(plan, concurrency=2)
```

The explicit materialized shard roster is stable across Ray parallelism,
with global int64 `__pangrova_ordinal` in each result. Logical SNAPSHOT
supports exactly one unordered task; no OFFSET/rank partitions or ordinal are
fabricated. Projection is explicit in the immutable selection, not arbitrary
predicate or projection pushdown. Ray per-task limits can terminate an
unconfirmed read prefix; neither block arrival, task completion nor replay is
an application commit. Only the consuming application owns atomic confirmed
progress and output identity. No sink or external write is performed by this
source. The qualified PHYSICAL mode uses the original paginated member API. Call
`discover_ray_physical_plans(selection, worker_factory, expected_schema)`
and consume one (next_metadata_cursor, plan) at a time with `read_dataset`.
A cursor with a successor means metadata enumeration is incomplete. Each task
opens one original locator member through the verified read-only page API;
a page candidate is never persisted or acknowledged by Ray. A full member
that exhausts its configured read budget before the terminal page fails,
rather than silently ending. A Ray prefix limit may intentionally stop
early. Physical and SNAPSHOT output contain only the original projection,
not synthetic ordinals; project a stable sample ID for application-level
deduplication. The read adapter itself does not claim exactly-once output.

Ray owns the task scheduler, object-store resources and spilling. Set Ray's
object-store and worker budgets separately. The source rejects blocks exceeding
its declared Arrow backing-buffer budget; this is not a guarantee about
transient underlying Flight decoding, downstream copies or Ray's total heap.
No large driver materialization occurs. The local tests exercise actual SDK
contracts, real Arrow and controlled read boundaries, not an installed Ray
cluster or production provider. Full pinned Ray, multi-node, Train and
fault/pressure qualification remain separate.

## Opt-in runtime gate

Install the package with its exact pinned Ray dependency in an independent
environment. Prepare an authorized, already published, small ordered fixture
with an independent expected Arrow table and worker-local factory. Run
`python acceptance/ray_runtime.py your_fixture_module` (or pass an existing
Ray cluster `--address`). This gate executes real Ray tasks and original SDK
reads, tests fixed logical shards across Ray parallelism hints, unknown byte
estimates, schema, row limits and two independent replays. It does not
simulate a production node failure or claim externally atomic output.
