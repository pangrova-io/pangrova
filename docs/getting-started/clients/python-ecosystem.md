---
title: "Python Ecosystem Integrations"
description: "Optional PyTorch, Ray and Daft adapters using one exact authenticated Dataset contract"
---

# Optional Python ecosystem integration

Pangrova's existing Dataset, FILE, catalog, snapshot and Arrow Flight
authorities remain the single data foundation. The external application owns
compute, model state, task scheduling, output publication and checkpoints.
Framework adapters do not open raw managed object paths, write the Metastore,
create a second access token scheme or embed a training framework in the server.

## Distribution and compatibility

Build the three development wheels from the same qualified source revision.
These are pre-release packages; the optional adapters are not separate
server engines or services.

| Distribution | Current contract | Runtime boundary |
| --- | --- | --- |
| `pangrova` | Standard-library client; optional Arrow 20, NumPy tensor and PyTorch extras | No required Ray, Daft, PyTorch, Arrow or GPU package |
| `pangrova[torch]` | CPU reference pin PyTorch 2.5.1, Arrow 20 | Install the intended official CPU or CUDA wheel in the external application environment |
| `pangrova-ray` | Independent dependency on the same core wheel, Ray 2.60.1, Arrow 20 | Ray Data / Train owns Ray task and object-store scheduling |
| `pangrova-daft` | Independent dependency on the same core wheel, Daft 0.7.26, Arrow 20 | Exact schema conversion; optional Daft Ray runner qualification uses its upstream-compatible official Ray 2.59.0, not `pangrova-ray` |

Use an independent virtual environment for each framework; install the core
and sibling wheel together. No framework dependency is shared implicitly.
Run the original SDK contract gate and the additional installed-wheel lanes:

```bash
bash .pangrova/scripts/test-python-sdk.sh
bash .pangrova/scripts/test-python-ecosystem-wheel.sh ray
bash .pangrova/scripts/test-python-ecosystem-wheel.sh daft
```

These exercise source/wheel contracts and actual pinned installed framework API
bindings. They do not establish remote production provider, multi-host training,
or GPU/long-stability throughput qualifications.

For the original SDK read APIs, see the [Python Dataset reader](python-training.md).

## One original Dataset input contract

Load the exact authorized published manifest with the original SDK. Provide a
trusted importable application module which constructs a new Pangrova Client
inside every worker. Its credential source and deployment configuration are
owned by the application. Never put a credential, live client, open Flight
reader, grant, or anonymous closure in a distributed task descriptor.

```python
from pangrova.integrations import InputSelection, ReadBudget, WorkerClientFactory
from pangrova.dataset_client import get_dataset_manifest

# connect() is an application's trusted local credential-acquiring function.
factory = WorkerClientFactory("my_application.worker", "connect")
with factory() as client:
    manifest = get_dataset_manifest(client, "lake", "training", "samples", 7)

budget = ReadBudget(max_rows=8192, max_bytes=128 * 1024 * 1024,
                    max_pages=16, max_concurrency=4, timeout_seconds=120)
selection = InputSelection(manifest, "MATERIALIZED", ("sample_id", "feature"),
                           budget, start=0, stop=manifest.row_count)
```

The example requires the published **ordered MATERIALIZED** contract and
matching selected column names. Choose a fixed logical shard count so each
task fits its row budget and the decoded Arrow size is appropriate. The
selection digest binds the original Dataset version, manifest, schema,
source version vector, mode and interval. The shard identity is independent
of a selected execution worker, and does not authorize access.

- **MATERIALIZED:** original half-open stable ordinal intervals, deterministic
  disjoint logical shards. An empty published range opens no read task.
- **SNAPSHOT:** ordinary defined projection and exact source vector. Only one
  unordered whole-stream shard; no invented row count, OFFSET or ordinal.
- **PHYSICAL:** only when an original qualified plan digest is advertised.
  Discover bounded pages of exact locator members. Metadata cursor does not
  acknowledge consumption and physical positions are not dense ordinal IDs.

The framework-neutral `open_complete_physical_shard_batches(factory, shard, schema)`
context manager from `pangrova.integrations` streams one original physical member
as a replayable read task. Its output uses the same `(None, None, RecordBatch)`
tuple shape as an unordered snapshot; it does not invent global ordinals.
Normal EOF requires the complete original member, even across several pages.
Early close releases the read without acknowledging application progress. Use
`open_physical_shard_pages` when the external application needs explicit page
boundaries and its own durable consumption checkpoint.

A reader revalidates the complete published manifest under current credentials
before opening the original stream. Per-task page/row/Arrow backing-buffer
budgets and one overall deadline bound delivery. These do not replace server
admission, framework object-store or decoder-memory limits. A failed read is
never silently switched to a newer Dataset or another storage path.

## Framework read adapters

PyTorch application-side `IterableDataset`:

```python
import torch
from pangrova.integrations.torch import PangrovaIterableDataset

data = PangrovaIterableDataset(selection, factory, shard_count=32, worker_slots=1)
loader = torch.utils.data.DataLoader(data, batch_size=None, num_workers=0)
```

Use a fixed shard count independent of rank/loader count. Recreate the loader
after epoch or reassignment; no implicit duplication, padding or optimizer
update is performed. Tensor conversion accepts explicit selected numeric,
nullable, qualified fixed/variable tensor and declared binary/text media
reference columns. Incompatible types and decoded output budget overruns
reject. Media decoding and GPU transfer are application-owned.

For a separately approved trusted PyTorch deployment, the existing SDK
acceptance directory provides an opt-in distributed fixture:

```bash
# Set NODE_RANK, MASTER_ADDR, MASTER_PORT and PANGROVA_FIXTURE_MODULE
# from the approved deployment configuration on each of two hosts.
torchrun --nnodes=2 --nproc-per-node=1 --node-rank="$NODE_RANK" \
  --rdzv-backend=static --master-addr="$MASTER_ADDR" \
  --master-port="$MASTER_PORT" \
  pangrova-client/pangrova-client-python/acceptance/torch_distributed_runtime.py \
  "$PANGROVA_FIXTURE_MODULE" --logical-shards 4 --minimum-observed-hosts 2 --device cpu
```

The importable trusted fixture defines `build()` returning the exact
materialized selection, named worker-local client factory, independent
bounded ordered BIGINT IDs, their selected column and an integer origin.
Choose a small equal-size, nonoverlapping logical fixture and fixed shard
count independent of the number of hosts. The same DDP oracle used by the
mandatory local rank test compares all rank inputs and synchronous model
and optimizer state against independent exact expected rows. Use
`--device cuda` only on a real CUDA/NCCL deployment; it rejects CPU
fallback. Distinct observed hostname hashes are a diagnostic, not an
independent proof of separate physical hosts. Operator deployment records
and failures/recovery, throughput and actual GPU/multi-host acceptance
are separate requirements. The fixture never commits training progress.

For applications with an independently durable collective checkpoint owner,
`pangrova.integrations.torch_collective` provides the bounded exact
`TorchCollectivePlan`, `TorchRankReceipt`, `TorchCollectiveStep` and
`commit_collective_step` contract. It binds the original previous
application commit, epoch, generation, step and complete exact rank/shard
roster. Every rank reports content-addressed model/optimizer and RNG artifacts;
idle ranks cannot manufacture shard progress. The external application must
verify the durable artifacts and rank identities and atomically compare and
swap the whole original step. Unknown commit acknowledgement is not retried.
With an independently retained complete original proposal,
`recover_collective_step(proposal, authority)` performs one read-only
`lookup(expected_commit_sha256)` against that same application's durable
receipt owner. The original owner must verify current authorization, actual
commit and retained artifact evidence; the SDK checks the complete canonical
step, including original owners and generation. An absent, inaccessible or
different receipt is not permission to submit again. This is not a latest
training-step lookup or a membership handoff.
The repository's `examples/python/torch_collective_owner.py` is a bounded
local application-owned reference, not a core service. It stores the verified
model/optimizer and rank CPU RNG bytes, complete collective receipt and
confirmed original shard cursors atomically in one private local SQLite
transaction. It permits a trusted application to enroll the original next
plan or fence an uncommitted generation without changing its cursor;
competing or stale owners cannot commit. A lost acknowledgement is recovered
only through the original exact current receipt and independent rank artifact
readback. Fresh CPU objects can restore via the existing `TorchCPUState`
contract. Use a private directory and explicit artifact capacities; this
reference separately bounds retained receipt wire bytes (including when
artifact digests are reused) and immutable artifact bytes. It retains history
until either logical capacity is reached and does not automatically delete
history. SQLite metadata, journal and page overhead are not part of these
logical byte budgets; the application provides a separately bounded volume. It does not
authenticate remote ranks, provide a multi-host durable store, perform DDP
collectives, qualify GPU state or substitute for the application's external
distributed control plane.

The optional `examples/python/torch_collective_network.py` shows how to attach
remote processes to that same application's single durable owner, rather than
mounting SQLite remotely or adding a Pangrova service. A trusted application
enrolls an exact original `TorchCollectivePlan` locally, installs a server TLS
certificate and trusted client CA, and configures distinct SHA-256 certificate
fingerprints for its driver and each rank. It constructs
`CollectiveNetworkOwner(local_owner, plan, driver_fingerprint, rank_fingerprints)`
and serves it through `CollectiveTLSServer` with a TLS context requiring client
certificates. A remote rank uses its own verified HTTPS context with
`RemoteCollectiveOwner` to submit its original receipt and exact CPU artifacts.
The driver passes the complete original proposal to
`commit_collective_step(proposal, remote_owner)`. The authenticated rank reports
are transient and bounded; only the existing local durable CAS persists the
complete step and all artifacts atomically. Rank reports are not step
acknowledgements. Unknown commit results must use one exact current lookup
through `recover_collective_step`, never resubmit the commit. Each authenticated
rank may reopen only its own exact committed state. The original durable
generation fence also invalidates old network admission; the trusted application
must enroll and deploy the next fixed plan with the proper rank identities.
No remote enrollment, ownership transfer, arbitrary URI, or automatic retry
is provided.

This is a single application-host reference with its own private durable disk,
not HA or distributed SQLite, and it is not a public Pangrova endpoint.
Provision certificates and keys independently for the authorized ranks;
use the application's external deployment controls, a bounded volume,
timeouts, credential rotation and host recovery. Transient report buffers
are not durable before the complete CAS; if the service restarts before
commit, the application must reconcile the original pending plan and arrange
new reports, not infer a committed step. Local loopback mTLS, separate CPU
processes, actual dropped commit acknowledgement and durable owner restart are
component evidence only; physical multi-host and GPU/DDP deployment remain
separate acceptance requirements.

This SDK contract supplies no external durable store, no collective model
synchronization and no Pangrova-owned training-progress authority. The existing
local checkpoint on SQLite is still expressly single-process.

Ray Data:

```python
from pangrova_ray import RayReadPlan, read_dataset

# expected_schema is the application's independently known exact Arrow schema.
plan = RayReadPlan(selection, factory, expected_schema, logical_shards=32)
dataset = read_dataset(plan, concurrency=4)
```

The exact ordered result adds an int64 `__pangrova_ordinal`; ordinary
SNAPSHOT/PHYSICAL output does not manufacture ordinals. The existing optional
Ray Train acceptance uses an independently frozen small Float32 fixture,
two CPU/GPU ranks with one Train-owned sharding layer, exact source values
and global ordinal coverage, and a per-step independent global-batch
optimizer oracle. The installed-wheel lane additionally qualifies the pinned
official CPU Torch 2.5.1 and Ray Train 2.60.1 on the original TLS/Flight
fixture; multi-host and GPU remain separate deployment gates. Set Ray's separate
object-store, task and framework memory budgets. Read retries are allowed;
neither read task success nor a delivered block is an output commit.

Daft:

```python
from pangrova_daft import read_dataset

frame = read_dataset(selection, factory, expected_schema, partitions=4)
```

Only a nonempty optimizer-selected subset of authorized columns is supported
in original source-field order. An ordered range can narrow its projection;
a snapshot retains the original read contract and projects locally.
Qualified physical members use `discover_physical_sources` one bounded original
member page at a time. They retain the exact authorized source schema, project
locally, and require the member to exhaust within budget. Metadata continuation
and successful Daft execution are not durable application acknowledgments.
Native Daft residual predicates retain the original authorized predicate
columns in each scan input, even when the final projection omits them. Daft's
pinned native Python scan evaluator applies those predicates before final
projection; this is not Pangrova SQL predicate pushdown. Low-level tasks yield
native residual inputs, not completed filtered results. A positive native LIMIT preserves the original bounded source roster; Daft applies each local scan prefix after residual filtering and retains its separate global limit. Zero opens no source, and a read prefix never acknowledges application work. Unknown predicate
columns, partition filters, invalid limits, aggregation and zero-column requests fail
rather than silently discarding a required operation. Unsupported Arrow schema
conversion fails rather than silently coercing types.

The official Daft 0.7.26 optional distributed runner declares Ray versions
below 2.60. The existing wheel qualification keeps this separate from the
standalone Ray adapter's 2.60.1 pin: install official
`daft[ray]==0.7.26` and `ray[data,client]==2.59.0` only in the Daft runner
environment. The two Pangrova adapter distributions never depend on each
other. Run the native optimizer and local Ray-backed fixture separately;
for an approved existing multi-host cluster use the opt-in
`pangrova-client/pangrova-daft/acceptance/daft_runtime.py` fixture command
with `--runner ray --address <approved-cluster>`. The trusted installed
fixture exports `build()` with an exact bounded materialized selection,
named worker-local factory, independent expected Arrow table and unique
original INT64 ID column. This is not a driver-wide corpus materialization,
credential transport or proof of a multi-host deployment.

The actual pinned Daft conversion fixture qualifies exact nullable bool,
int8/uint8/int16/int32/int64, float32/float64 (including bitwise special
floating values), large_binary, fixed-size binary, large_string and
large_list of int32. Its exact empty-schema preflight rejects the tested
binary, string, list with 32-bit offsets, and Pangrova vector field
metadata. This is an observed finite conversion matrix, not a blanket
Arrow type guarantee. Large-offset representations qualify only when
the original authorized schema is itself exact; the adapter never casts
an incompatible original type to make the check pass.

The installed Ray 2.60.1 qualification also reads the original variable
tensor snapshot with binary payload and int32 list shape: big-endian int16
and float32, original null and zero-size rows, and exact NaN payload,
negative zero and infinity bytes. The local PyTorch adapter reconstructs
the same values and metadata. Changed published byte order is refused
before a new read. The pinned Daft 0.7.26 preflight rejects this exact
binary/list Arrow schema before opening any source scope; it is **not**
qualified for that physical representation. Use the original SDK or the
Ray/PyTorch path for those tested layouts. Do not silently widen offsets
or coerce nested types to make the Daft gate pass.

The shared narrow cross-framework fixture freezes the same ordered dataset
identity, two Paimon/Lance source snapshots and the six BIGINT rows above
2^53. Each adapter reads two original stable logical shards through exact
TLS/Flight with an independent expected value and ordinal oracle, rather
than comparing one implementation to another. A shared canonical Arrow-IPC
digest helper (`tests/ecosystem_arrow_oracle.py`) normalizes batch framing and
schema metadata for the local PyTorch, Ray and Daft fixtures. The named
`ecosystem_fault_worker.fault_client` worker-local `Client` subclass fixture
injects authorization revocation, mid-Flight failure, truncated Flight batch
and lost read-close/completion acknowledgement through the real SDK reader/input paths;
tests verify no fake success, no automatic retry and exact cursor-based
recovery. These are local loopback fixture results, not real distributed
runner, revision or provider failures. Ray and Daft additionally exercise
their actual pinned local distributed runners when installed. This narrow
exact data parity does not stand in for the full typed, failure and multi-host
matrix.

## Application confirmation and output publication

Use the original `DatasetRangeCheckpoint` or qualified physical member
checkpoint from the exact selection. The core application reference
`ApplicationCheckpoint` binds generation, input identity, shard, epoch, cursor,
and idempotence key. An application-owned transaction must commit the
result and the confirmed cursor together. The local SQLite reference
`LocalCheckpointStore` demonstrates compare-and-swap fencing and output
rollback; it is not a distributed transaction coordinator.

The CPU PyTorch reference can save and verify actual model/optimizer and
Torch RNG payloads in the same local application transaction. It intentionally
rejects multi-rank global commit and CUDA claims. A distributed application
must atomically publish all relevant model, optimizer, RNG and shard states
using its own durable authority. A prefetched batch, Flight EOF, candidate
cursor, and framework task completion do not acknowledge consumption.

For known successful FILE writes, `verify_acknowledged_stage_artifact` reopens
the original immutable version with fresh authority and verifies an independent
content digest within a bounded read budget. `StageOutputIntent` binds the
application input/transform and exact artifact roster. Persist the entire intent
atomically before its first submission using the caller-owned attempt marker.
`submit_or_observe_stage_output` then uses only the original Stage API;
`require_published_stage_output` checks all original per-source receipts.
The application still owns the cursor commit. The existing local
`LocalCheckpointStore` can reserve the exact intent in its same checkpoint
row before the first POST, then use `submit_stage_output` and
`confirm_stage_output` to reconcile exact original receipts and atomically
commit the caller's receipt and cursor. Reopening a saved pending intent
is GET-only, including a crash before POST where recovery has no known result.
Takeover preserves the pending original and fences local confirmation; it
does not cancel an already admitted or in-flight external request. Drain
old applications before handing over if immediate dispatch isolation is
required. This reference SQLite schema upgrade retains historical checkpoint
wire and must not run concurrently with retired application binaries.
It is not a distributed commit protocol.

For receipt-only framework batches, the optional
`pangrova_ray.output.submit_preverified_stage_output` and
`pangrova_daft.output.submit_preverified_stage_output` use
`StageReceiptRoster.from_intent(intent).arrow_table()` as the expected
bounded descriptor schema. Each receipt uses an ordinal and four signed
INT64 digest words. Tasks validate missing, repeated or changed exact
receipt identities with bounded coverage masks. Tasks carry neither
FILE write authority nor the driver's Stage client or local application
checkpoint. After exact framework completion, the caller's existing
`LocalCheckpointStore.submit_stage_output` handles the original Stage
submission or GET-only recovery. Confirm the application's cursor
separately through the original published receipt reconciliation.

A separate bounded, application-driver-owned path can prepare one ordinary
octet-stream artifact using the same local owner before the first FILE
write. It requires a caller-owned dedicated Stage output namespace and
the same original authenticated Client for `FileClient` and `StageClient`.

```python
from pangrova.integrations import FileOutputIntent, FileOutputRosterIntent

# candidate is the exact application-confirmed draft; payload is immutable bytes.
intent = FileOutputIntent.for_payload(
    candidate, transform_sha256, stage_id, destination_table_id,
    authorized_stage_space, "dedicated-application-output", payload,
)
roster = FileOutputRosterIntent((intent,))
stage_intent, status = store.submit_file_outputs(
    previous, files, stage, roster, {intent.location.path: payload},
)
# Confirm only after exact original terminal Stage receipt reconciliation.
```

Single and multiple bounded FILE outputs use one application-owned roster
state machine. Each filename is bound to the exact application output key
and content SHA-256; each immutable member is marked entered in the
original checkpoint before its only PUT. A saved actual ACK can be read
and verified, but an entered member without a saved ACK remains UNKNOWN.
Drain old processes before handoff; a replacement must not launch an
unresolved FILE write or first Stage publication. The original PUT is
**not** a conditional create: the dedicated exclusive output namespace
is the caller's responsibility. This is not a distributed exactly-once or
provider authorship proof. For already verified Stage outputs the original
Ray/Daft driver uses the shared `StageOutputAuthority` without handing the
authority to framework Workers.

Confirm a Stage output using `StageOutputConfirmationAuthority` and
`confirm_stage_output_with_authority(authority, previous, stage, intent)`.
The shared helper checks the exact pending intent and every original
published source receipt through `require_published_stage_output` before
calling `commit_verified_stage_output(previous, candidate, intent, status)`
exactly once on the original application owner. That hook atomically records
the application receipt and cursor under the same current owner and pending
intent; return only the exact durable candidate. An unknown commit result
requires independent lookup of the original application receipt, never
resubmission. `LocalCheckpointStore.confirm_stage_output` uses this same
helper with its existing transaction-bound callback. No adapter creates an
additional Pangrova service, production state store or provider authority.

For a bounded FILE output, construct `FileOutputRosterIntent(tuple(file_intents))`
from 1–64 distinct exact `FileOutputIntent` objects (64 MiB total, one
current candidate, transform, Stage and destination). Pass a path-to-immutable-bytes
mapping to `LocalCheckpointStore.submit_file_outputs(previous, files, stage, roster, payloads)`.
The same checkpoint CAS stores the frozen roster and its exact acknowledged
prefix; each next member is durably marked entered before its sole PUT.
If a member's ACK is not saved, the full roster is UNKNOWN; neither that
PUT nor later members can be retried or dispatched. The current owner can
resume the exact attempt returned by `pending_file_roster_output(previous)`
using only original unentered payloads,
or pass `None` once all ACKs are saved. All originals are conditionally
reopened and digest-checked before a single existing Stage v1 submission.
Once transitioned to v1, recover only with `pending_stage_output` and
`submit_stage_output` on the original GET-only path; do not rerun
`submit_file_outputs`. Confirm through the same original Stage receipt and application CAS.
An external application uses `FileRosterOutputAuthority` and
`submit_file_roster_with_authority(authority, previous, files, stage, roster, payloads)`.
Implement the original exact `claim_file_roster_next`, `pending_file_roster_output`,
`record_file_roster_ack` and `transition_file_roster_to_stage` transactions.
Only available relative paths, not payload bytes, enter the claim CAS;
actual bytes stay with the authenticated driver. The Local reference uses
the same driver. The bounded driver does not provide framework-worker
writing, distributed CAS, exactly-once or provider authorship. No second
server authority is introduced. Applications upgrading from the retired
single-PUT V2 authority must implement the canonical roster interface;
there is no second V2 dispatch API. Stop old application writers before
migration. An existing exact V2 attempt in the current checkpoint schema
can be converted explicitly under its original unchanged owner with
`LocalCheckpointStore.migrate_file_output_v2(previous)`. This performs
one local CAS and no provider request: a missing ACK becomes a permanently
entered member; an actual saved ACK becomes the complete singleton roster.
Then use only the ordinary roster resume or Stage GET-only route. No
old checkpoint table schema upgrade is performed.

The same bounded driver can explicitly use the original FILE multipart owner
with `submit_multipart_file_output(previous, files, stage, intent, payload)`
and the same exact `FileOutputIntent` (nonempty immutable bytes, at most
64 MiB). The original application CAS saves the concrete begin/session,
part admission receipts, completion evidence and actual ACK; the original
opaque upload token must remain private caller-owned state. Use
`pending_multipart_file_output` to resume only a known active original
session with its exact unentered payload, or pass `None` once the actual
completion ACK is durably saved. Only a definite original pre-I/O admission
refusal can resume; unknown begin, part, completion or missing saved ACK
permanently fails closed. Every completed value is conditionally reopened
and fully digest-checked before the same Stage v1 request. After that
transition, recover via the original `pending_stage_output` and
`submit_stage_output` GET-only flow. An external application uses
`MultipartFileOutputAuthority` and `submit_multipart_file_output_with_authority`.
Its original owner implements `reserve_multipart_file_output`,
`pending_multipart_file_output`, `replace_multipart_file_attempt` and
`transition_file_output_to_stage`; reuse `require_multipart_attempt_transition`
for the exact session/receipt transition and persist it before dispatch.
The Local reference uses the same bounded driver. Neither adapter provides
a production cross-host CAS or actual provider qualification; unknown provider
replay and arbitrary streaming are unsupported.

These are adapters for already verified ordinary Stage output receipts,
not framework payload writers. They do not infer FILE write success,
automatically upload/model-transform payloads, establish independent
Dataset lineage or implement a distributed exactly-once sink.

Existing Stage import status can be recovered through authorized GET and
the same saved request identity, never by blindly repeating a write. This
does not by itself establish exactly-once framework output: immutable input
and transform identity, uncertain FILE outcome, and original derived
Dataset publication/approval receipts must be verifiably joined.

For an already supported ordinary single-source non-paged external-media
derivation, the original `examples/python/multimodal_derivation_plan.py`
helper `publish_stage_verified_outputs` joins a saved exact physical input
shard, a verified recipe and complete original Stage publication receipts
to the original authorized Dataset SQL publication. It reads back the
published schema, media roster, complete bounded protected output bytes,
and current media root before reporting the known-positive result.
It does not independently grant lineage or approval, admit private/paged
or managed derived inputs, recover an ambiguous Dataset SQL publication,
or advance an application cursor. For one known-success application attempt,
`publish_stage_verified_outputs_and_confirm` additionally requires the
existing saved Stage intent and original application checkpoint owner,
then uses the existing Stage receipt recheck and local compare-and-swap
transaction to persist the observed derived manifest/root with the
application output receipt. Failed verification, ambiguous SQL response,
fenced ownership or a failing callback cannot advance the cursor. A local
rollback does not undo an admitted external Dataset publication; the
helper does not recover an unknown SQL result, and the caller must not
blindly repeat the operation. This same-row local reference is not a
distributed exactly-once or atomic authorization protocol. The checkpoint
control table has one transactional owner; its schema and primary-key
identity are validated, and application triggers on that table are not
supported. Ordinary application-owned tables may still have their own
triggers and participate in the same transaction.

## Storage acceleration and production admission

See [original authorization and exact range qualification](../../architecture/storage-acceleration-qualification.md).
JuiceFS and Alluxio are optional byte-replica acceleration below the original
authorization owner, never S3/OSS or catalog replacements. A local private
POSIX reference backend proves the cache mechanism and current authorization
checks; it is not a qualified remote cache deployment. External accelerators
remain disabled pending exact version/range, fresh authority, corruption,
revocation, eviction and failure qualification.

Formal production acceptance separately requires the original supported
Iceberg/Paimon/Lance by S3/OSS exact read matrix, independent workers and
framework deployments, cold/warm matched-baseline throughput and P50/P95/P99
latency, CPU/RSS/copies/network and fault/cleanup evidence. Required scale
tiers are 1 TB / 1M samples / 8 concurrency, 10 TB / 10M / 32, and
100 TB / 100M / 128, followed by separately admitted PB and 24h/72h/7-day
stability, rolling upgrade, rollback, and revocation tests. A small local
fixture or installed-wheel success is not evidence of these tiers.
