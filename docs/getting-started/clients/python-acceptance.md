---
title: "Live Python SDK acceptance"
description: "Qualify an installed Python wheel against a same-revision distributed deployment"
---

# Live Python SDK acceptance

This is the opt-in P1 acceptance procedure, separate from the Python SDK and
Dataset range contract-fixture tests in the source repository. It requires a real
Pangrova Coordinator, at least two independent Worker processes, native
execution, durable Training Dataset lifecycle storage and the prerequisites
for [durable SQL sessions](../../sql-reference/session.md) (PostgreSQL metadata,
authenticated tenancy, signed query peers and persistent admission ownership).
It does not create or start infrastructure or substitute a loopback Flight server for Pangrova.

## Prepare a dedicated acceptance deployment

Use a committed, clean checkout and deploy the role artifacts and Native
runtime from that exact revision using the documented deployment procedure.
Use an isolated catalog/schema and authorized test principal, never production
user data. Configure the published Flight endpoints so they are reachable
from the acceptance process and verify transport certificates. Worker IDs
alone do not establish process isolation.

Record the independently verified deployed image digest, exact source revision,
Coordinator origin and actual distinct Worker process endpoints in a local
JSON file, for example:

```json
{
  "gitRevision": "<full git commit SHA>",
  "imageDigest": "sha256:<64 lowercase hexadecimal digits>",
  "coordinator": "https://coordinator.example.com:8080",
  "workers": [
    {"id": "<actual worker 1 ID>", "endpoint": "<actual worker 1 endpoint>"},
    {"id": "<actual worker 2 ID>", "endpoint": "<actual worker 2 endpoint>"}
  ]
}
```

Replace all placeholders with actual deployment evidence. The script checks
the revision and origin against the checkout/configuration, validates distinct
Worker IDs/endpoints (two to 256 declared roles) and checks executed
source-query task attempts against those Worker IDs. The evidence file is operator-provided provenance; the script
does not independently prove that containers occupy different hosts, nor
require that this tiny source query executes on both Workers.

Provision a fresh Iceberg source table in the dedicated catalog/schema. Use
the following exact nine-row fixture (replace the fully qualified name):

```sql
CREATE TABLE acceptance_catalog.acceptance_schema.sdk_source (id BIGINT, label VARCHAR);
INSERT INTO acceptance_catalog.acceptance_schema.sdk_source VALUES
  (1, 'label-1'), (2, 'label-2'), (3, 'label-3'),
  (4, 'label-4'), (5, 'label-5'), (6, 'label-6'),
  (7, 'label-7'), (8, 'label-8'), (9, 'label-9');
SHOW SNAPSHOTS FROM acceptance_catalog.acceptance_schema.sdk_source;
```

Record the decimal snapshot ID of the successful insert. Do not change or
remove the source during the test. The test validates source rows and checks
the supplied opaque token is present in the actual snapshot metadata.

Prepare a local SQL file containing one authorized, bounded read-only test
query on dedicated fixture data that stays active long enough for an immediate
cancel request. Size it according to the deployment's resource limits; do not
generate artificial unbounded loads. If the query finishes before cancel, the
acceptance test fails rather than counting a no-op as evidence of cancellation.

## Run

Using trusted local credential configuration, export `PANGROVA_URL` and either
`PANGROVA_TOKEN` or both `PANGROVA_USERNAME` and `PANGROVA_PASSWORD`. Configure
`PANGROVA_REST_CA`, `PANGROVA_FLIGHT_CA` and (for mTLS) paired
`PANGROVA_FLIGHT_CERT`/`PANGROVA_FLIGHT_KEY` paths as needed. An explicitly
authorized plaintext development deployment requires
`PANGROVA_ALLOW_INSECURE=1`; production TLS must remain enabled. The harness
does not persist credentials or print route tickets. The default query
observation timeout is 180 seconds, configurable with
`PANGROVA_QUERY_TIMEOUT`. Retention defaults to 24 hours.

From the clean repository root:

```bash
./pangrova-client/pangrova-client-python/acceptance/run.sh \
  --catalog acceptance_catalog --schema acceptance_schema \
  --source-table sdk_source --snapshot-token '<actual snapshot ID>' \
  --cancel-query-file /path/to/authorized-read-query.sql \
  --deployment-evidence /path/to/deployment-evidence.json
```

The launcher builds a wheel, creates an isolated virtual environment, installs
the wheel's declared Arrow dependencies, verifies dependency consistency
and uses Python isolated mode to prevent importing a source-tree SDK instead of
the installed package. Use an approved package mirror or pre-provisioned wheel
directory if the acceptance host has no public package access. It requires the
same revision on the server and client; an unavailable cluster, missing
prerequisite, protocol exception or failed assertion returns nonzero.

The driver uses the actual authenticated SQL and Flight entry points to verify:

- Typed SQL values, acceptance receipt resume, Arrow EOF, successful terminal
  state and physical drain.
- Catalog/schema/table/column discovery and actual Native task attempt telemetry.
- Durable selected SQL session: revision-zero receipt, accepted SET assignment
  through real Flight, exact persisted defaults used by a Native table read,
  logical session close and retrieval of the immutable accepted receipt.
- Active query cancellation and eventual physically drained CANCELLED status.
- Asynchronous Training Dataset publication through SQL and independently
  authorized manifest and range reads; exact row count, row order and projection.
- A second immutable published version with a different row subset, without
  changing or losing the first version. Each published version reports the exact
  enrolled Iceberg source version via the installed SDK.
- Caller-owned `DatasetRangeCheckpoint` serialization and restore across
  independently authenticated bounded ranges, with exact order as well as
  duplicate-free coverage; completed progress is local.
- A third logical retained snapshot read, ordinary query terminal success,
  retirement and rejection of further snapshot reads; no ordinal guarantee.
- Retirement of the two materialized versions and rejection of further range reads.

Only `LIVE P1 ACCEPTANCE PASSED` with a successful process exit constitutes
a pass of this nine-row lifecycle harness; dependency installation or local
contract fixtures alone do not. The following distinct scale and external
consumer gate is additionally required for high-volume P1 consumption.

## Local external PyTorch rank and restart contract

The standard SDK contract gate is intentionally run without PyTorch and
requires zero skipped tests. Framework-specific qualification is a separate
explicit gate with real PyTorch, installed alongside the exact SDK wheel.
Provide a trusted offline wheelhouse containing the chosen official PyTorch
distribution and all of its dependencies, then select its exact version:

```bash
export PANGROVA_ACCEPTANCE_TORCH_WHEELHOUSE=/approved/pytorch-wheelhouse
export PANGROVA_ACCEPTANCE_TORCH_VERSION='<exact approved version>'
bash pangrova-client/pangrova-client-python/acceptance/run.sh --torch-rank-contract
```

This command builds and installs the current committed SDK wheel as usual.
It runs the actual `torch.distributed.run` launcher, two ranks with two
spawned DataLoader workers per rank, a real local Arrow Flight/HTTP fixture,
and an exact immutable Dataset with disjoint ordinal ranges. It verifies
each rank's application-confirmed checkpoint in the original per-rank
SQLite CAS and requires that a completed restart opens no additional Flight
query. It also runs the local rank assignment, exact explicit range,
old-state rejection, owner fencing and restart regressions against that
same installed wheel. It fails when PyTorch is absent
or the test fails; there are no optional skips in the selected qualification.
No external Coordinator or deployment credentials are required for this
local fixture. Success is component-level framework integration evidence,
not independent production deployment or high-volume acceptance.

## High-volume Arrow and external PyTorch consumer

The same launcher has an explicit `--consumer` mode. It requires the operator
to provision a **dedicated** Iceberg source with the following schema and
independently generated deterministic rows. It does not allocate infrastructure,
create/export a large Dataset, generate artificial load, change source data or
run model training.

```sql
CREATE TABLE acceptance_catalog.acceptance_schema.consumer_source
  (id BIGINT, feature BIGINT, payload VARCHAR);
```

For the example acceptance run, independently populate exactly 1,000,000 rows
with ID 0 through 999,999, `feature = id % 4096` and `payload` containing exactly
1,024 ASCII `p` characters. Record the exact resulting Iceberg snapshot ID
with `SHOW SNAPSHOTS FROM acceptance_catalog.acceptance_schema.consumer_source`.
Use your established fixture ingestion path, and do not mutate or expire that
snapshot during acceptance. The required input bounds are 1,000,000 to
16,777,216 rows, 1 to 4,096 payload bytes each and at least 512 MiB total logical
payload. They are fixture requirements, not production SLOs.

Explicitly create and publish a **MATERIALIZED** Dataset with the same retained
source and `SELECT id, feature, payload FROM ... WHERE id >= 0 AND id < 1000000`.
Use the existing [Dataset SQL](../../sql-reference/versioning.md#dataset-versions)
definition, the recorded snapshot token, exact declared `BIGINT, BIGINT,
VARCHAR` schema and a future retention deadline appropriate for the run.
The operator must wait until the exact version reaches PUBLISHED independently;
the consumer gate only reads it. Neither the source nor the Dataset's published
artifact order is inferred from a mutable latest name.

For actual external PyTorch consumption, supply an operator-approved local
wheelhouse containing the exact PyTorch build and dependencies appropriate for
this Linux host. The launcher installs PyTorch only from that wheelhouse, into
its isolated installed-SDK environment:

```bash
export PANGROVA_ACCEPTANCE_TORCH_WHEELHOUSE=/approved/pytorch-wheelhouse
export PANGROVA_ACCEPTANCE_TORCH_VERSION='<exact approved version>'
export PANGROVA_QUERY_TIMEOUT=1800  # choose a deadline for the admitted workload

./pangrova-client/pangrova-client-python/acceptance/run.sh --consumer \
  --catalog acceptance_catalog --schema acceptance_schema \
  --source-table consumer_source --snapshot-token '<recorded snapshot>' \
  --dataset-name consumer_dataset --dataset-version 1 \
  --rows 1000000 --payload-bytes 1024 \
  --rss-limit-mib '<approved main process limit>' \
  --child-rss-limit-mib '<approved per-child limit>' \
  --torch-workers 2 \
  --deployment-evidence /path/to/deployment-evidence.json \
  --metrics /path/to/new-consumer-evidence.json
```

Supply real positive integer memory limits based on the host, installed runtime
and workload. The default maximum client batch is 65,536 rows and 64 MiB of
retained Arrow buffers; tighten with `--max-batch-rows` and
`--max-batch-bytes` only when the deployed result protocol supports them.
The gate checks the actual bounds instead of clamping or materializing the
result in client memory.

The consumer reads the exact pinned source using public SQL/Flight, validates
all rows in explicit ID order against the independently known formula, observes
successful terminal status and physical drain, and checks the actual Native
Worker task IDs. It then reads the complete materialized Dataset through
public bounded ranges, serializes and restores the original
`DatasetRangeCheckpoint`, validates every ID, feature and payload exactly once
and records per-range numeric projection digests in the published ordinal
order (which is not assumed to be source ID order). The bitmap for duplicate
detection is bounded to 2 MiB; only one Arrow batch is converted at a time.

The final phase uses the documented external
`examples/python/pytorch_arrow.py` Dataset range loader with two to eight
explicit disjoint ranges, independent spawned DataLoader workers, one-batch
prefetch and exact BIGINT tensors. Every returned interval must advance its
own range, and its numeric projection digest must equal the prior Arrow
observation for that range. Worker interleaving does not establish global
delivery order. No training, model or framework scheduler is embedded in
Pangrova.

The fresh evidence file includes the exact revision, installed wheel SHA-256,
actual library versions, row and logical byte counts, batches, maximum retained
batch bytes/rows, elapsed time and verified digests. Linux process RSS high-water
measurements include native allocations and runtime imports. The largest
terminated child RSS is not simultaneous aggregate process-tree memory; it
and the parent are checked against the explicit limits. Throughput here
includes validation time and logical data bytes, not object-store/network
physical bytes or an industry performance comparison. Independently observe
cluster resource usage through the production acceptance campaign.

A missing prerequisite, wrong source/schema, duplicate/missing row, wrong
ordinal, incomplete terminal result or exceeded bound fails the run. Only exit
0 with `LIVE ARROW AND PYTORCH CONSUMER ACCEPTANCE PASSED` and its evidence
file qualifies this exact external consumer run. Use `--arrow-only` to run
an explicitly partial gate without PyTorch; its different success banner and
evidence scope do not qualify the external framework. The gate does not claim
Lance/Paimon, independent-cloud, multi-host placement or physical Dataset
pin/drain qualification.

## Cleanup and limitations

The driver logs a uniquely generated Training Dataset name before creating it.
On success it retires only those three generated versions. If any phase fails,
record the failing phase, inspect the logged name with
`DESCRIBE TRAINING DATASET <name> VERSION <version>`, and retire the versions
that were actually created. A failure must not be hidden by cleanup retries.

Retirement denies new reads but does not prove physical release, object
deletion, or pin cleanup. Do not drop the source table or remove export objects
until the deployment has verified retention expiry, physical read drain and
pin release. Cross-host placement, provider object lifecycle, representative
data scale, recovery, upgrade/rollback and GC qualification remain separate
P0/P1 production gates.

## Independent large FILE acceptance

The SDK FILE range checkpoint and seekable adapter have local actual file-backed
TLS range evidence at offsets greater than 100 GiB. These are **not** full
100 GiB transfers or real S3/OSS evidence.

### Full client read without a large local copy

The same installed-wheel launcher has a read-only `--large-file` mode. It
requires an operator-provisioned dedicated current Stage/Volume FILE with an
independently known SHA-256 and length of at least 100 GiB. Retain the exact
canonical `FileVersion` JSON originally obtained from the public FILE client
(or the CLI `stat` operation). The launcher does not stat a new version,
create an object, generate a load fixture, upload, or write a large local
copy. Run only against an approved acceptance deployment and object.

```bash
./pangrova-client/pangrova-client-python/acceptance/run.sh --large-file \
  --version-receipt /private/fixture-version.json \
  --expected-sha256 '<independently known lowercase SHA-256>' \
  --max-bytes 107374182400 \
  --worker-origin https://worker.example.test:8443 \
  --window-bytes 67108864 --chunk-bytes 1048576 \
  --rss-limit-mib '<approved positive consumer limit>' \
  --timeout-seconds '<approved whole scan deadline>' \
  --request-timeout-seconds 30 \
  --deployment-evidence /path/to/deployment-evidence.json \
  --metrics /path/to/new-file-evidence.json
```

Use the same authenticated HTTPS Coordinator, independent Worker CA
(`PANGROVA_FILE_CA`) and reachable Worker origins as the FILE SDK. The
`--max-bytes` value is an explicit operator-approved upper bound; the example
is exactly 100 GiB, and must be increased for a larger admitted fixture. The
file-only driver installs the base wheel, not PyArrow or PyTorch.

The driver reauthorizes each conditional range of the original observed
version, incrementally hashes every received byte, confirms contiguous
checkpoint progress after the full window, validates the first checkpoint
codec round trip, and fails on incomplete windows, changed versions,
unexpected bytes, digest mismatch or resource bound. It reports actual
client-delivered bytes, successful windows, maximum chunk/window, elapsed
time, process RSS high-water and the exact canonical version receipt digest.
The whole-scan budget is checked between chunks/windows; each active network
request also has its explicit timeout. The client does not preempt an already
blocking OS/network call.

Only exit 0 with `LIVE FULL FILE CLIENT CONSUMPTION PASSED` and the complete
new evidence file qualifies this read-only client run. Provider physical
bytes and network bytes are deliberately null because the SDK cannot
independently measure those counters. Correlate the evidence's exact version
receipt digest and UTC interval with actual provider/Worker telemetry; do
not infer physical reads from client logical bytes. A single process's RSS
is not cluster RSS. This gate does not prove restart recovery, physical
retention/GC, provider placement or industry performance.

### Independently qualify restart and physical provider behavior

For release qualification, provision
a dedicated actual provider object with independently known immutable version,
length of at least 100 GiB and expected SHA-256. Use the public signed FILE
range API with the original `FileRangeCheckpoint` identity, bounded fresh
windows, and an application-owned durable sink/checkpoint. Exit one consumer
process after a confirmed nonempty prefix; a second independently authenticated
process must resume the original version. Require complete byte coverage and
the expected full digest, record actual process RSS and provider/network bytes,
and separately verify a current-version replacement fails instead of continuing
from new content. The external sink and checkpoint must be reconciled by the
application. Repeat only for genuinely enabled provider/file-space cohorts;
conditionally available FILE routes are not qualified simply by a connector's
existence. Do not remove the old object or declare physical GC safe as a
consequence of this client read acceptance.

## External Lance training-data interchange

Applications that use the official Python Lance SDK can consume the existing
`open_dataset_record_batch_reader` directly. Lance is an application-owned
consumer here, not an alternative Pangrova storage connector. Consume the
reader within its context and write to a private application draft. Publish
only after the complete stream succeeds, the output has been independently
reopened at its exact version, and the application has verified its expected
row count, column schema and required lineage. The SDK does not own the
external publication or its training checkpoint.

An explicit local qualification is available from the repository root.
Prepare an isolated Unix Python environment containing the installed
Pangrova wheel from the selected clean checkout, its Arrow extra
(PyArrow 20.x), and the official `pylance==15.0.0` from an approved package
source. No Lance dependency belongs to the Pangrova Python package.

```bash
python -I pangrova-client/pangrova-client-python/acceptance/lance_arrow_contract.py
```

The fixture uses ordinary authenticated loopback TLS REST and Arrow Flight.
It streams 8,193 synthetic 128x128 grayscale frames with episode identifiers,
nullable captions and three-axis values, writes a private Lance dataset,
and independently tests projected scanning, random row access, appending
to a new version and retention of the previous version. It generates
roughly 130 MiB of temporary local output and no real corpus or cloud data.
A terminal failure must never hand off the private draft.

The qualification also exposes an upstream shape limitation: official Lance
15 reopens a fixed-size list whose required child was named `axis` as a
nullable child named `item`. Flight supplied the original schema unchanged.
Applications requiring exact field constraints and metadata must compare the
reopened schema with the original and reject such a result, or use an exact
Arrow IPC stream instead. Do not silently infer that every Arrow schema has a
lossless Lance interchange representation.

The optional script fails if it cannot run all three cases against the
specified SDK, and reports Arrow payload bytes, largest incoming batch and
combined local process RSS. Those counters are not provider/network telemetry
or separate consumer memory measurements, nor is this a deployed Native
Worker, model-training framework, or end-to-end production acceptance run.
