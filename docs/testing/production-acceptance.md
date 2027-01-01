---
title: "Production acceptance campaigns"
description: "Observe isolated deployments and retain exact topology and workload evidence"
---

# Production acceptance campaigns

This is an operator-driven qualification entry point, complementary to
[the TPC benchmark methodology](tpc-benchmark-methodology.md). It does not
provision clusters, stop containers, delete Pods, deploy upgrades, publish artifacts
or declare production readiness. It fails closed on incomplete observed evidence.
Local unit tests are not live acceptance evidence.

## Inputs and ownership

Use an approved disposable deployment, dedicated machines, the actual packaged
runtime and a separately verified generated dataset, catalog binding, independent
Spark/Trino result reference and external snapshot-verifier manifest from the TPC
runbook. Use an authenticated TLS route to each Coordinator; the TPC environment
contains only token environment-variable names. Keep the plan, credentials and
raw evidence outside the checkout.

Create a version-1 plan (see the
[example plan](https://github.com/pangrova-io/pangrova/blob/50cf8369dac150df3ab8854aee54213847f2775c/pangrova-testing/pangrova-testing-benchmark/examples/production-acceptance-plan.json)).
Replace every placeholder, including immutable image identities and exact 40-digit
source revisions, with the actual pinned release receipt and run inventory.
Thresholds in the example are illustrative inputs, not calibrated release SLOs.
Inputs are relative to the plan file unless absolute. Pin the packaged CLI digest
in the TPC environment; the observer copies the canonical CLI JAR from the
observed deployment and verifies that digest before creating its persistent client.
The TPC environment's worker host inventory must match the observed hosts; use one
worker per separately observed host for the present multi-host contract.

From the benchmark directory:

```bash
python3 scripts/run_production_acceptance.py \
  --plan /absolute/path/acceptance-plan.json \
  --confirm-disposable exact-disposable-deployment-id \
  --output-dir /absolute/path/new-evidence-directory
```

The output path must not exist. Use explicit non-default Docker contexts and
the exact expected daemon ID on each role. Set the Compose project name to
the deployment ID and give each role its exact service name. The observer checks
the full container identity, health, running process, OCI source-revision label,
image ID, published role port, restart/OOM status, CPU/memory limits and host
capacity. Docker contexts that resolve to a single daemon are not multiple hosts.
Independently attest physical hardware, not merely Docker daemon identities.

For Kubernetes use `platform: kubernetes` and replace each node's Docker
`daemonId` and `service` with the following fields:

- `namespace`, `namespaceUid`, `pod`, `container`, `nodeUid`.
- `sourceRevision`: separately verified binding of the actual platform image
  digest to the exact release source revision.

The namespace must bear the existing ownership label
`pangrova.io/acceptance-deployment=<deploymentId>`. The target Pods need
`component=coordinator` or `component=worker`, immutable digest-pinned
container image specifications, explicit enforced CPU and memory limits and
ready containers. Each role must report its actual runtime image digest, Pod UID,
container identity and the approved Kubernetes node UID; worker machine identities
must differ across hosts. Kubernetes Metrics API is required for `kubectl top`.
This is read-only inspection and canonical CLI copying; configure least-privilege
access for the exact namespace and read-only node/metrics inventory. A node UID
and machine ID do not establish separate physical hardware, and a declared
image-to-source binding must be independently validated.

## Campaigns

- **sustain:** Run the complete typed workload using concurrent persistent
  clients for the prescribed duration. Require at least 1,000 successful samples
  per template, zero failed templates, per-template p95 and p99, aggregate
  throughput and client-stream continuity/coverage. Every template is fully
  consumed and compared to the independent reference. Wall-clock duration
  includes completed in-flight templates, and per-template latency measures the
  enclosing persistent-client operation including result validation.
- **soak:** Same gates, with a minimum requested continuous duration of 72 hours.
  Resource sampling must cover the window without exceeding allowed gap or
  limits. No unexpected identity changes, OOMs or restarts qualify.
- **coordinator-failover / worker-failover:** The operator performs the separately
  authorized game-day fault after the observer reports the baseline. Set
  `faultTarget`, `recoveryCoordinator`, `recoveryTemplate` (one workload
  template), and `transitionTimeoutSeconds`, `pollSeconds`,
  `maxRecoverySeconds` (at most 30 seconds for Coordinator, 60 for Worker).
  Observe the exact target transition from running to absent/stopped and then
  restored with a different process identity. The observer's recovery interval
  conservatively begins at the prior running observation. A complete typed
  result is required, not merely HTTP or process health. Coordinator failover
  additionally requires `leaseObserver: {serviceEnv, database, schema}` (read-only
  PostgreSQL service in the named environment variable) and the exact
  `coordinatorId` for each Coordinator, then an authoritative leader epoch
  increment and verification after the consumed recovery probe. These campaigns
  require an explicitly surviving Coordinator and independently accepted
  post-recovery full workload evidence. No automatic fault injection.
- **upgrade-rollback:** Supply exact `baseline`, `upgraded`, and `rollback`
  phases with the same logical role names, changed source and image for upgrade,
  and exactly the original image/source for rollback. The operator performs the
  approved transition separately. Each phase must expose different observed
  process identities from the preceding phase and run a full correct typed
  workload plus resource observations. This checks read compatibility, not write
  rollback compatibility or uninterrupted during-transition availability.

The driver samples role-level CPU and memory fractions against enforced
limits, records topology snapshots, durable JSONL query and resource receipts
and a SQLite sample/identity ledger, checks catalog snapshots before and after,
and writes a scoped `acceptance-result.json`. Failed raw evidence must be retained.
Exit 0 means only `passed-observed-scope`, never unconditional production readiness.
Missing prerequisites, incomplete results, resource/identity drift or an expired
transition stop qualification. The result explicitly retains outstanding independent
physical inventory, SQL tenant isolation, write commit uniqueness and physical
drain, scale efficiency and baseline comparison, external object-store lifecycle,
seven-day shadow/canary, and signed release/sign-off evidence. This entry point
does not replace or lower those release gates.

## Matched multimodal FILE observation

Run `pangrova-client/pangrova-client-python/acceptance/multimodal_file_read_benchmark.py`
once with `--cache-observation initial` and once with `--cache-observation repeated`.
Keep the immutable request roster, build, reader platform, parallelism, placement
and range window the same. Keep each unmodified report separately. The
observation label does not prove that a remote provider cache was cold or warm;
receipts record observed provider/placement labels, a source-unchanged digest
re-observed before and after the measured reads, and cold-fill timing. The local
verified cache provider is available only through loopback `--provider LOCAL
--cache-root` evidence; `JUICEFS` and `ALLUXIO` require separate qualified
backends and must not be claimed from this harness.

Run the paired comparator using the same independently approved manifest and
the p99 thresholds set before either run:

```bash
python3 pangrova-client/pangrova-client-python/acceptance/compare_multimodal_file_benchmarks.py \
  --manifest /private/requests.json --initial /private/initial.json \
  --repeated /private/repeated.json --initial-p99-ns 1000000000 \
  --repeated-p99-ns 500000000 --report /private/new-comparison.json
```

These numeric limits illustrate the format only. The comparator verifies the
original manifest digest, exact range roster and each request count for both
observations; then it recomputes latency distributions and checks the declared
limits. It rejects omitted, substituted, provider/placement/source-unchanged
mismatches or mismatched cohorts without producing a passing report. A result
named `passed-observed-file-cohort` is only paired FILE evidence.

For a matched unaccelerated baseline versus one configured serving provider,
use `--baseline`, `--provider`, `--baseline-p99-ns` and `--provider-p99-ns`
instead of the initial/repeated pair. The comparator requires an explicit
provider `NONE` baseline, one configured non-baseline provider receipt, equal
placement/platform/config/roster/source-unchanged digest, observed cold fill
on an `initial` provider receipt, verified cache misses on a `repeated` one,
and both p99 limits. A result named `passed-observed-baseline-provider-file-cohort`
is still only observed local FILE evidence; real JuiceFS/Alluxio, deployment
topology, separate physical hosts, scale and independent provider telemetry must
be qualified separately. This does not certify SQL/Flight, provider parity,
24/72-hour soak, fault recovery, rollback or production readiness.

## Multi-shard FILE campaign and local recovery

The matched benchmark remains the per-shard verifier. Record each unmodified
manifest/report pair in a private JSONL index (relative paths only) and use
the observed campaign aggregator:

```bash
python3 pangrova-client/pangrova-client-python/acceptance/multimodal_file_campaign.py \
  --index /private/campaign-initial.jsonl --build-reference "$BUILD_SHA" \
  --cache-observation initial --tier initial --report /private/new-campaign.json
```

Observe the original 1 TB / one million / eight-reader, 10 TB / ten million /
32-reader and 100 TB / 100 million / 128-reader targets separately; PB is a
distinct observation. The output is only `observed-file-evidence-only`.
Distinct covered logical bytes and process observations are not attested
physical capacity, distinct physical hosts or synchronized clocks. Compare
cold/repeated cohorts separately and retain original evidence.

The permanent Python contract gate requires the campaign, separate-process
fault recovery and bounded ROS2 range fixture suites; their local TLS
successes are neither production-scale observations nor a production
recovery certificate. The real deployment acceptance driver
`pangrova-client/pangrova-client-python/acceptance/run_multimodal.sh` remains
an independent same-source qualification. It is not automatically called
by this reporting utility or by the synthetic SDK contract suite.

### Predeclare and enforce the scoped logical observation

For a required evidence campaign, the aggregator additionally accepts
`--observation-plan /private/approved-observation.json` and optional
`--ledger /private/new-ledger.sqlite`. The plan is fixed before measurements.
Its ordered manifest roster digest is SHA-256 of the concatenated ASCII
SHA-256 hex digests of the original manifest files, each followed by LF, in
the exact independent JSONL index order. Do not calculate the approval hash
from a substituted post-run cohort. The CLI verifies that exact roster.

The following Python code illustrates preparation of the declaration using an
operator-approved roster digest, timestamp and preapproved thresholds. The
values shown here for latency, request and throughput are examples, not
release SLOs; replace them before executing:

```python
import json
import os
from pathlib import Path

ns = 1_000_000_000
start = int(os.environ["APPROVED_START_WALL_NS"])
plan = {
    "contract": "observed-file-campaign-plan-v1",
    "profile": "24h",
    "tier": "initial",
    "build_reference": os.environ["BUILD_SHA"],
    "cache_observation": "initial",
    "ordered_manifest_sha256": os.environ["APPROVED_ROSTER_SHA256"],
    "window_bytes": 64 * 1024**2,
    "parallelism": 1,
    "client_platform": "Linux-x86_64",
    "start_wall_ns": start,
    "stop_wall_ns": start + (24 * 3600 + 10) * ns,
    "minimum_host_fingerprints": 2,
    "maximum_under_target_ns": 10 * ns,
    "maximum_completion_gap_ns": 10 * ns,
    "maximum_envelope_overhead_ns": 2 * ns,
    "maximum_first_byte_p99_ns": 100_000_000,
    "maximum_completion_p99_ns": ns,
    "maximum_requests_per_sample": 10,
    "minimum_samples_per_second": 10,
    "minimum_mib_per_second": 10,
}
with Path("/private/approved-observation.json").open("x", encoding="utf-8") as out:
    json.dump(plan, out, sort_keys=True)
```

Every shard's actual report must match the separately approved FILE window
size, per-process parallelism and observed client platform exactly. Set these
values to the intended benchmark configuration before running it. Use separate
campaigns for heterogeneous configurations; do not pool their rates or
latencies. These observed labels still do not attest identical physical hardware,
actual cache state or the provider's physical byte counts.

The fixed tier targets are not caller-reducible: 1 TB/1M/8,
10 TB/10M/32, 100 TB/100M/128; decimal byte counts and a minimum number of
independent logical samples are used. For `petabyte`, the minimum byte
target is 1 PB and the plan requires explicit positive
`minimum_distinct_samples` and `minimum_concurrent_readers`.
Profiles are `24h`, `72h` and `7d-window` (604800 seconds). The last is
a duration of observed read evidence, **not** evidence of shadow traffic.
Use a window at least the profile duration plus any declared interruption
allowance; actual measured qualifying interval coverage must still be at
least the full duration. Maximum aggregate under-target duration and
completion-gap limits must be declared and cannot exceed 300 seconds.
The process envelope overhead bound cannot exceed 60 seconds.

The benchmark records actual start and finish offsets of each completed
verified read against its monotonic process clock, with an observed wall
origin. The campaign validates those offsets against receipt elapsed time,
rejects missing timing and out-of-window process observations, and merges
overlapping read intervals within each process so two threads do not count
as two readers. It checks overlapping measured intervals across observed
host fingerprints and the largest gap between sample completions, including
the window boundaries. Wall-clock correspondence between hosts remains
unattested, and a host can forge a different fingerprint or process ID. These
client observations are not trusted independent attestation. Even if this gate passes, it cannot show truly separate physical
hosts, GPU-feed demand, actual backend physical inventory or continuously
calibrated server activity. Independently attest all of these.

The volume checks count only completely verified logical object-version
bytes and a conservative lower bound of distinct logical samples based on
unique sample IDs and exact ranges; they do not measure physical storage
allocation or prove independent corpus membership. Preapprove physical
inventory, immutable corpus membership and actual hardware separately.
The p50/p95/p99 use nearest-rank over recorded sample latency; successful
reads only count after exact-byte verification. Throughput is measured
over the full declared wall window, not a convenient subset.

```bash
python3 pangrova-client/pangrova-client-python/acceptance/multimodal_file_campaign.py \
  --index /private/campaign-initial.jsonl --build-reference "$BUILD_SHA" \
  --cache-observation initial --tier initial \
  --observation-plan /private/approved-observation.json \
  --ledger /private/new-ledger.sqlite --report /private/new-strict-campaign.json
```

A failed threshold preserves a report labelled `failed-observed-logical-plan`
and returns exit 2. An invalid declaration, substituted roster or invalid
raw receipt fails closed rather than producing a valid measurement report.
Keep partial ledgers from invalid runs separately as failed diagnostics.
The optional new SQLite output is private and the successful structural
report binds its byte digest, including when a measured threshold fails.
It grows with actual samples/intervals; provision adequate storage and
preserve raw shard reports. The ledger records each input manifest/report
byte digest and request-set digest by shard order so those independent raw
inputs remain auditable. A pass is only `passed-observed-logical-plan`
nested under `observed-file-evidence-only`, not production readiness.

### Independent deployment work still required

Use `run_multimodal.sh` against every planned real versioned store/backend
with the approved Stage and managed table identity; it exercises a bounded
same-source SQL/Flight/FILE pilot, not a scale workload. Record actual
Native, SDK, runtime image and provider inventory, physical storage and
reader hosts, actual cache state, CPU/memory/spill, WAL/transactions/lock
wait, external decode/GPU wait and costs. Keep original production
acceptance campaigns for independently consumed typed TPC results with
real topology/resource sampling: sustain for the 24-hour baseline, soak
for at least 72 hours, and the operator-driven Coordinator/Worker loss and
upgrade/rollback phases. This does not demonstrate a multimodal fault or
shadow run just because the TPC workload passed. Credential rotation,
revocation, corrupted pages, lost acknowledgement and actual media
read/write/GC recovery each need an authorized isolated deployment
observation; the 7-day shadow/canary and rollback must independently verify
the exact baseline/candidate media, publication and recovery evidence.
Do not substitute this observational calculator for those deployment gates.

## Independent-process feature evidence

For a local role package, run the relevant client scenarios and record their
Surefire reports against the same runtime manifest and Native library used to
launch the processes. Use a new output file for each capture.

```sh
python3.12 .pangrova/scripts/record-feature-acceptance.py --origin local \
  --reports pangrova-testing/pangrova-testing-integration-tests/target/surefire-reports \
  --manifest "$stage/runtime.sha256" --native-library "$native" --output local-features.json
```

Each mapped row names the client assertion and its storage environment.
A successful observation requires the selected test method, its report digest
and distinct CLI, Coordinator and two Worker processes that recorded matching
manifest and Native library hashes. An OSS wire fixture exercises the real SDK
against a local service. A public cloud account requires a separate run.
Absent methods, skipped tests, mismatched runtimes and failed assertions have
separate outcomes. The report records digests and process IDs and omits raw logs.

### Focused original two-Worker temporal and owner recovery observation

The full same-source image regression is the formal release gate. For an
independent local diagnostic of its temporal and original-result recovery
cases, prepare the exact Release JNI artifact and install the same reactor
as in the [build pipeline](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/build-pipeline.md).
Use a clean checkout, a new frozen stage and the isolated connector layout
described in the [independent-process suites](../contributing/testing.md#independent-process-suites).
A working local container runtime is required for the isolated PostgreSQL and
versioned MinIO fixtures. Prepare the same immutable AI fixture as the
existing regression, without pointing tests at production accounts.

The original-result continuation fixture needs its exact source commit even
in local mode. For the isolated local stage, pass
`pangrova.e2e.dataset.test-source` with the committed source SHA. Do **not**
pass `pangrova.e2e.local.source-commit`, image provenance or image ID to this
local command: those properties select the different image runtime mode.
The test signs only an isolated release fixture with the original observed
role inventory; the result is not a signed production release.

After installing the candidate artifacts, create a fresh stage and run the
two exact selectors in separate JVMs. The following Linux example assumes
`release` is the already built Release directory and `AI_IMAGE_ID` is the
immutable existing fixture image ID:

```bash
source_commit="$(git rev-parse HEAD)"
release="$(cd "$release" && pwd)" || exit 1
stage="$(mktemp -d)" || exit 1
.pangrova/scripts/stage-local-runtime.sh "$release" "$stage" --isolated-connector-candidate || exit 1
native="$release/libpangrova_native.so"

temporal=RemoteShuffleSqlCoalescingE2ETest#temporalV2RequiresEveryOriginalMatchProducerAndSupportsAHotGroupBeyondV1+temporalV2TimeHaloSplitsOneHotGroupWithoutDuplicatingOrMissingReferences+temporalV2CoordinatorLossCannotPublishAnUncommittedMatchCohort
recovery=OriginalRemoteResultRecoveryE2ETest#sameAuthenticatedRetryRunsOnlyTheUntouchedNativeResultAfterCoordinatorExit+sameAuthenticatedRetryKeepsAlreadyIssuedAdaptiveJoinTasks+sameAuthenticatedRetryStartsOnlyTheUntouchedAdaptiveComputeAndResult+sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2BucketsUnderSuccessorFence+sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2HaloUnderSuccessorFence

for selector in "$temporal" "$recovery"; do
  mvn -B -Pnative-runtime,full-regression \
    -pl pangrova-testing/pangrova-testing-integration-tests \
    -Dtest="$selector" -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true \
    -Dpangrova.e2e.excludedGroups=none -Dpangrova.e2e.ai.image-id="$AI_IMAGE_ID" \
    -Dpangrova.e2e.local.lib-dir="$stage/lib" \
    -Dpangrova.e2e.local.native-lib="$native" \
    -Dpangrova.e2e.local.jar-manifest="$stage/runtime.sha256" \
    -Dpangrova.e2e.local.isolated-connector-candidate=true \
    -Dpangrova.e2e.dataset.test-source="$source_commit" test || exit 1
done
```

Keep the fresh reports for the two explicitly selected classes; do not reuse
Surefire outputs from a different run. Verify all eight exact methods ran
without skips or failures, then capture their same-stage feature rows using
the local report command above. In particular, the time-halo recovery case
requires identical retained original HASH input registrations/publications,
the same original authenticated query ID, twelve exact result rows after
successor recovery, untouched old producers, newly fenced compute and physical
drain. It cannot inherit the ordinary recovery or non-halo temporal pass.
The eight local rows must each report `observed-local`; an absent row, a
different artifact or a skipped case is not a qualification. This procedure
does not replace the full image regression, linked OSS qualification, or
multi-host/cloud/scale evidence.

Run each OSS suite in its own JVM with the OSS reader linked. The
managed Iceberg and Paimon suites check the original object versions with
the format SDKs. The Iceberg suite also checks the compaction receipt
and reopens the input snapshot. The external registration suites exercise
separate read grants for Iceberg, Lance and Paimon. Keep their results
separate from managed warehouse scan qualification.

For a GitHub Actions image capture, pass `--origin image` and
`--provenance "$stage/image-provenance.properties"`. Run the tests with
`-Dpangrova.acceptance.run="$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-image"`. The capture
checks the checkout revision and the expected production image ID in
`PANGROVA_E2E_IMAGE_ID`. For a separately linked OSS artifact use `--origin linked`
and `--linked-artifact "$linked"` with the parent image provenance and the
`-linked` run suffix. That row
identifies the linked Native library and its parent image separately.
