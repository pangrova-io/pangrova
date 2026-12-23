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
Keep the immutable request roster, build, reader platform, parallelism, and range
window the same. Keep each unmodified report separately. The observation label
does not prove that the provider cache was cold or warm.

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
limits. It rejects omitted, substituted, or mismatched cohorts without producing
a passing report. A result named `passed-observed-file-cohort` is only paired FILE
evidence. Package attestation, deployment topology, physically separate
processes on multiple hosts, measured dataset scale and objective cache state
must be qualified independently. This does not certify SQL/Flight, provider
parity, 24/72-hour soak, fault recovery, rollback or production readiness.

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
