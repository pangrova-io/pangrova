---
title: "Speculative Execution E2E"
description: "Independent-process validation of speculative execution"
---

# Independent speculative execution validation

`IndependentSpeculativeExecutionE2ETest` runs the ten speculative execution cases
through `IndependentLocalProcesses`: one production Coordinator JVM, two production
Worker JVMs with distinct PIDs and endpoints, and separate public CLI JVMs. PostgreSQL
and LDAP use the existing container fixtures. A Pangrova application image is not a
prerequisite for this local validation path.
Coordinator processes sharing a test PostgreSQL and LDAP authority also share
the query peer signing key and TLS root. Each process has its own certificates.
Clients can resume the original signed route at a peer and then consume the
owner's Worker stream over authenticated Flight.

This is the current local development acceptance boundary. Use real local
files, owned local PostgreSQL and service containers, and the actual official
storage SDKs against test-local versioned storage fixtures. Do not require an
AWS or Alibaba Cloud account, a remote cluster or user data. Keep provider
semantics separate: actual S3 SDK calls to owned MinIO or the S3 HTTPS fixture,
and actual OSS SDK calls to the independent OSS V4 HTTPS fixture. These
qualify the local protocol, immutable versions, receipts and recovery, not the
vendors' production services. Independent local process and same-source CI
acceptance remain required; real-cloud and cross-host certification are
separate future deployment checks, not current development gates.

Provide `pangrova.e2e.local.lib-dir`, `pangrova.e2e.local.jar-manifest` and
`pangrova.e2e.local.native-lib` as for `IndependentLocalProcessesE2ETest`. The runtime
inventory contains `lib/` with ordinary dependencies and the platform Native bundle,
plus `cli/` with exactly one `pangrova-client-cli-*-exec.jar`. `runtime.sha256` is
stored beside those directories. It lists the CLI executable, flat dependency JARs,
then each Coordinator and Worker list followed by the corresponding JARs in name order.
For independent remote Shuffle validation, also include one
`pangrova-shuffle-service-*-exec.jar` under `shuffle/` as the final manifest entry.
The fixture starts that executable with its own PID, TLS configuration and
PostgreSQL/MinIO connections.
The remote SQL coalescing fixture allows 16 concurrent producer streams
across its two stage cohorts, with a 48 MiB in-flight byte budget and four I/O threads.
Each child JVM loads the order in its role's verified `classpath.list`. The manifest
must match the frozen runtime files. All embedded Native copies must match the qualified
Release library. Freeze the installed production dependencies before running so concurrent
builds cannot change child JVM inputs. A local run qualifies this frozen runtime on
the host platform.

On macOS, first build the current Release JNI, install its classifier, then install the
matching reactor with `-Pnative-runtime` as described in the build pipeline. From
the checkout root, stage those packaged roles and their attached CLI executable:

```bash
runtime_dir=$(mktemp -d)
release_library="$PWD/pangrova-worker-native/build/libpangrova_native.dylib"
python3 deploy/docker/stage-role-classpaths.py . "$runtime_dir/lib"
mkdir "$runtime_dir/cli" "$runtime_dir/shuffle"
cp pangrova-client/pangrova-client-cli/target/pangrova-client-cli-*-exec.jar "$runtime_dir/cli/"
cp pangrova-shuffle/pangrova-shuffle-service/target/pangrova-shuffle-service-*-exec.jar "$runtime_dir/shuffle/"
(
  cd "$runtime_dir" || exit 1
  export LC_ALL=C
  shasum -a 256 cli/*.jar lib/*.jar \
    lib/coordinator/classpath.list lib/coordinator/*.jar \
    lib/worker/classpath.list lib/worker/*.jar shuffle/*.jar > runtime.sha256
)
```

Linux production CI stages the libraries, Native classifier, manifest and source-revision
receipt from the same immutable deployment image using
`.pangrova/scripts/stage-production-regression-native.sh`.

Use only the actual current source's Native build, classifier, runtime and
capture artifacts. The existing Linux Native platform CI must also pass the
separate `pangrova_oss_range_qualification` CMake target for the pinned
official OSS SDK; its signed-range, CNAME, cancellation and deadline fixtures
run locally on that host. Check the recorded SDK source, selected Native
transport inputs, artifact digest and internal SHA-256 manifest. A successful
private component fixture does not install a default Native OSS reader or
writer, and a previously built Native library cannot qualify a newer source
revision. The existing platform CTest, sanitizer, JNI, packaged Worker
capability and full-regression gates remain mandatory.

The executable CLI is never a service or test classpath dependency. Its main Maven
artifact remains thin; the attached `exec` artifact contains dependencies for its
separate JVM. This follows Maven Shade's
[attached-artifact contract](https://maven.apache.org/plugins/maven-shade-plugin/examples/attached-artifact.html).
The POM retains normal transitive dependencies for thin-artifact consumers instead
of publishing a dependency-reduced POM.

The report relay retains the original Worker registration and translates only its
HTTP control port to a transparent local forwarding proxy. Capabilities, worker
identity, task reports, ACKs, Native result endpoints and TLS identities remain real
production values. Flight result bytes travel directly between the real processes.
The fault cases delay actual terminal reports, temporarily hide actual source files,
or disconnect a real task submission before its Worker receives it. They still
require canonical execution-drain receipts and durable admission-owner release.

Run one method to qualify startup, then select only the remaining methods for the
incremental pass. The full class remains the final matrix selector:

```bash
mvn -pl pangrova-testing/pangrova-testing-integration-tests test \
  -Dtest=IndependentSpeculativeExecutionE2ETest \
  -Dpangrova.e2e.local.lib-dir="$runtime_dir/lib" \
  -Dpangrova.e2e.local.jar-manifest="$runtime_dir/runtime.sha256" \
  -Dpangrova.e2e.local.native-lib="$release_library"
```

Public CLI assertions check the terminal disposition declared by each scenario.
Ordinary catalog and table creation and SQL writes must reach `FINISHED` with
`NONE` and no result endpoint. Reads must reach `STREAM` with the expected
Flight transport, and the CLI receipt must confirm consumption.

A missing artifact, rejected runtime hash, child startup failure, or failed scenario
is a test failure; the fixture does not skip or replace it with an in-process worker.

## Local acceptance selectors

Use the existing staged runtime and the `-Pnative-runtime,full-regression`
Maven profile for applicable packaged tests. Select the actual test classes
with `-Dtest=<class-or-method>` and `-Dpangrova.e2e.excludedGroups=none`,
retaining the required runtime properties above (and exact image provenance
properties from CI when using image staging).

| Local scenario | Existing test selectors |
| --- | --- |
| Independent startup, registration, cancellation and bounded transport | `IndependentLocalProcessesE2ETest`, `WorkerBootstrapE2ETest`, `WorkerMembershipAdmissionE2ETest`, `IndependentClientCancellationE2ETest`, `NativeExchangeTransportExternalIntegrationTest`. |
| Query/write recovery, actual process loss and durable original owner | `IndependentSpeculativeExecutionE2ETest`, `IndependentRelationalWriteRecoveryE2ETest`, `IndependentClusteringE2ETest`, `IndependentCdcProcessesE2ETest`, `PersistentTenantOverloadE2ETest`. |
| Historical Dataset, governed FILE and local owned S3 | `IndependentDatasetSnapshotE2ETest`, `IndependentPaimonDatasetSnapshotE2ETest#mixedPaimonAndIcebergDatasetReadsBothHistoricalSnapshotsAndRetiresBothOwners`, `IndependentStageStoragePilotE2ETest`, `LocalGovernedFileSqlE2ETest`, `CopySourceReadHttpE2ETest#privateTicketStagesExactVersionAndRestartsFromManagedBytes`. |
| Local private format/provider receipt qualification (SDK and PostgreSQL) | `IcebergJdbcPublicationIntegrationTest#officialOssWholeTableOverwritePublication`, `IcebergIssuedWorkerIntegrationTest#issuedWorkerWholeOverwriteOssWire`, `PaimonOssSdkWireTest`, `S3FormatSdkWireIntegrationTest`. These are distinct from public packaged Native paths. |
| Exact cleanup of test-owned objects and retained generations | `S3ExactVersionReclaimTest`, `OssExactReclaimOwnerHttpTest`, `GcGenerationFencingE2ETest`, `IndexGcConsistencyE2ETest`, as applicable in their owning test modules. |

For the mixed Paimon/Iceberg Dataset, run its exact method in a separate JVM after
staging the matching current-source Native runtime and installing the reactor:

```bash
mvn -B -Pnative-runtime,full-regression \
  -pl pangrova-testing/pangrova-testing-integration-tests \
  -Dtest=IndependentPaimonDatasetSnapshotE2ETest#mixedPaimonAndIcebergDatasetReadsBothHistoricalSnapshotsAndRetiresBothOwners \
  -DfailIfNoTests=true -Dpangrova.e2e.excludedGroups=none \
  -Dpangrova.e2e.local.lib-dir="$runtime_dir/lib" \
  -Dpangrova.e2e.local.jar-manifest="$runtime_dir/runtime.sha256" \
  -Dpangrova.e2e.local.native-lib="$release_library" test
```

For a same-run production image also supply the image ID, image provenance and
source-commit properties from the production-regression CI stage. Docker (real
PostgreSQL/MinIO containers), JDK 17, UTF-8 native encoding and both independently
registered Workers are required. Keep the exact Surefire XML: the mixed method
must execute without a skip; a passing SDK-only or metadata-preparation check
does not qualify historical Native/Flight rows or execution drain.

The current CI isolated Native runtime-owner loop and whole regression run
remain required. Use the same test-owned inputs to check actual row/byte
identity, original object receipts, interrupted publication, cancellation and
read/worker drain on the supported routes. Do not qualify missing public
format operations merely because a private SDK test passes. Benchmark only
actual comparable local workloads at the declared feasible capacity, using
the [storage performance protocol](storage-performance-benchmark-methodology.md);
record unmeasured larger sizes and hardware instead of claiming them.

## Independent relational write recovery

`IndependentRelationalWriteRecoveryE2ETest` covers Iceberg, Paimon and Lance.
It kills the original Worker process after staging while the relay holds its
terminal report. A surviving Worker publishes one catalog version with the
expected row count. A separate scenario interrupts journal confirmation and
restarts the Coordinator. It checks the durable terminal receipt for the original
query ID and fingerprint, then verifies the exact visible rows. The failure follows catalog publication in Iceberg and Paimon.
Lance updates its catalog pointer and journal in a single PostgreSQL transaction,
so the same fault leaves the pointer unchanged until recovery. The Lance test
also observes a second serialization failure during a live recovery scan,
then confirms that a Coordinator restart still completes the same intent.

## Independent Iceberg clustering recovery

`IndependentClusteringE2ETest` runs both Iceberg clustering modes through the
real CLI and verifies the original rows through the registered Worker. For
the linear rewrite, a PostgreSQL trigger rejects journal completion after
the Iceberg replacement snapshot is already visible. After restarting the
Coordinator and Worker, the test verifies that `SHOW CLUSTERING STATUS`
recovers the same task and snapshot and that the catalog still contains only
one replacement snapshot for that run. The Worker-loss case holds the first
Worker's completed staging receipt, then terminates that process. The
surviving Worker stages a new attempt under the same durable run ID. The
Iceberg catalog shows one replacement snapshot with the surviving attempt's
files and the original rows.

The partition-scoped case runs `RECLUSTER TABLE ... WHERE payload = 'blue'`
across independent processes. It injects the same journal-completion failure
after the replacement snapshot is visible, restarts the Coordinator, and
requires recovery of the original run and snapshot. The Iceberg SDK assertions
verify that every added and removed file belongs to `blue`, the rewritten files
contain exactly IDs 1 and 3, and the unselected `red` row remains queryable.

## Independent CDC and Cross-Encoder acceptance

`IndependentCdcProcessesE2ETest` also exercises Iceberg mutations using one
real Kafka partition and a version 2 JDBC catalog. A PostgreSQL advisory lock
blocks the catalog pointer update while the Coordinator process exits. The
replacement Coordinator recovers the original fingerprint and acknowledges one
published snapshot. A Worker then stages an UPDATE. PostgreSQL rejects journal
completion after the Iceberg snapshot becomes visible. MAINTENANCE confirms
the same intent and acknowledges the source offset. It then publishes a DELETE and records COMMITTED
while PostgreSQL blocks acknowledging the new offset. A second restart
advances the offset from the original fingerprint. The query role verifies
that unrelated data remains visible and that each publication produced one
snapshot.

`IndependentCdcProcessesE2ETest` uses the same frozen runtime and process
fixture. The COMBINED case blocks Paimon's filesystem snapshot publication
and restarts the Coordinator to recover the exact staged INSERT. It then
exercises UPDATE and DELETE through public stream DDL, Kafka, and Flight.
The MAINTENANCE case takes over
after the Worker exits and observes the real Paimon snapshot through its SDK.
A PostgreSQL trigger rejects the journal update after the Paimon commit.
After Coordinator restart the same fingerprint reaches COMMITTED, the
snapshot ID stays unchanged, and the exact Kafka offset advances. A subsequent
DELETE survives a failed offset acknowledgement without publishing another
snapshot during recovery.

Both Iceberg and Paimon process cases also kill a Worker before task delivery
and after its staging report has reached the relay. Publication and the source
offset stay unchanged until the surviving Worker stages the original range.

`IndependentCrossEncoderE2ETest` starts a pinned Text Embeddings Inference image
and model revision. It forwards real model scores through an adapter for the
`/v1/rerank` response contract and stops the model to verify the provider error through both the production CLI
and the public query status endpoint.
The model container needs outbound access to download its pinned weights.

## Checking tenant quota recovery at fixed arrivals

`PersistentTenantOverloadE2ETest` uses the staged Coordinator and two Native Worker JVMs, a persistent SDK client, LDAP authentication and mTLS Flight. It holds two exact PostgreSQL admission slots by leaving their Native result streams unopened. The test then offers 45 submissions at 20 per second across five SQL workloads and requires the tenant quota response for all 45. It warms each workload before holding the slots. After consuming both held results and observing zero slots, it offers 40 queries at five per second with one recovery query in flight and checks the result values, EOF and physical release. The log records the planned arrival, client queue time, HTTP admission response, EOF and drain offsets. Use the same staged-role inputs as the other independent-process tests.

The two-Coordinator case starts two independent Coordinator and Worker pairs against the
same PostgreSQL schema and LDAP tenant. Each client uses the address of its own
Coordinator and its Worker returns status to that Coordinator. A held Native result
on each pair consumes one of the two shared slots. The test offers 40 requests at
40 per second during saturation, then drains both results and offers 80 queries at
eight per second across both Coordinators. It validates exact results, first row,
EOF, physical drain and the shared slot count. Twelve status reads after reconnecting
to each live owner produce zero query-journal SELECTs. Shared Worker routing and
cross-host latency have separate acceptance conditions in the execution plan.

The concurrent replay case sends four authenticated submissions with the same
idempotency key to both Coordinator endpoints. It checks the exact receipt,
one durable acceptance row and one occupied tenant slot. The client opens the
owner's Native Flight stream from the peer endpoint and requires EOF and physical
drain. Reports for the query must reach its owner, and the slot must return to zero.

## Measuring public SQL latency across two builds

Use the same macOS arm64 machine, JDK 17, UTF-8 locale, Docker, Iceberg SDK
candidate and configuration for both editions. Install each checkout's Java and
Native artifacts and stage its CLI, exact runtime JARs, SHA-256 manifest and
Release dylib. Build the integration test classes from the corresponding checkout.
Use separate local Maven repositories for the two editions because their SNAPSHOT
coordinates can be identical.

The following shell example takes a checkout, its Maven repository, a staged
runtime, its qualifying Release dylib, and a fresh result CSV. Set
`BENCHMARK_SCRIPTS` to the absolute path to this checkout's
`pangrova-testing/pangrova-testing-benchmark/scripts` directory. For each edition,
set the four variables ending in `_ROOT`, `_REPO`, `_RUNTIME` and `_NATIVE` to
the corresponding absolute paths.

```bash
export LC_ALL=en_US.UTF-8 LANG=en_US.UTF-8
sql_results=$(mktemp -d)
sql_fork() {
  local project="$1" repo="$2" runtime="$3" native="$4" output="$5"
  local cp="$output.classpath"
  mvn -B -Pnative-runtime -Dmaven.repo.local="$repo" \
    -f "$project/pangrova-testing/pangrova-testing-integration-tests/pom.xml" \
    dependency:build-classpath -DincludeScope=test -Dmdep.outputFile="$cp" &&
  python3 "$BENCHMARK_SCRIPTS/sql_process_comparison.py" \
    --project "$project" --runtime "$runtime" --native "$native" \
    --test-classpath "$cp" --warmup "${SQL_WARMUP:-3}" --iterations "${SQL_ITERATIONS:-12}" --output "$output"
}
set -e
sql_fork "$BASELINE_ROOT" "$BASELINE_REPO" "$BASELINE_RUNTIME" "$BASELINE_NATIVE" "$sql_results/baseline-1.csv"
sql_fork "$CANDIDATE_ROOT" "$CANDIDATE_REPO" "$CANDIDATE_RUNTIME" "$CANDIDATE_NATIVE" "$sql_results/candidate-1.csv"
sql_fork "$CANDIDATE_ROOT" "$CANDIDATE_REPO" "$CANDIDATE_RUNTIME" "$CANDIDATE_NATIVE" "$sql_results/candidate-2.csv"
sql_fork "$BASELINE_ROOT" "$BASELINE_REPO" "$BASELINE_RUNTIME" "$BASELINE_NATIVE" "$sql_results/baseline-2.csv"
```

Each fork creates its own Coordinator, two Worker JVMs, PostgreSQL, LDAP and
Iceberg table. It writes three files, with values 4, 5 and 5 per file. Each
iteration runs a constant and an Iceberg sum in alternating order. A timed
sample includes a fresh CLI JVM, gRPC TLS results and final HTTP status. The
driver checks one row containing 42 and the process harness checks the query
ID, successful consumption, FINISHED status and the agreed protocol. Report
per-workload medians and nearest-rank P95 across the 24 accepted samples per
edition. The 3 warmups per workload per fork are excluded.

The driver also records resource evidence after each timed sample. It waits for
the actually observed task IDs to have a Native owner-released receipt and for
PostgreSQL to report zero tenant admission slots. The delay is measured from the
client check to that observation. The driver records the largest per-operator
Velox memory reservation, aggregate consumer wait in whole milliseconds, and
spill bytes from these receipts. It records the HTTP JSON entity lengths for
the real Worker status reports and the corresponding responses received by the
relay. This covers control traffic at the application layer. A slow or failing
release fails the fork rather than silently omitting it.

The samples also include the accepted OUTPUT attempt's first payload, producer EOF
and transport completion offsets from opening the Native Flight reader. Native
file-adapter calls and byte totals come from drained attempts. S3 counters cover
SDK attempts, retries and response body bytes. Blank fields indicate missing
Native receipts. PostgreSQL journal SELECT, journal INSERT and catalog definition
SELECT deltas cover submission through drain observation. These fixture-wide
counters also include matching background statements. Measure pool and lock
waits separately. Client first-row latency requires a client-side clock.

For per-role observations on macOS, redirect each fork's combined output to
`<fork>.log` next to its `<fork>.csv`. Start the following sampler before the
forks and create the completion marker after the last fork exits.
Each role sample includes cumulative user and system CPU time in nanoseconds
alongside RSS, JVM heap, threads and file descriptors. Compare the CPU counter
between samples for the same process. Direct-client tests additionally record
first-row, last-row, EOF and confirmed physical-drain timestamps.

```bash
python3 "$BENCHMARK_SCRIPTS/sample_sql_role_resources.py" "$sql_results" &
sampler=$!
# Run the four sql_fork commands above, redirecting to each fork's log.
touch "$sql_results/sampling-complete"
wait "$sampler"
```

Add `--jfr` to capture a separate Flight Recorder stream for each Coordinator
and Worker. The sampler starts recording when the role PID appears, dumps the
active recording every 30 seconds, and performs a final dump and stop. It writes
`jfr-recordings.json` with the role, PID, recording path and every JFR command
result. A failed or disappeared process remains visible in that manifest.

```bash
python3 "$BENCHMARK_SCRIPTS/sample_sql_role_resources.py" --jfr "$sql_results" &
sampler=$!
# Run the four sql_fork commands above, redirecting to each fork's log.
touch "$sql_results/sampling-complete"
wait "$sampler"
```

For a separate JNI measurement, build the benchmark-only JVMTI agent. Create
a fresh output directory per fork. Setting `JAVA_TOOL_OPTIONS` on the driver
causes its local role JVMs to inherit the agent; each Worker emits a CSV on
graceful VM death. Verify both recorded PIDs against the process harness log.
Each successful returned byte array corresponds to one explicit complete C++
to Java array copy in the three instrumented methods. Totals are for the Worker
lifetime, including initialization, SQL setup, retries and shutdown. Other JNI
calls and transfers, along with JVM-internal GC copies, lie outside this probe.

```bash
clang++ -std=c++17 -O2 -dynamiclib -I"$JAVA_HOME/include" -I"$JAVA_HOME/include/darwin" \
  "$BENCHMARK_SCRIPTS/SqlJniCopyProbe.cpp" -o "$sql_results/libsqljni.dylib"
mkdir "$sql_results/jni-baseline"
SQL_WARMUP=0 SQL_ITERATIONS=2 \
  JAVA_TOOL_OPTIONS="-agentpath:$sql_results/libsqljni.dylib=$sql_results/jni-baseline" \
  sql_fork "$BASELINE_ROOT" "$BASELINE_REPO" "$BASELINE_RUNTIME" "$BASELINE_NATIVE" \
  "$sql_results/jni-baseline/query.csv" >"$sql_results/jni-baseline/run.log" 2>&1
```

Repeat with the candidate runtime and its own output directory. The two
instrumented forks used zero warmups and two timed iterations per SQL workload.
Use one warmup and three timed iterations per workload for the four resource
forks. The longer latency-only experiment below used the original sampling
schedule.

The independent Native retention measurement uses a one-record limit and an
actual spill file. Its historical checkout has the unscoped store overload and
the candidate has the per-handle overload. Both use the baseline production
compile database and its installed SDK libraries. A successful run produces
two CSV files with twelve producer attempts per implementation.

```bash
python3 "$BENCHMARK_SCRIPTS/shuffle_retention_comparison.py" \
  --baseline-native "$BASELINE_ROOT/pangrova-worker-native" \
  --candidate-native "$CANDIDATE_ROOT/pangrova-worker-native" \
  --baseline-build "$BASELINE_ROOT/pangrova-worker-native/build" \
  --output "$sql_results/retention"
```

On 2026-11-14, the four forks recorded the following median / P95 in milliseconds.

| Fork in execution order | Constant | Iceberg sum |
|---|---:|---:|
| Baseline 1 | 3497.21 / 4839.95 | 4583.20 / 7064.39 |
| Candidate 1 | 3232.72 / 4172.97 | 4504.06 / 5248.94 |
| Candidate 2 | 3874.18 / 6179.09 | 5697.49 / 8395.63 |
| Baseline 2 | 5050.56 / 8289.38 | 5628.66 / 15311.37 |

Both codes ran on macOS 13.7.8 arm64 with 8 logical CPUs and 16 GiB RAM. Other
builds and database tests shared the host. The recorded RSS is a one-second
sample of direct child processes, in KiB. Reported maxima begin after the first
accepted measured query. They cover resident process memory including the JVM,
Native code and shared mappings. The dated evidence includes 96 raw query IDs
and latencies, per-role RSS samples, runtime/source identities and CSV digests.
Recorded samples and report
