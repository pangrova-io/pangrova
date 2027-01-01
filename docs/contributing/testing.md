---
title: "Testing Framework"
description: "Select real validation layers, run reproducible checks, and report the actual acceptance scope"
sidebar_label: "Testing Framework"
---

# Testing Framework {#pangrova--testing-framework}

The [repository testing policy](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/testing.md)
and [build pipeline](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/build-pipeline.md)
are authoritative. Follow the [developer guide](developer-guide.md) for prerequisites.

## 1. Testing Framework Overview

| Layer | Selection | Evidence |
|---|---|---|
| Unit/property | Module *Test, property *PropertyTest | Deterministic contracts and generated inputs |
| Integration | *IntegrationTest, integration tag | Real dependency/component semantics |
| Routing integration | routing-integration tag | One real Worker endpoint, not distributed qualification |
| E2E and smoke | E2E/Smoke annotations | Public query path, matching Native and real services |
| Native process owner | native-runtime-owner tag | Isolated JVM selection |
| Chaos | chaos tag | Authorized isolated recovery acceptance |
| Native | GoogleTest, CTest | C++ contracts; sanitizer coverage separately |
| Benchmark | JMH/TPC harnesses | Specified workload and environment |

## 2. Layered Testing Policy

Use real collaborators or small deterministic fakes in unit tests; mock
frameworks are prohibited. Integration and E2E use real services and matched
Native/runtime artifacts. TestContainers must have isolated state and mapped
ports. Cover rejected inputs, partial results, cancellation, lifecycle cleanup,
and unknown outcomes where relevant. A source test, compile or proposal is not a pass.

## 3. JVM and Native validation

After preparing the pinned dependencies, choose a check for the current stage.
Compile a batch with its upstream modules when their code changed. For a focused
test with current upstream artifacts, name the affected test class. At integration,
include the module suite unless a broader run already covers it.

```bash
mvn -q -pl pangrova-parser -am test-compile
mvn -q -pl pangrova-parser -am test
mvn -q -pl pangrova-parser -am verify -Pspotbugs-analysis -DskipTests
```

The last command runs static analysis only. For Native changes, build and
package the exact JNI library once for the combined candidate. Run the applicable
Native tests and stage the matching Java runtime.

```bash
./pangrova-velox/bin/build-native.sh
python3 pangrova-velox/bin/run-native-tests.py
```

Native memory, ownership, JNI and concurrency changes require matching ASan
dependency cohorts. See [ASan preparation](developer-guide.md#13-matching-addresssanitizer-dependencies).

## 4. Test selection and E2E

Batch related changes locally across contributors. During implementation,
use compilation and focused checks when they can inform the next edit.
At integration, collect the remaining selections for the assembled candidate,
prepare the matching runtime and run E2E and smoke together. Reuse a result
only when the tested inputs, selection and environment still match.

Use one Maven invocation for compatible ordinary classes that share the same
fixtures, backend and runtime. Surefire reuses one fork in the integration
module. Preserve independent test data, mapped ports and cleanup. This example
assumes the runtime dependencies are installed and the fixture and stage
properties described in the build pipeline are available to Maven.

```bash
mvn -B -Pnative-runtime,full-regression \
  -pl pangrova-testing/pangrova-testing-integration-tests \
  -Dtest=ActivationSmokeE2ETest,OllamaAiSqlE2ETest -DfailIfNoTests=true test
```

Daily tests exclude native-required, routing-integration, performance and E2E.
Production CI captures the Worker capability inventory once and excludes that
capture, manual latency measurements and isolated runtime owners from the main
reactor. The owner suites share one Maven invocation per runtime and file
backend. Each class runs in a fresh JVM with `-Dpangrova.e2e.reuseForks=false`.
CI checks the current attempt's Surefire reports for each requested selection. For broad changes use the complete
[build sequence](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/build-pipeline.md#full-chain)
in place of overlapping focused runs. The reactor includes activation smoke.
Check the reports for every requested class and method, counts and skips. A
nonempty run alone cannot establish that all requests matched. After a failure,
diagnose the failing selection and repeat the checks affected by the fix.

### Independent-process suites

The `e2e` suites under `…integration.e2e.speculation` launch real Coordinator,
Worker and CLI JVMs from a frozen runtime stage instead of the test classpath, so
they verify packaged classpaths, service discovery and the shipped JNI resource.
CI stages that layout from the production image with
`.pangrova/scripts/stage-production-regression-native.sh`, which requires Linux
x86_64. Locally, build the same layout from this workstation with:

```bash
mkdir -p /tmp/pangrova-runtime
.pangrova/scripts/stage-local-runtime.sh pangrova-velox/build /tmp/pangrova-runtime
```

The staging command packages the selected JNI library for both the Worker and
the platform classifier. It verifies every staged copy of that platform resource
before writing the manifest. With `--skip-maven`, all copies must already match.
Use this option only after building and installing the same candidate. Reuse
that frozen stage across compatible suites. Rebuild it when source, dependencies,
classifier, build flags or packaging inputs change.

The script needs a Release CMake build directory and prints the three
`-Dpangrova.e2e.local.*` properties that the suites require. Pass the AI fixture
image ID and `-Dpangrova.e2e.excludedGroups=` as the other E2E suites do. The
consumer re-verifies the frozen JAR manifest, the ordered role classpaths and
that every staged JNI entry matches the Release library byte for byte, so a
stale stage fails instead of testing old code.

CI builds one production image from the candidate. The consumer verifies its
revision and digest before testing. Retained-data reads, cancellation and
recovery use the current runtime. No previous release image is required.

Published images and tagged archives use role-local plugins. Production regression
freezes the Coordinator, Worker and Standalone classpaths and the three private
plugin trees per role. The image digest, source revision, classifier and manifest
must agree. The linked OSS suite freezes its separate classifier and plugin
inventory independently. Local candidate settings cannot claim image provenance.

Use a separate empty directory for a local run with isolated connectors. Staging
copies each plugin and its dependencies into the role directory. Subsequent
Maven builds can rewrite their outputs without changing the staged JARs.
Create a new stage to exercise a newer build.

```bash
mkdir -p /tmp/pangrova-isolated-runtime
.pangrova/scripts/stage-local-runtime.sh pangrova-velox/build \
  /tmp/pangrova-isolated-runtime --isolated-connector-candidate
```

In addition to the three printed properties, set
`-Dpangrova.e2e.local.isolated-connector-candidate=true`. The original stager
qualifies the official independent Iceberg, Paimon and Lance module closures;
the frozen manifest covers their role-local plugin JARs and the Standalone
inventory. Independent Coordinator and Worker JVMs select their own verified
plugin roots in their existing process configuration. This is an explicit
local test candidate, not production qualification or image provenance; all
existing capability and runtime checks still apply.

## 5. Reference checks and performance

The current operator-fuzzer script generates DuckDB reference results; that
alone does not demonstrate Pangrova differential correctness. Keep JMH, full
TPC-derived suites, and tail-latency experiments distinct. The
[TPC methodology](../testing/tpc-benchmark-methodology.md) defines comparable
workload versions, resources, result digests and regression thresholds. Do
not claim numeric speedups or scale without measured equivalent results.

## 6. Failure recovery

Use authorized isolated environments to validate exact recovery, read/write
correctness, query terminal outcomes and physical resource release. Consult the
[production checklist](../deployment/production-checklist.md) and
[operational resilience](../operations/game-day/index.md). A liveness check
alone cannot demonstrate service recovery.

## 7. CI and evidence

Current [CI workflows](https://github.com/pangrova-io/pangrova/tree/main/.github/workflows)
and [CI gate policy](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/ci-gates.md)
define actual selection. Do not infer coverage or performance gates from
historical diagrams. Inspect the exact first failure and retain revision,
test counts, skips, fixture versions, environmental limitations and measured
results. Full qualification remains separate from the closest regression.

### Reading a pull request run

During development, **Draft checks** exercises the scope selector and checks
shell syntax. Marking a PR ready for review starts
validation of the complete PR diff, including edits made while it was a draft.
Each subsequent push to a ready PR refreshes that selection and can cancel
an unfinished run. Use **Validation result** on the current revision for review.
Open **Select validation scope** to inspect the inputs. A failed, cancelled,
missing or skipped required job blocks the result.

Product CI builds a Linux MetaServer for the PR merge revision. Both JDKs and
the process tests verify its revision and digest before use. The separate
MetaServer workflow checks the PR head. When storage and authority are both
selected they share one server build and Maven invocation. Inspect the exact
JUnit reports for missing, skipped or duplicate cases.

For a failed build, start with the numbered diagnostics in the job summary.
The step log retains the full output. To inspect a saved log locally, run
`python3 -B .pangrova/scripts/ci_failure_summary.py "$log"` from the repository root.

| Change or failure | Where to look |
|---|---|
| Protocol compatibility or tooling | **Protocol and tooling tests** checks descriptors on runtime changes and runs tool tests when their inputs change. |
| Documentation or site changes | **Website publication and links** builds the site and checks TypeScript. Pages deployment uses the same build steps on `main`. |
| Lance compatibility | The SDK job compares its checkout with the commit that passed both protocol descriptor checks. |
| Native function catalogue | Open the platform's retained catalogue and capture receipt. CI compares the original export byte for byte with the recorded inventory after binding the reference to the current protocol. The packaged Worker handshake runs separately. |
| CLI packaging | JDK 17 runs the packaged CLI against a local HTTP session. |
| Independent process tests | The production job runs each tagged selection in isolation and installs the tested Python 3.12 wheel for its SQL and Flight probes. |

When adding an isolated test, apply `@Tag("native-runtime-owner")` to the
specific method or to the entire class if all its tests require a separate
process. Update the corresponding image or linked OSS selection and run
`RegressionSelectionTest`. Keep the other methods in the ordinary reactor.

### What runs separately

Use local review tools for source layout, names, Checkstyle, SpotBugs and
Rust formatting. CI checks results, test execution and compatibility across
the selected environments. The TPC check verifies workload data, conversion
and real HTTP and Flight behavior. SQL latency thresholds use the separate
`latency-baseline` tag. Scheduled scale experiments use dedicated hardware.

Build the JMH harness and check its measurement tools manually when needed.

```bash
mvn -pl :pangrova-testing-benchmark -am package -DskipTests
python3 -B -m unittest discover -s pangrova-testing/pangrova-testing-benchmark/scripts/jmh-tests
```
