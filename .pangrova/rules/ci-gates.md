# CI Gates

`.github/workflows/ci.yml` owns execution and `.pangrova/scripts/ci_change_scope.py`
owns PR classification and the Native platform matrix. Do not run every gate locally.

## Local batches and remote checks

Use the [development rule](development.md#selecting-validation) to schedule
local checks. Contributors send affected paths, focused results and remaining
test selections to one integration owner. Collect compatible selections into
one run on the combined candidate before the final commit. Keep a separate
run for each isolation requirement in [the build pipeline](build-pipeline.md#full-chain).

Push the validated batch together. A PR update classifies the entire diff from
the merge base, including deletions and renames. Even a final documentation
commit can restart runtime checks when the PR contains code. Successive PR
updates cancel superseded runs. Recheck the new head if the branch advances.
Local evidence cannot satisfy a required remote job.

## Remote selection

| Change or event | Checks |
|---|---|
| Docs, rules, website or ordinary gate tooling PR | Repository checks for layout, tooling tests and syntax, environment paths, module manifest, SPI annotations, E2E truthfulness, doc references and behaviour, dev artifacts |
| Published docs, website or site workflow PR | Repository checks plus the locked website build, image and link checks and TypeScript |
| Lance SDK, ABI or protocol inputs | Runtime and Native checks plus the official SDK and ABI probes at the descriptor-verified revision |
| Runtime PR, including Java source and tests | Repository and protocol checks, Iceberg SDK, Python SDK, Linux Native, JDK 17/21 daily tests, static analysis, same-source production full regression |
| Native matrix selected, including Worker/JNI, protocol, packaging or unknown build inputs | Runtime checks plus the other three Native platforms and ASan/UBSan |
| Performance selected, including production sources, dependencies and benchmark inputs | TPC workload/evidence/transport contracts and JMH comparison alongside the selected runtime checks |
| Python SDK/package/tests/examples, SDK guides, Python SDK gate tooling | Python 3.10/3.12 source and installed-wheel contract checks in addition to any selected gates |
| Protected-branch push or release | Full correctness chain regardless of diff |

Runtime PRs also select Python SDK checks: the public SQL/REST/Flight contracts
can change outside the Python package. Ordinary docs-only PRs remain lightweight.
The Python matrix builds a fresh wheel, verifies a standard-library-only install,
then tests source and the isolated installed wheel with Flight-capable PyArrow
20.0.0. Missing tests, skips, dependency
resolution failure and any selected matrix failure fail the aggregate. These are
local protocol fixtures, not a live Pangrova deployment: real cluster
qualification uses the opt-in Python acceptance driver.

Runtime and test resources take precedence over Markdown naming; deleted and renamed
paths count; an invalid comparison base fails. PRs and the main-branch Pages
publisher share the `verify-website` action. Only the publisher deploys.

`Validation result` is the single required aggregate check: selected jobs must
succeed, and failures, cancellations, missing scope or unexpected skips fail it. Branch
protection should reference this check. Releases call the same workflow at the tag and use
artifact names distinct from validation artifacts.

## Ownership

| Check | Owner | Runs |
|---|---|---|
| Module ownership and dependencies | `check-module-manifest.sh`, `ModuleDependencyPropertyTest`, `ModuleBoundaryReferenceTest` | Lint (JDK 17); Maven tests |
| Package cycles | `PackageDependencyAcyclicityPropertyTest`, `PackageDependencyGraphTest` | Maven tests |
| SPI annotations | `check-spi-annotations.sh`; baseline entries only shrink | Lint |
| E2E pattern sanity | `check-e2e-truthfulness.sh` (heuristic) | Lint |
| Documentation class references | `check-doc-class-refs.sh` (heuristic) | Lint |
| Public documentation publication | `website/docs-publication.json`, `pnpm run check:docs`, strict Docusaurus build/link and image checks; semantic content still requires review | Website build |
| Dev artifact hygiene | `check-dev-artifacts.sh`; rejects caches and a recreated `docs/internal/` | Lint |
| Contributor paths | `check-environment-specific-info.sh` | Lint |
| Instruction layout | `.pangrova/setup.sh --check` | Lint |
| Proto descriptors | `proto-descriptor-diff.sh` (independent binary + deterministic semantic manifest exact-drift checks; not compatibility proof) | Runtime CI |
| Stub patterns | `detect-dead-stubs.sh` (heuristic) | Runtime CI |
| Wiring and reachability | `SpiReachabilityTest`, `BootstrapReachabilityTest` | Maven tests |
| Golden plans | `TpchPlanStabilityTest`, `TpcdsPlanStabilityTest`; review changed goldens | Maven tests |
| Java structure and bugs | Required Checkstyle source check on JDK 21 and `verify -Pspotbugs-analysis` on JDK 17; unchanged source/target 17 | Static analysis job |
| Native build and tests | Warnings as errors, CTest, `check-native-boundaries.sh`, `jni-symbol-symmetry.sh` | Native jobs |
| Native memory and UB | ASan, UBSan | Native/boundary/build PRs, pushes, releases |
| Production execution | Same-source image identity, staged JNI manifest, `native-runtime,full-regression verify`, isolated owner suites | Runtime CI |

Thresholds: Checkstyle limits are in `code-standards.md`; errors fail and size
warnings do not. SpotBugs blocks unsuppressed Medium-or-higher-confidence findings.
Native compiler warnings and sanitizer findings must be zero. `check-spi-stability.sh`
is an optional local diagnostic and does not replace wiring or loader tests.

The production reactor already runs E2E and activation smoke; the pre-test install
stays for independent-process consumers. Daily JDK 17/21 runs exclude the `e2e`
group, which needs the AI model fixture and same-source image, and are not full
regression. No coverage instrumentation runs in CI.

The repository job checks both protocol descriptors once before passing the verified
commit to the Lance job. The latter checks its own checkout before any SDK probe.
Each Native platform retains its original exported catalogue, then compares every
byte against the recorded inventory bound to the current protocol. Never rebind
the live output. The packaged Worker handshake remains independently required.
The JDK 17 daily job checks the packaged CLI. The analysis job exercises the
positive and negative SpotBugs classifications against the resolved engine.
The isolated owner suites use the installed wheel from the Python 3.12 matrix.
Keep class and method selections in sync with `native-runtime-owner` tags.
`RegressionSelectionTest` checks both directions, including the separate linked
OSS selections.

Same-run downloads must pass their artifact digest checks. The daily classifier
and raw JNI library must agree byte for byte. A retained macOS SDK must match
its source run, revision, dependency identity and archive digest. Use only the
ASan and UBSan presets paired with their corresponding sanitizer and dependency stage.
Shared cache publishers run on the default `main` branch. The dedicated TPC fleet
requires a validated default-branch request and a configured benchmark directory.

## Retired Checks

Do not recreate removed gates, including fixed dependency-use lists, document-age
alarms, ADR trailer and rename-ledger checks, package file quotas, regex structure
scans, changed-line coverage thresholds (`diff-coverage-check.sh`), Codecov uploads,
standalone ArchUnit jobs, PR checkbox enforcement, reference-only DuckDB fuzzing as a
PR gate, and tracked Git hook samples. Setup installs no hooks and no commit-message
gate.

## Performance

The `tpch-performance` PR check verifies complete derived workloads, real Parquet
conversion, evidence/comparison rejection paths and the production REST client over
HTTP and Flight fixtures; fixture maxima are never P99. `nightly-tpc-benchmark.yml`
owns exclusive-host SF100/SF1000 campaigns with reviewed baselines; missing
configuration, capacity or cleanup is a failed outcome, and its unattended schedule
is skipped until `TPC_BENCHMARK_CONFIG_DIR` provisions the dedicated fleet. See
`docs/testing/tpc-benchmark-methodology.md`.
