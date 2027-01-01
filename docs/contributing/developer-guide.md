---
title: "Developer Guide"
description: "Prepare the required contributor environment, extend a connector, and validate changes using repository policy"
---

# Developer Guide

Start with the [repository guide](repository-guide.md). Read
[AGENTS.md](https://github.com/pangrova-io/pangrova/blob/main/AGENTS.md)
and the relevant [engineering rules](https://github.com/pangrova-io/pangrova/tree/main/.pangrova/rules)
before changing an owner, API, or execution boundary.

## 1. Development Environment Setup

### 1.1 System Requirements

| Work | Environment |
|---|---|
| Documentation | Node.js 22, pnpm 10 and Git |
| Java | JDK 17, Maven 3.9+; JDK 21 for Checkstyle |
| Repository verification scripts | Python 3.11+ |
| Python client and standalone function-contract generation | Python 3.10+ |
| Native | Supported Linux/macOS, C++20 compiler, CMake, Ninja, Rust/Cargo |
| Integration/E2E | Real dependency services, Docker for containers, matching Native and fixture artifacts |

### 1.2 Quick Start

Choose the smallest validation path. Documentation changes need no Native build:

```bash
cd website
pnpm install --frozen-lockfile
pnpm run typecheck
pnpm run build
```

For an isolated Java change, from the repository root with JDK 17:

```bash
mvn -q -pl pangrova-parser -am test
mvn -q -pl pangrova-parser -am verify -Pspotbugs-analysis
```

Run the Checkstyle source check with JDK 21. Maven resolves the official Apache
Iceberg 1.12.0 artifacts; the runtime gate verifies the pinned published JAR
and POM checksums with `.pangrova/scripts/verify-iceberg-release.sh`. No custom
Iceberg source build is required.

For a Native or execution-boundary change:

```bash
./pangrova-velox/bin/setup-native-build-env.sh --check-tools
.pangrova/scripts/verify-iceberg-release.sh
./pangrova-velox/bin/build-native.sh
mvn -q -DskipTests install
python3 pangrova-velox/bin/run-native-tests.py
mvn -q test
```

When updating an existing checkout that used `pangrova-worker-native`, start
the Native build again under `pangrova-velox` (or use a fresh Git worktree).
Do not move an old CMake build tree into the new directory: generated files
can contain absolute paths to the previous source tree. Old local build
and dependency directories are excluded from the Docker build context and
can be left in place or moved out of the checkout after stopping the build.
No migration step deletes local data or shared dependency caches.

For a standalone Lance SDK build, use `./pangrova-lance/bin/build-lance-ffi.sh`
from the repository root. This produces one sealed archive at
`pangrova-lance/target/<target>/release/liblance_c_ffi.a`; the pinned Rust
toolchain, lockfile, Lance C header and SDK fixtures live in `pangrova-lance/`.
The format-neutral transport crate and its C header are owned by
`pangrova-filesystem/pangrova-filesystem-native/`. They are built into the same
archive rather than linked as a second Rust library. CMake imports both headers
and verifies the archive receipt; Java SPI, JNI and the Velox execution bridge
retain their existing entry points.

Do not point `LANCE_FFI_PREFIX` at an old archive: the seal includes the source
layout, both headers and the canonical protocol inputs.

Within `pangrova-lance`, use the C header `include/lance_c_ffi.h` as the external
entry point and `src/ffi/` for its implementation. Start in `src/table/snapshot.rs`
for an immutable read session. Its index, maintenance and mutation submodules
stay attached to the same session so its ownership checks remain private.
Use `src/read/` for scans and Arrow output, `src/write/` for staging and candidate
preparation, and `src/blob/` for media contracts and ownership. Format-neutral
provider transport stays in the independent Native filesystem module; the
Lance-specific adapters are in `src/storage/`. Production behavior belongs
under these domains; SDK-only fixtures live in `sdk-tests/` and are admitted by
the separate qualification module.

Both Maven and Native function-contract generators require Python 3.10+. Ensure
`python3` on `PATH` selects that interpreter, including test subprocesses. Set
`-Dpangrova.function-contract.python=/absolute/path/to/python3` for Maven,
`PANGROVA_FUNCTION_CONTRACT_PYTHON` for Native bootstrap, or
`Python3_EXECUTABLE` for CMake when necessary. The Lance FFI archive is verified
against its pinned source, protocol, header and dependency provenance. Verification
reads the symbol table of the entire archive. The pinned Rust toolchain installs
`llvm-tools-preview` to inspect its own bitcode with the matching `llvm-nm`. A host verifying a prebuilt archive can supply a compatible
`llvm-nm` or `nm` on its executable path. An unreadable member fails verification.
Rebuild it when inputs change, rather than reusing an incompatible archive.
Build the `pangrova_lance_fixture_tool` target for the Java Meta-native Lance
dataset tests; set `-Dpangrova.lance.fixture.tool` if using a separate build directory.
On macOS, CMake checks that standalone Clang can link the C++ memory resource
used by the Worker artifact cache. If the system library lacks that symbol, the
build verifies and links the libc++ installed with the selected compiler.

For process startup follow the [configured standalone quickstart](../getting-started/quickstart.md).

The Velox source changes live in `pangrova-velox/patches/velox-runtime.json`
and its ordered patch files. The manifest pins the upstream commit and records
ownership, prerequisites, tests and removal conditions. QueryConfig declarations
serve both exchange and function binding. Edit each source in its owning patch.
Update the part digest and the manifest and combined SHA-256 values in
`dependency-versions.txt` together. The regular, ASan and Docker builds assemble
the same bytes in the build directory. To check the series before building, run
`python3 pangrova-velox/bin/materialize-velox-patch.py /tmp/velox-review.patch`.
When patch bytes or generator inputs change, rebuild the archive and verify
its linked identity with `CanonicalFunctionProvenanceTest.py`.

### 1.3 Matching AddressSanitizer Dependencies

ASan must use one compiler and a matching instrumented dependency cohort. Using
Release RE2/gRPC/Flight with ASan Abseil can change inline hash-table layouts even
when the headers and dependency versions match. A successful link is insufficient;
the native configure executes the canonical RE2 template/regex admission check.

Linux CI builds the instrumented dependencies in one job and compiles and tests
Pangrova in a second job. Each job has its own GitHub-hosted runner time budget.
The second job reinstalls Velox's system packages and verifies the same-run
artifact checksum, revision, compiler, and runtime libraries before restoring
the ASan dependency cohort. UBSan builds and tests in a single job.

After the regular bootstrap has fetched the pinned sources, build the separate
sanitizer dependencies and explicitly select them. Run from the repository root:

```bash
source "$HOME/.pangrova/env.sh"
./pangrova-velox/bin/setup-native-asan-env.sh
source "$HOME/.pangrova/asan-env.sh"
cmake --preset dev-asan -S pangrova-velox \
  -DPANGROVA_DEPS_PREFIX="$PANGROVA_DEPS_PREFIX" \
  -DCMAKE_PREFIX_PATH="$PANGROVA_DEPS_PREFIX" \
  -DVELOX_BUILD_DIR="$VELOX_BUILD_DIR" \
  -DArrow_DIR="$Arrow_DIR" \
  -DARROW_FLIGHT_HOME="$ARROW_FLIGHT_HOME" -UARROW_FLIGHT_LIB \
  -Dre2_DIR="$re2_DIR" -DgRPC_DIR="$gRPC_DIR" \
  -DProtobuf_DIR="$Protobuf_DIR" -Dabsl_DIR="$absl_DIR" \
  -DPANGROVA_ASAN_PROTOBUF_LIB="$PANGROVA_ASAN_PROTOBUF_LIB"
cmake --build pangrova-velox/build-asan --parallel 2
ctest --test-dir pangrova-velox/build-asan --output-on-failure
```

The bootstrap reconfigures and incrementally builds the actual pinned sources;
cached package presence is not provenance. An existing CMake cache retains package
paths, so the explicit arguments above matter when changing cohorts. Flight
admission rejects a cached library outside the selected package prefix. Cross-built
RE2 admission requires a real target emulator. A bootstrap/configure pass is not an
ASan test pass; retain the original leak/error checks and report platform/runtime
failures accurately.

If an upstream source download is unavailable, Arrow's official `ARROW_LZ4_URL`
and `ARROW_ZSTD_URL` environment variables may select an existing source archive
(including a `file://` URL). Verify its SHA-256 against the matching SDK Arrow
source's `cpp/thirdparty/versions.txt` first; Arrow's ExternalProject also retains
its mandatory hash check. Rebuild the codec from this source with ASan. A cached
Release codec library is not an acceptable replacement. Do not change codec
versions, disable compression, or edit generated download scripts to pass setup.

### 1.4 IDE and cleanup

Import the actual Maven modules with JDK 17, follow repository Checkstyle
and SpotBugs, and select a real server role for local debugging. Clean ephemeral
artifacts before completing work:

```bash
.pangrova/scripts/clean-dev-artifacts.sh
.pangrova/scripts/check-dev-artifacts.sh
```

The optional --all also removes build outputs; use it deliberately.

## 2. Module Development Guide

Follow `.pangrova/modules.yaml` and the engineering rules for module ownership,
API packages, lifecycle responsibility, names, and dependency direction.
Do not add parallel implementations or wrappers that bypass an existing
authority. Explain key invariants and validate the affected caller chain.

## 3. Connector Development Guide

Start from the real [Connector SPI](../architecture/connectors.md) and
[connector overview](../getting-started/connectors/index.md). Review the
[Iceberg](https://github.com/pangrova-io/pangrova/tree/main/pangrova-connector/pangrova-connector-iceberg),
[Paimon](https://github.com/pangrova-io/pangrova/tree/main/pangrova-connector/pangrova-connector-paimon),
and [Lance](https://github.com/pangrova-io/pangrova/tree/main/pangrova-connector/pangrova-connector-lance)
implementations for actual metadata, split and write contracts. The factory
declares name, API version, roles, configuration validation and creation.

## 4. Connector Development Quickstart

1. Add the format artifact under `pangrova-connector/`, the parent reactor,
   and the owning module manifest. Update the generated ownership baseline
   through the repository's gate.
2. Implement the actual API and register the factory under the module's
   own `src/main/resources/META-INF/services/`. Reuse the existing metadata,
   filesystem, session, and publication contracts.
3. Add real conformance and integration tests for eligible and rejected features,
   exact reads, commits, and abort/recovery. After installing reactor dependencies,
   the existing Iceberg TCK illustrates the command:

```bash
mvn -q -pl pangrova-connector/pangrova-connector-iceberg \
  -Dtest=IcebergConnectorTckTest -DfailIfNoTests=true \
  -Dsurefire.failIfNoSpecifiedTests=true test
```

Report executed/skipped counts and actual prerequisite failures.
Register catalogs using the [catalog management guide](../getting-started/catalogs/catalog-management.md);
automatic startup registration is not a blanket current feature.

## 5. Testing Standards

Follow the [testing guide](testing.md). Use real collaborators or deterministic
small fakes for unit contracts, real services for integration and E2E, and no
mock frameworks.

## 6. Code Submission Conventions

Use scoped Conventional Commits. Document the root cause, precise changes,
actual tests, remaining limitations, and affected user documentation.

## 7. Debugging Tips

Use the configured Coordinator, Worker or standalone launchers in `bin/`.
Their role assembly supplies the runtime classpath; a thin domain JAR is not
an executable process. Use local IDE diagnostics, the runtime logback template,
and the actual owning query/attempt profiles. For main CI failures inspect
the exact Main CI failure diagnostics run and its first failed job.

## 8. Observability Integration

Use supplied metrics/tracing providers, bounded dimensions and actual query,
task and tenant correlation; close spans with their lifecycle.
See [observability](../architecture/observability.md).

## Appendix: Native E2E prerequisites

The [build pipeline rule](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/build-pipeline.md)
owns immutable fixture preparation, Native packaging and independent-process
selection. See also the [real SQL and Native regression prerequisite](../testing/tpc-benchmark-methodology.md#real-sqlnative-regression-prerequisite).
A unit pass or a build does not qualify distributed execution.
