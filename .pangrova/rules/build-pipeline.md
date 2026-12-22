# Build Pipeline

This file owns build and test commands. `development.md` decides which ones a change
needs; `.github/workflows/ci.yml` owns the exact CI invocations and image provenance.

## Environment

Use the toolchain in `AGENTS.md`. Verify `java -version`, `mvn -version` and
`python3 --version` before diagnosing build failures. Point `JAVA_HOME` and
`PATH` at the same JDK. Local product builds target JDK 17. CI also exercises
JDK 21 compatibility. Keep personal paths, credentials, fixed host ports and
IDE state out of tracked files.

`setup-native-build-env.sh --check-tools` is the single toolchain contract: it
checks Rust, autotools, libtool, pkg-config, system OpenSSL/zlib headers on Linux,
and (on macOS) Homebrew and a Clang 15+ toolchain before any dependency build. The
bootstrap builds gRPC before Velox's own `setup-ubuntu.sh` runs, so OpenSSL and
zlib development headers must already be installed. That setup script also
installs a package-managed CMake shim; both bootstraps validate the CMake found at
startup and re-prepend its directory before configuring Velox, because a shim
without its Modules directory aborts configuration. CI jobs never install native prerequisites
ad hoc; they call `.github/actions/setup-native-build`, which installs that contract
on Ubuntu (build-essential, autotools, rustup with the channel pinned by
`pangrova-worker-native/lance-ffi/rust-toolchain.toml`) or reuses the macOS
image's tools and an installed Homebrew LLVM 15+ (installing only missing
formulae without upgrading bottles) and then runs `--check-tools`, so a missing
tool fails fast with its name. Keep the Velox pin in `dependency-versions.txt`
and the Rust toolchain pin aligned with the setup script when upgrading.

A cold dependency and Velox tree is about 30 GB, so CI frees preinstalled
toolchains on standard runners before building and caches four layers:
dependency archives, the `native-deps`/`deps-install` prefixes, the Velox build
layer (`_build/release/_deps`, `lib` and `CMakeCache.txt`), and the bounded
compiler cache (`~/.cache/ccache`). Keys are layered: archives by
`pangrova-worker-native/dependency-versions.txt`, prefixes by that lock plus the
toolchain action and `pangrova-worker-native/patches/*`, the Velox layer by the
lock, the patches and the function-selection contract, and ccache per commit
with a restore prefix, so a patch edit recompiles only patched translation
units. The whole `~/.pangrova/velox` tree must not be cached: it exceeds the
repository cache limit, and a restored cache must never contain partial
dependency checkouts (the setup script verifies each pinned revision).
`native-deps-baseline.yml` warms the same keys weekly and when the lock changes.

Maven resolves the official Apache Iceberg release pinned in the root POM.
The runtime CI gate checks publisher checksums without building the SDK from
source. All original connector regressions remain mandatory.

```bash
bash .pangrova/scripts/verify-iceberg-release.sh
```

## Java

Pick the command for the current stage. Both `test` and `verify` compile. Use
`-pl` alone for a focused test only with current upstream artifacts. When
upstream changes are pending, build them together with `-am`. Use JDK 21 for
Checkstyle and JDK 17 for product compilation, tests and SpotBugs/FindSecBugs.
Both static gates are required. The analysis-only command avoids replaying
tests and provides no test evidence. Substitute the affected module and test
in the example below. Choose only the applicable command.

```bash
module=pangrova-testing/pangrova-testing-kit
mvn -q -pl "$module" -am test-compile              # compilation only
mvn -q -pl "$module" -Dtest=RegressionSelectionTest -DfailIfNoTests=true test
mvn -q -pl "$module" -am test                      # module and upstream suites
mvn -q -pl "$module" -am checkstyle:check          # JDK 21 tool runtime only
mvn -q -pl "$module" -am verify -Pspotbugs-analysis -DskipTests  # JDK 17 analysis only
mvn -q -pl "$module" -am verify -Pcoverage          # optional JaCoCo diagnosis
mvn -q -DskipTests install                          # full reactor install
mvn -q test                                         # full reactor, daily selection
mvn -q -DskipTests package                          # package
```

## Native

For an initial setup, `./pangrova-worker-native/bin/build-native.sh` installs
the environment, configures, builds and packages. It does not run tests. For an
existing setup, activate it and use the individual steps below. Reconfigure
when inputs change. Reuse the build directory for incremental compilation.

```bash
source "${PANGROVA_HOME:-$HOME/.pangrova}/env.sh"
./pangrova-worker-native/bin/build-lance-ffi.sh    # required before every fresh configure; --all for all platforms
cmake --preset dev-release -S pangrova-worker-native
cmake --build pangrova-worker-native/build --parallel
python3 pangrova-worker-native/bin/run-native-tests.py -- --no-tests=error
```

For a targeted rerun, append `-R IcebergManifestEntryReaderTest` or the matching
CTest filter after `--no-tests=error`. If multiple runs need the same Java
fixture, invoke the runner once with `--prepare-java "$fixture"` using a new
directory outside the checkout. Pass `--prepared-java "$fixture"` before `--`
on subsequent runs. Reuse only in the same checkout with unchanged Java inputs,
dependencies and compiled classes. Preparation alone runs no tests.

The test runner prepares the Java fixture, starts and authenticates a fresh
PostgreSQL/Lance authority, owns its cleanup and forwards CTest options. Run CTest
directly only when you already own a live fixture and inject its socket/nonce
environment. Each run keeps full per-test output in the printed log directory's
`ctest.log`; the build-wide `LastTest.log` can be overwritten.

| Preset | Purpose | Build dir |
|---|---|---|
| `dev-release` | Release, tests and OTel on (recommended) | `build/` |
| `dev-debug` | Debug, tests and OTel on | `build/` |
| `dev-asan` | AddressSanitizer | `build-asan/` |
| `dev-msan` | MemorySanitizer | `build-msan/` |
| `dev-ubsan` | UndefinedBehaviorSanitizer | `build-ubsan/` |
| `ci-linux-x86_64`, `ci-osx-aarch64` | CI Release, tests off | `build-ci/` |

### Sanitizers

ASan builds reject uninstrumented dependencies, because mixed instrumentation can mask
or fabricate findings. Supply Velox, protobuf v25.3, Abseil and Folly (with
`FOLLY_LIBRARY_SANITIZE_ADDRESS=ON`) built with the same compiler and ASan:

```bash
export VELOX_BUILD_DIR=/path/to/asan/velox/build
cmake --preset dev-asan -S pangrova-worker-native \
  -DPANGROVA_ASAN_PROTOBUF_LIB=/path/to/asan/libprotobuf.a \
  -Dabsl_DIR=/path/to/asan/absl/lib/cmake/absl \
  -DPANGROVA_ASAN_FOLLY_PREFIX=/path/to/asan/folly/install
cmake --build pangrova-worker-native/build-asan --parallel
python3 pangrova-worker-native/bin/run-native-tests.py --build-dir pangrova-worker-native/build-asan
```

UBSan uses `dev-ubsan` and `--build-dir pangrova-worker-native/build-ubsan`. On macOS,
pass `CMAKE_PROJECT_folly_INCLUDE=<repo>/pangrova-worker-native/cmake/AsanFollyCompat.cmake`
to Folly's configure. On arm64 with Folly v2026.01.05.00 and LLVM 17.0.6, use
[the Darwin LLVM preparation script](../../pangrova-worker-native/bin/build-darwin-llvm-function-prefix.py)
and [the matching ASan Folly build script](../../pangrova-worker-native/bin/build-darwin-asan-folly.py).
Keep their output and qualification evidence in a separate build location; verify the
actual compiler and instrumented dependency cohort before using it. Qualification
applies to the measured artifact only.
The macOS gate runs `ASAN_OPTIONS=detect_leaks=0:halt_on_error=1` and does not qualify
LeakSanitizer; Linux ASan/LSan is a separate release gate. The runner rejects a
recoverable sanitizer diagnostic even when CTest succeeds.

### Packaging

```bash
./pangrova-worker-native/bin/package-native-lib.sh
# → pangrova-worker/src/main/resources/META-INF/native/{os}/{arch}/libpangrova_native.*
```

`-Pnative-runtime` consumes an installed platform classifier and does not rebuild it.
Install it from the same staged bytes (macOS arm64 shown; adjust classifier, OS,
architecture and filename elsewhere):

```bash
dir="$PWD/pangrova-worker/src/main/resources/META-INF/native/osx/aarch64"
mvn -q -pl pangrova-native-bundle -Dnative.platform.classifier=osx-aarch_64 \
  -Dnative.resource.os=osx -Dnative.resource.arch=aarch64 -Dnative.resource.dir="$dir" \
  -Dnative.library.path="$dir/libpangrova_native.dylib" clean install
```

The built library, staged resource and installed classifier must have the same
SHA-256. A normal reactor install skips the bundle and can leave an older classifier.

## Cross-Language Checks

Use these diagnostics selectively on the assembled runtime. When full
regression is planned, let it cover activation smoke. If diagnosing smoke
alone, supply the same runtime and fixture inputs as the production job.

```bash
./pangrova-worker-native/bin/package-native-lib.sh
mvn -q -pl pangrova-worker,pangrova-testing/pangrova-testing-integration-tests -am test
mvn -q -Pnative-runtime,full-regression -pl pangrova-testing/pangrova-testing-integration-tests \
  -Dtest=ActivationSmokeE2ETest -DfailIfNoTests=true test
```

## Full Chain

When required by `development.md`, run the chain on the assembled candidate
before the final commit. Follow artifact dependencies. A failed prerequisite
blocks its dependents while independent checks may continue.

1. `build-lance-ffi.sh`, then the `dev-release` build: zero errors and warnings.
2. Native tests: all pass.
3. Native ASan (and UBSan where selected): zero findings.
4. `package-native-lib.sh` and classifier install.
5. Install the current reactor artifacts for independent processes. With the
   classifier installed, use `mvn -q -Pnative-runtime -DskipTests install -pl '!pangrova-native-bundle'`.
6. Follow `production-regression` in `.github/workflows/ci.yml`. Use its
   same-source production image, runtime manifest, immutable AI fixture,
   Worker capability capture and complete `Run full regression` invocation.
   The reactor runs unit, integration, E2E and `ActivationSmokeE2ETest` together.
   Selecting the Maven profile alone does not provision those inputs.
7. Run each isolated selection in its own JVM. Use the complete class and method
   list, fixture inputs and flags from `Run isolated Native runtime owner E2E`
   in `.github/workflows/ci.yml`. Run the separately linked OSS selections via
   `.pangrova/scripts/run-oss-materialized-qualification.sh`. The
   `RegressionSelectionTest` suite checks these lists against the owner tags.

Report test counts for step 6 and each step 7 selection, including FAIL, SKIPPED and
BLOCKED results. Step 6 alone is incomplete. Routing
integration is not independent-process distributed evidence. CI additionally builds a
same-source production image in a separate hosted job. The full regression job
loads the digest-checked same-run artifact, verifies its image ID and source
revision, and stages the matching classifier and runtime manifest.
