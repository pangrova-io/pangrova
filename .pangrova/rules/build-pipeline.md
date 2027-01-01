# Build pipeline

Run commands from the repository root. Use JDK 17 for the product and
SpotBugs, JDK 21 for Checkstyle, Maven 3.9+, Python 3.11+, Docker for
container suites, and the pinned Rust and C++20 toolchains for Native work.
Match `JAVA_HOME` with `PATH`. Use only the commands relevant to the change.

## Choose one Java check for the question

Set `module=pangrova-testing/pangrova-testing-kit` for these examples.

| Need | Command |
|---|---|
| Compile only, including changed dependencies | `mvn -pl "$module" -am test-compile` |
| One test with current upstream artifacts installed | `mvn -pl "$module" -Dtest=RegressionSelectionTest -Dsurefire.failIfNoSpecifiedTests=true test` |
| Module and upstream tests | `mvn -pl "$module" -am test` |
| Style review (JDK 21) | `mvn -pl "$module" checkstyle:check` |
| Static analysis (JDK 17) | `mvn -pl "$module" -am verify -Pspotbugs-analysis -DskipTests` |

Maven test already compiles the selected reactor. For live MetaServer tests,
build the matching server once and pass its absolute executable path with
`-Dpangrova.meta.server.bin="$META_SERVER_BIN"`. Export
`PANGROVA_REQUIRE_META_INTEROP=1` to fail on missing interoperability inputs.

## Native

Start a fresh setup with `pangrova-velox/bin/build-native.sh`. For incremental
work, reuse the build directory and reconfigure only when inputs change.

```bash
source "${PANGROVA_HOME:-$HOME/.pangrova}/env.sh"
./pangrova-lance/bin/build-lance-ffi.sh
cmake --preset dev-release -S pangrova-velox
cmake --build pangrova-velox/build --parallel
python3 pangrova-velox/bin/run-native-tests.py -- --no-tests=error
./pangrova-velox/bin/package-native-lib.sh
```

Append `-R <pattern>` to select CTest cases. Reuse a prepared Java fixture
only with identical inputs. For sanitizer builds use the matching presets,
instrumented dependencies and runner options in
[native-sanitizer.yml](../../.github/workflows/native-sanitizer.yml).

## Full chain

Follow [production-regression](../../.github/workflows/ci.yml) for the exact
artifact inputs and test selections. Build and test Native, stage the matching
classifier and JNI bytes, and install the current reactor for process tests.
Verify the image and runtime provenance. Provision the immutable model fixture,
capture Worker capabilities and run the full reactor once. Run isolated owner
suites and the linked OSS checks separately. Preserve failures and evidence.
See [testing](testing.md) for coverage boundaries.
