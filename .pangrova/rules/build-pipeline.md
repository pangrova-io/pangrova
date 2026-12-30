# Build pipeline

Run commands from the repository root. Use JDK 17 for the product and
SpotBugs, JDK 21 for Checkstyle, Maven 3.9+, Python 3.11+, Docker for
container suites, and the pinned Rust and C++20 toolchains for Native work.
Match `JAVA_HOME` with `PATH`. Use only the commands relevant to the change.

## Repository and Java

```bash
bash .pangrova/setup.sh --check
bash .pangrova/scripts/check-module-manifest.sh
python3 -B -m unittest discover -s .pangrova/scripts/tests -p 'test_*.py'
module=pangrova-testing/pangrova-testing-kit
mvn -pl "$module" -am test-compile
mvn -pl "$module" -Dtest=RegressionSelectionTest -DfailIfNoTests=true test
mvn -pl "$module" -am test
mvn -pl "$module" -am checkstyle:check
mvn -pl "$module" -am verify -Pspotbugs-analysis -DskipTests
```

Use `-am` when upstream artifacts have changed. Compilation and static
analysis cover different risks from test execution.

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
