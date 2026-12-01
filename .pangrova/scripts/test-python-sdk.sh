#!/usr/bin/env bash
# Permanent SDK contract checks: source, standard-library wheel and installed extras.
# A live independent Pangrova deployment has a separate acceptance driver.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
sdk="$root/pangrova-client/pangrova-client-python"
[[ -f "$sdk/pyproject.toml" && -d "$sdk/tests" ]]
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
python="${PYTHON:-python3}"
# The Python 3.10 ensurepip bundle can be much older than setup-python's pip.
# Pin the installer exercised by the matrix on both fresh virtual environments.
pip_version=26.3
pypi=https://pypi.org/simple

# CI must not inherit mixed dependency indexes from developer/global settings.
# All packages (including build requirements) use the standard package index.
run_pip() {
    PIP_CONFIG_FILE=/dev/null "$1" -m pip --isolated "${@:2}"
}

create_venv() {
    "$python" -m venv "$1"
    run_pip "$1/bin/python" install --index-url "$pypi" --only-binary=:all: "pip==$pip_version"
}

run_contract_tests() {
    # Discovery with zero tests, optional-dependency skips or missing suites
    # must not produce a successful required check.
    "$@" -c '
from pathlib import Path
import sys
import unittest

root = Path(sys.argv[1])
required = {"test_client.py", "test_flight.py", "test_sql.py",
            "test_dataset_client.py", "test_files.py", "test_stage.py"}
if not required <= {path.name for path in root.glob("test_*.py")}:
    raise SystemExit("Required SDK contract suites are missing")
acceptance = Path(sys.argv[2])
required_acceptance = {"test_multimodal_contract.py", "test_consumer_contract.py",
                       "test_file_consumer_contract.py"}
if not required_acceptance <= {path.name for path in acceptance.glob("test_*.py")}:
    raise SystemExit("Required acceptance fixture contract suites are missing")
suite = unittest.TestLoader().discover(str(root))
for name in sorted(required_acceptance):
    contracts = unittest.TestLoader().discover(str(acceptance), pattern=name)
    if not contracts.countTestCases():
        raise SystemExit("Required acceptance fixture contract suite is empty: " + name)
    suite.addTests(contracts)
if not suite.countTestCases():
    raise SystemExit("No SDK tests discovered")
result = unittest.TextTestRunner(verbosity=2).run(suite)
if not result.wasSuccessful() or result.skipped:
    raise SystemExit("SDK contract tests failed or skipped")
' "$sdk/tests" "$sdk/acceptance"
}

create_venv "$work/base"
base="$work/base/bin/python"
# Do not let ignored setuptools build/egg-info artifacts from an earlier
# local checkout contaminate the new wheel (including removed modules).
"$base" -c 'import shutil,sys; shutil.copytree(sys.argv[1],sys.argv[2],ignore=shutil.ignore_patterns("build","dist","*.egg-info","__pycache__","*.pyc"))' "$sdk" "$work/source"
run_pip "$base" wheel --index-url "$pypi" --no-deps --wheel-dir "$work/wheel" "$work/source"
wheels=("$work"/wheel/*.whl)
[[ "${#wheels[@]}" == 1 && -f "${wheels[0]}" ]]
wheel="${wheels[0]}"

run_pip "$base" install --index-url "$pypi" --no-deps "$wheel"
run_pip "$base" check
"$base" -I - <<'PY'
import importlib.util
import sys
from pangrova import Client

assert importlib.util.find_spec("torch") is None
assert importlib.util.find_spec("pyarrow") is None
with Client("https://localhost:1"):
    pass
assert "torch" not in sys.modules and "pyarrow" not in sys.modules
print("Standard-library installed SDK verified without optional packages")
PY

create_venv "$work/flight"
flight="$work/flight/bin/python"
run_pip "$flight" install --index-url "$pypi" 'pyarrow==20.0.0'
# No SDK is installed yet: test the exact source.
PYTHONPATH="$sdk/src" run_contract_tests "$flight"

# Exercise dependency metadata and run the same suite from the installed wheel.
run_pip "$flight" install --index-url "$pypi" "$wheel[arrow]"
run_pip "$flight" check
"$flight" -I - <<'PY'
import importlib.metadata as metadata
from pathlib import Path
import sys
import pangrova
import pyarrow

assert Path(pangrova.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
print(f"Installed SDK {metadata.version('pangrova')}; Arrow {pyarrow.__version__}")
PY
run_contract_tests "$flight" -I
