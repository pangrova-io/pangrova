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
cpu_index=https://download.pytorch.org/whl/cpu

# CI must not inherit mixed dependency indexes from developer/global settings.
# Keep the vendor index restricted to one binary wheel; all other packages
# (including build requirements) are resolved on the standard package index.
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
            "test_training_client.py", "test_training_dataset.py"}
if not required <= {path.name for path in root.glob("test_*.py")}:
    raise SystemExit("Required SDK contract suites are missing")
suite = unittest.defaultTestLoader.discover(str(root))
if not suite.countTestCases():
    raise SystemExit("No SDK tests discovered")
result = unittest.TextTestRunner(verbosity=2).run(suite)
if not result.wasSuccessful() or result.skipped:
    raise SystemExit("SDK contract tests failed or skipped")
' "$sdk/tests"
}

create_venv "$work/base"
base="$work/base/bin/python"
# Build from the exact checkout; no prior source wheel or package is reused.
run_pip "$base" wheel --index-url "$pypi" --no-deps --wheel-dir "$work/wheel" "$sdk"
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
# Use the official pinned CPU build, not the default GPU dependency chain.
# Separate the index selection from all other SDK dependency resolution.
run_pip "$flight" download --index-url "$cpu_index" --no-deps --only-binary=:all: \
    --dest "$work/torch" 'torch==2.5.1+cpu'
torch_wheels=("$work"/torch/torch-*.whl)
[[ "${#torch_wheels[@]}" == 1 && -f "${torch_wheels[0]}" ]]
run_pip "$flight" install --index-url "$pypi" "${torch_wheels[0]}" 'pyarrow==20.0.0'
# No SDK is installed yet: test the exact source (including spawned torch workers).
PYTHONPATH="$sdk/src" run_contract_tests "$flight"

# Exercise dependency metadata and run the same suite from the installed wheel.
run_pip "$flight" install --index-url "$pypi" "$wheel[pytorch]"
run_pip "$flight" check
"$flight" -I - <<'PY'
import importlib.metadata as metadata
from pathlib import Path
import sys
import pangrova
import pyarrow
import torch

assert Path(pangrova.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
print(f"Installed SDK {metadata.version('pangrova')}; Arrow {pyarrow.__version__}; torch {torch.__version__}")
PY
run_contract_tests "$flight" -I
