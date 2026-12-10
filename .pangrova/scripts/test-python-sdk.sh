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
    "$@" "$root/.pangrova/scripts/run_python_sdk_contracts.py" "$sdk/tests" "$sdk/acceptance"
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
assert importlib.util.find_spec("numpy") is None
with Client("https://localhost:1"):
    pass
assert "torch" not in sys.modules and "pyarrow" not in sys.modules and "numpy" not in sys.modules
print("Standard-library installed SDK verified without optional packages")
PY

create_venv "$work/flight"
flight="$work/flight/bin/python"
# Dense numeric training examples exercise NumPy as an application-side test
# dependency; PyArrow's wheel does not require it. Let pip resolve a compatible
# NumPy 2.x release for each interpreter without changing the SDK's dependencies.
run_pip "$flight" install --index-url "$pypi" 'pyarrow==20.0.0' 'numpy>=2,<3'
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
