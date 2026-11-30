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

"$python" -m venv "$work/base"
base="$work/base/bin/python"
# Build from the exact checkout; no prior source wheel or package is reused.
"$base" -m pip wheel --no-deps --wheel-dir "$work/wheel" "$sdk"
wheels=("$work"/wheel/*.whl)
[[ "${#wheels[@]}" == 1 && -f "${wheels[0]}" ]]
wheel="${wheels[0]}"

"$base" -m pip install --no-deps "$wheel"
"$base" -m pip check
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

"$python" -m venv "$work/flight"
flight="$work/flight/bin/python"
# Use the official pinned CPU build, not the default GPU dependency chain.
# Separate the index selection from all other SDK dependency resolution.
"$flight" -m pip install --index-url https://download.pytorch.org/whl/cpu 'torch==2.5.1+cpu'
"$flight" -m pip install 'pyarrow==20.0.0'
# No SDK is installed yet: test the exact source (including spawned torch workers).
PYTHONPATH="$sdk/src" run_contract_tests "$flight"

# Exercise dependency metadata and run the same suite from the installed wheel.
"$flight" -m pip install "$wheel[pytorch]"
"$flight" -m pip check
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
