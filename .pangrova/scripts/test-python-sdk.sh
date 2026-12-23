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
pytorch_cpu=https://download.pytorch.org/whl/cpu

# CI must not inherit mixed dependency indexes from developer/global settings.
# Standard dependencies and build requirements use PyPI. Only the exact
# official PyTorch CPU wheel uses its separate publisher index.
run_pip() {
    PIP_CONFIG_FILE=/dev/null "$1" -m pip --isolated "${@:2}"
}

create_venv() {
    "$python" -m venv "$1"
    run_pip "$1/bin/python" install --index-url "$pypi" --only-binary=:all: "pip==$pip_version"
}

run_contract_tests() {
    local executable="$1"
    shift
    local -a interpreter_flags=()
    if [[ "${1:-}" == -I ]]; then
        interpreter_flags=(-I)
        shift
    fi
    "$executable" "${interpreter_flags[@]}" "$root/.pangrova/scripts/run_python_sdk_contracts.py" \
        "$sdk/tests" "$sdk/acceptance" "$@"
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
assert importlib.util.find_spec("jax") is None
assert importlib.util.find_spec("pyarrow") is None
assert importlib.util.find_spec("numpy") is None
with Client("https://localhost:1"):
    pass
assert all(name not in sys.modules for name in ("torch", "jax", "pyarrow", "numpy"))
print("Standard-library installed SDK verified without optional packages")
PY

create_venv "$work/flight"
flight="$work/flight/bin/python"
# Dense numeric training examples exercise NumPy as an application-side test
# dependency; PyArrow's wheel does not require it. Let pip resolve a compatible
# NumPy 2.x release for each interpreter without changing the SDK's dependencies.
run_pip "$flight" install --index-url "$pypi" 'pyarrow==20.0.0' 'numpy>=2,<3'
# The public FILE media round trips are required in both interpreters. Keep
# these application-side fixture decoders out of the published SDK wheel.
run_pip "$flight" install --index-url "$pypi" --only-binary=:all: \
    'Pillow==12.2.0' 'tifffile==2025.5.10' 'pydicom==3.0.1' 'mcap-ros2-support==0.5.5' \
    'fzi-aura==1.0.2'
for tool in ffmpeg tesseract pdftoppm; do
    command -v "$tool" >/dev/null || { echo "Required media fixture tool missing: $tool" >&2; exit 1; }
done
tesseract --list-langs 2>/dev/null | grep -qx eng \
    || { echo "Required OCR English language data missing" >&2; exit 1; }
# The real external training-framework contract runs in both source and
# installed-wheel suites. These are application-side test dependencies only.
# Resolve the CPU wheel's standard dependencies separately; never install
# accelerator distributions from PyPI or mix candidate indexes.
run_pip "$flight" install --index-url "$pypi" --only-binary=:all: \
    'jax[cpu]==0.4.38' 'filelock' 'typing-extensions>=4.8' 'networkx' \
    'jinja2' 'fsspec' 'sympy==1.13.1' 'setuptools'
run_pip "$flight" install --index-url "$pytorch_cpu" --only-binary=:all: --no-deps 'torch==2.5.1+cpu'
run_pip "$flight" check
"$flight" -I - <<'PYTHON'
import jax
import torch

assert jax.__version__ == "0.4.38"
assert jax.devices("cpu")
assert torch.__version__ == "2.5.1+cpu" and torch.version.cuda is None
assert torch.ones((1,)).device.type == "cpu"
print(f"Real CPU framework runtimes: JAX {jax.__version__}; PyTorch {torch.__version__}")
PYTHON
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

# Official LeRobot 0.7.1 requires Python >=3.12, Arrow >=21 and Torch >=2.7.
# Do not upgrade the SDK's pinned Arrow/CPU-framework test environment just to
# make the independent application example install. The mandatory 3.12
# matrix member executes the exact same LeRobot case from source and wheel.
if "$flight" -c 'import sys; sys.exit(sys.version_info[:2] != (3, 12))'; then
    create_venv "$work/robot"
    robot="$work/robot/bin/python"
    run_pip "$robot" install --index-url "$pytorch_cpu" --only-binary=:all: --no-deps \
        'torch==2.8.0+cpu' 'torchvision==0.23.0+cpu'
    run_pip "$robot" install --index-url "$pypi" --only-binary=:all: \
        'lerobot[dataset]==0.7.1' 'pyarrow==27.0.0' 'av==15.1.0' 'torchcodec==0.6.0'
    run_pip "$robot" check
    "$robot" -I - <<'PYTHON'
import importlib.metadata as metadata
import torch
import torchvision

assert metadata.version("lerobot") == "0.7.1"
assert torch.__version__ == "2.8.0+cpu" and torch.version.cuda is None
assert torchvision.__version__ == "0.23.0+cpu"
PYTHON
    PYTHONPATH="$sdk/src" HF_HUB_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
        run_contract_tests "$robot" --robot-only
    # The published base wheel has no Arrow constraint; the independent
    # application owns Arrow 27 in this environment. SDK Arrow 20 stays tested.
    run_pip "$robot" install --index-url "$pypi" --no-deps "$wheel"
    run_pip "$robot" check
    HF_HUB_OFFLINE=1 HF_DATASETS_OFFLINE=1 run_contract_tests "$robot" -I --robot-only
fi

# Export only the wheel whose installed contracts have just passed.
if [[ -n "${PANGROVA_TESTED_WHEEL_DIR:-}" ]]; then
    mkdir "$PANGROVA_TESTED_WHEEL_DIR"
    cp "$wheel" "$PANGROVA_TESTED_WHEEL_DIR/"
fi
