#!/usr/bin/env bash
# Separate from Native/PG/core SDK CI, never measures production availability.
set -euo pipefail
[[ $# == 1 ]] || { echo 'Usage: test-python-ecosystem-wheel.sh ray|daft' >&2; exit 2; }
case "$1" in
  ray) framework='ray[data,train]==2.60.1' ;;
  daft) framework='daft[ray]==0.7.26' ;;
  *) echo 'Unknown ecosystem adapter' >&2; exit 2 ;;
esac
adapter="$1"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
sdk='pangrova-client/pangrova-client-python'
sibling="pangrova-client/pangrova-$adapter"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
python="${PYTHON:-python3}"
# Use the verified Git checkout, not ignored local build/egg-info artifacts.
git -C "$root" archive HEAD "$sdk" "$sibling" | tar -xf - -C "$work"
"$python" -m venv "$work/env"
env_python="$work/env/bin/python"
pypi=https://pypi.org/simple
run_pip() {
    PIP_CONFIG_FILE=/dev/null "$env_python" -m pip --isolated "$@"
}
run_pip install --index-url "$pypi" --only-binary=:all: 'pip==26.3'
mkdir "$work/core-wheel" "$work/adapter-wheel"
run_pip wheel --index-url "$pypi" --no-deps --wheel-dir "$work/core-wheel" "$work/$sdk"
run_pip wheel --index-url "$pypi" --no-deps --wheel-dir "$work/adapter-wheel" "$work/$sibling"
core=("$work/core-wheel/"*.whl)
plug=("$work/adapter-wheel/"*.whl)
[[ ${#core[@]} == 1 && -f "${core[0]}" && ${#plug[@]} == 1 && -f "${plug[0]}" ]]
# Resolve both local project wheels in one invocation; exact published framework
# and Arrow are independent of any native service. No private or mixed indexes.
extra_framework=()
if [[ "$adapter" == daft ]]; then
    # Resolve exact compatible Ray in the same transaction; never download
    # an unconstrained version and then downgrade it.
    extra_framework=('ray[data,client]==2.59.0')
fi
run_pip install --index-url "$pypi" --only-binary=:all: \
    "${core[0]}[arrow]" "${plug[0]}" "$framework" 'pyarrow==20.0.0' "${extra_framework[@]}"
if [[ "$adapter" == ray ]]; then
    # Train qualification is additional application-side CPU test software,
    # never a required core or pangrova-ray runtime dependency.
    run_pip install --index-url "$pypi" --only-binary=:all: \
        'filelock' 'typing-extensions>=4.8' 'networkx' 'jinja2' 'fsspec' 'sympy==1.13.1' 'setuptools'
    run_pip install --index-url 'https://download.pytorch.org/whl/cpu' --only-binary=:all: --no-deps 'torch==2.5.1+cpu'
fi
run_pip check
run_pip list --format=freeze
mkdir "$work/contracts"
cp -a "$work/$sibling/tests/." "$work/contracts/"
# Share only the original test fixture, not any SDK implementation source.
cp "$work/$sdk/tests/stage_output_fixture.py" "$work/contracts/"
cp "$work/$sdk/tests/ecosystem_tls_worker.py" "$work/contracts/"
cp "$work/$sdk/tests/ecosystem_typed_fixture.py" "$work/contracts/"
cp "$work/$sdk/tests/ecosystem_file_driver_fixture.py" "$work/contracts/"
cp "$work/$sdk/tests/ecosystem_arrow_oracle.py" "$work/contracts/"
if [[ "$adapter" == ray ]]; then
    cp "$work/$sibling/acceptance/ray_train_inference.py" "$work/contracts/"
else
    cp "$work/$sibling/acceptance/daft_runtime.py" "$work/contracts/"
fi
if [[ "$adapter" == ray || "$adapter" == daft ]]; then
    # Preserve original protocol fixture without importing source SDK or
    # discovering unrelated core unittest methods in the sibling lane.
    tls='pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls'
    git -C "$root" archive HEAD "$tls/localhost-cert.pem" "$tls/localhost-key.pem" |
        tar -xf - -C "$work"
    mkdir -p "$work/ray-fixture/tls"
    cp "$work/$sdk/tests/test_dataset_client.py" "$work/ray-fixture/"
    cp "$work/$sdk/tests/test_client.py" "$work/ray-fixture/"
    cp "$work/$tls/localhost-cert.pem" "$work/$tls/localhost-key.pem" "$work/ray-fixture/tls/"
    export PANGROVA_RAY_TLS_FIXTURE_DIR="$work/ray-fixture"
    export PANGROVA_DAFT_TLS_FIXTURE_DIR="$work/ray-fixture"
fi
# Do not leave any adapter source tree beside the actual executed tests.
cd "$work"
PANGROVA_INSTALLED_WHEEL_TEST=1 "$env_python" -I \
    "$root/.pangrova/scripts/run_python_ecosystem_contracts.py" "$adapter" "$work/contracts"
