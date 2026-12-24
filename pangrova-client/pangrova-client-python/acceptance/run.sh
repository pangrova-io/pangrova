#!/usr/bin/env bash
# Build and install a fresh wheel, then execute the live acceptance driver.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
package="$(cd "$here/.." && pwd)"
root="$(git -C "$package" rev-parse --show-toplevel)"

driver=live.py
if [[ "${1:-}" == --consumer ]]; then
    driver=consumer.py
    shift
elif [[ "${1:-}" == --large-file ]]; then
    driver=file_consumer.py
    shift
elif [[ "${1:-}" == --fixed-tensor ]]; then
    driver=fixed_tensor.py
    shift
elif [[ "${1:-}" == --managed-blob ]]; then
    driver=managed_blob.py
    shift
elif [[ "${1:-}" == --catalog-references ]]; then
    driver=catalog_references.py
    shift
elif [[ "${1:-}" == --query-cancellation ]]; then
    driver=query_cancellation.py
    shift
elif [[ "${1:-}" == --rgbd-retrieval ]]; then
    driver=rgbd_retrieval.py
    shift
elif [[ "${1:-}" == --torch-rank-contract ]]; then
    driver=torch_rank_contract.py
    shift
fi
if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
    printf '%s\n' "Run from a committed same-revision SDK checkout and an independent Pangrova acceptance deployment." \
        "Usage: run.sh --catalog NAME --schema NAME --source-table NAME --snapshot-token TOKEN" \
        "              --cancel-query-file PATH --deployment-evidence PATH [--retention-hours HOURS]" \
        "High-volume gate: run.sh --consumer --catalog NAME --schema NAME --source-table NAME --snapshot-token TOKEN" \
        "              --dataset-name NAME --dataset-version N --rows N --payload-bytes N --rss-limit-mib N" \
        "              --deployment-evidence PATH --metrics NEW_PATH [--arrow-only | --child-rss-limit-mib N]" \
        "Large FILE gate: run.sh --large-file --version-receipt PATH --expected-sha256 HEX --max-bytes N" \
        "              --worker-origin HTTPS_ORIGIN --rss-limit-mib N --timeout-seconds N" \
        "              --deployment-evidence PATH --metrics NEW_PATH" \
        "Iceberg reference comparison: run.sh --catalog-references PINNED_ID CURRENT_ID" \
        "Isolated seeded sensor deployment: run.sh --rgbd-retrieval WORKER_ORIGINS_CSV" \
        "Local external PyTorch rank/restart gate: run.sh --torch-rank-contract" \
        "Credentials, TLS, fixture and offline PyTorch wheelhouse: see docs/getting-started/clients/python-acceptance.md."
    exit 0
fi
if [[ "$driver" == torch_rank_contract.py ]]; then
    [[ "$#" == 0 ]]
else
    : "${PANGROVA_URL:?Set the authenticated test Coordinator origin}"
fi
if [[ -n "$(git -C "$root" status --porcelain --untracked-files=normal)" ]]; then
    printf '%s\n' "A clean, committed same-source checkout is required" >&2
    exit 1
fi
torch_required=false
if [[ "$driver" == torch_rank_contract.py ]]; then
    torch_required=true
elif [[ "$driver" == consumer.py ]]; then
    torch_required=true
    for argument in "$@"; do
        if [[ "$argument" == --arrow-only ]]; then
            torch_required=false
        fi
    done
fi
if [[ "$torch_required" == true ]]; then
    : "${PANGROVA_ACCEPTANCE_TORCH_WHEELHOUSE:?Provide an approved offline PyTorch dependency wheelhouse}"
    : "${PANGROVA_ACCEPTANCE_TORCH_VERSION:?Provide the exact PyTorch wheel version}"
    [[ -d "$PANGROVA_ACCEPTANCE_TORCH_WHEELHOUSE" ]]
    [[ "$PANGROVA_ACCEPTANCE_TORCH_VERSION" =~ ^[0-9][0-9A-Za-z.+_-]*$ ]]
fi
export PANGROVA_ACCEPTANCE_REVISION
PANGROVA_ACCEPTANCE_REVISION="$(git -C "$root" rev-parse HEAD)"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
"${PYTHON:-python3}" -m venv "$work/venv"
python="$work/venv/bin/python"
# Ignore artifacts left by an earlier local wheel build.
"$python" -c 'import shutil,sys; shutil.copytree(sys.argv[1],sys.argv[2],ignore=shutil.ignore_patterns("build","dist","*.egg-info","__pycache__","*.pyc"))' "$package" "$work/source"
"$python" -m pip wheel --no-deps --wheel-dir "$work/wheel" "$work/source"
wheels=("$work"/wheel/*.whl)
[[ "${#wheels[@]}" == 1 && -f "${wheels[0]}" ]]
export PANGROVA_ACCEPTANCE_WHEEL_SHA
PANGROVA_ACCEPTANCE_WHEEL_SHA="$("$python" -c 'import hashlib, pathlib, sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "${wheels[0]}")"
if [[ "$driver" == file_consumer.py ]]; then
    "$python" -m pip install --no-deps "${wheels[0]}"
elif [[ "$driver" == fixed_tensor.py ]]; then
    "$python" -m pip install "${wheels[0]}[tensor]"
else
    "$python" -m pip install "${wheels[0]}[arrow]"
fi
if [[ "$torch_required" == true ]]; then
    "$python" -m pip install --no-index --find-links "$PANGROVA_ACCEPTANCE_TORCH_WHEELHOUSE" "torch==$PANGROVA_ACCEPTANCE_TORCH_VERSION"
fi
"$python" -m pip check
if [[ "$driver" == file_consumer.py ]]; then
    "$python" -I -c 'import importlib.metadata as m; import pangrova; print("Installed base wheel:", m.version("pangrova"))'
else
    "$python" -I -c 'import importlib.metadata as m; import pangrova, pyarrow; print("Installed wheel:", m.version("pangrova"), "PyArrow:", pyarrow.__version__)'
fi
printf '%s\n' "Installed wheel SHA-256: $PANGROVA_ACCEPTANCE_WHEEL_SHA"
# -I prevents caller PYTHONPATH or user-site import shadowing. The driver's
# imports resolve against the installed wheel only.
if [[ "$driver" != live.py ]]; then
    # Only the committed acceptance script directory is added for reusable
    # contract helpers; it is not the SDK's src directory.
    "$python" -I -c 'from pathlib import Path; import runpy, sys; script = Path(sys.argv[1]); sys.path.insert(0, str(script.parent)); sys.argv = sys.argv[1:]; runpy.run_path(str(script), run_name="__main__")' "$here/$driver" "$@"
else
    "$python" -I "$here/live.py" "$@"
fi
