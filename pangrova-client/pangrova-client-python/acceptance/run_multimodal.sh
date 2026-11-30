#!/usr/bin/env bash
# Fresh installed SDK wheel against an independently deployed same-source P2 pilot.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
package="$(cd "$here/.." && pwd)"
root="$(git -C "$package" rev-parse --show-toplevel)"
if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
    printf '%s\n' "Usage: run_multimodal.sh --stage C.S.STAGE --destination C.S.TABLE [--destination-id UUID]" \
        "  --run-id UUID --overwrite-import-id UUID --model NAME --qualification PATH" \
        "  --deployment-evidence PATH --upload-host HTTPS_HOST --worker-log WORKER_ID=/path/to/log ..." \
        "This is a strict live acceptance gate, not a fixture simulation. See multimodal-pilot.md."
    exit 0
fi
: "${PANGROVA_URL:?Set the authenticated test Coordinator origin}"
if [[ -n "$(git -C "$root" status --porcelain --untracked-files=normal)" ]]; then
    printf '%s\n' "A clean, committed same-source checkout is required" >&2
    exit 1
fi
export PANGROVA_ACCEPTANCE_REVISION
PANGROVA_ACCEPTANCE_REVISION="$(git -C "$root" rev-parse HEAD)"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
"${PYTHON:-python3}" -m venv "$work/venv"
python="$work/venv/bin/python"
"$python" -m pip wheel --no-deps --wheel-dir "$work/wheel" "$package"
wheels=("$work"/wheel/*.whl)
[[ "${#wheels[@]}" == 1 && -f "${wheels[0]}" ]]
"$python" -m pip install "${wheels[0]}[pytorch]"
"$python" -m pip check
"$python" -I -c 'import importlib.metadata as m; import pangrova, torch, pyarrow; print("Installed wheel:", m.version("pangrova"), "PyTorch:", torch.__version__, "PyArrow:", pyarrow.__version__)'
"$python" -I "$here/multimodal.py" "$@"
