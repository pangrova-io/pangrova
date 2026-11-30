#!/usr/bin/env bash
# Fresh installed SDK wheel against an independently deployed same-source storage pilot.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
package="$(cd "$here/.." && pwd)"
root="$(git -C "$package" rev-parse --show-toplevel)"
if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
    printf '%s\n' "Usage: run_multimodal.sh --stage C.S.STAGE --stage-id UUID --destination C.S.TABLE --destination-id UUID" \
        "  --run-id UUID --overwrite-import-id UUID" \
        "  --deployment-evidence PATH --upload-host HTTPS_HOST --worker-origin HTTPS_ORIGIN [--metrics PATH]" \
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
# Ignore artifacts left by an earlier local wheel build.
"$python" -c 'import shutil,sys; shutil.copytree(sys.argv[1],sys.argv[2],ignore=shutil.ignore_patterns("build","dist","*.egg-info","__pycache__","*.pyc"))' "$package" "$work/source"
"$python" -m pip wheel --no-deps --wheel-dir "$work/wheel" "$work/source"
wheels=("$work"/wheel/*.whl)
[[ "${#wheels[@]}" == 1 && -f "${wheels[0]}" ]]
"$python" -m pip install "${wheels[0]}[arrow]"
"$python" -m pip check
"$python" -I -c 'import importlib.metadata as m; import pangrova, pyarrow; print("Installed wheel:", m.version("pangrova"), "PyArrow:", pyarrow.__version__)'
"$python" -I "$here/multimodal.py" "$@"
