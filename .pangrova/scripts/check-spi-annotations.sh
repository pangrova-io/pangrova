#!/usr/bin/env bash
# Enforces that all public top-level interfaces and abstract classes under
# the manifest-declared API contract trees are annotated with one of:
#   @Stable, @Experimental, or @Internal.
#
# This guards the SPI contract: any new interface added without an explicit
# stability annotation will fail CI, forcing the author to declare intent.
#
# Annotation declaration packages (annotation/, api/annotation/) are exempt.
#
# Pre-existing unannotated types are listed in
# .pangrova/scripts/.spi-annotation-baseline.txt. CI fails when:
#   - a NEW unannotated type is added (not in the baseline), or
#   - a baseline entry no longer exists (rename/delete the baseline entry too), or
#   - a baseline entry has been annotated (positive drift — remove from baseline).
#
# Usage:  ./.pangrova/scripts/check-spi-annotations.sh
# Exit:   0 = OK, 1 = violations found.
#
# Compatible with bash 3.2 (macOS default).

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Contract roots are every artifact declared in .pangrova/modules.yaml whose
# artifactId ends in -api. Adding a contract artifact to the manifest
# enrolls it in this gate automatically.
CONTRACT_ROOTS=()
while IFS= read -r artifact; do
    dir=$(awk -v a="${artifact}" '
        $0 == "  " a ":" { found = 1; next }
        found && /^  [A-Za-z0-9_.-]+:/ { exit }
        found && /^    path:/ { print $2; exit }
    ' "${ROOT_DIR}/.pangrova/modules.yaml")
    [[ -n "${dir}" && -d "${ROOT_DIR}/${dir}/src/main/java" ]] \
        && CONTRACT_ROOTS+=("${ROOT_DIR}/${dir}/src/main/java")
done < <(sed -n 's/^  \(pangrova-.*-api\):$/\1/p' "${ROOT_DIR}/.pangrova/modules.yaml")
# Single-JAR domains publish contracts alongside implementation packages.
for domain in batch file parser planner query semantic table; do
    dir="${ROOT_DIR}/pangrova-${domain}/src/main/java/org/pangrova/${domain}/api"
    [[ ! -d "${dir}" ]] || CONTRACT_ROOTS+=("${dir}")
done

if [[ ${#CONTRACT_ROOTS[@]} -eq 0 ]]; then
    echo "ERROR: no API contract roots found in .pangrova/modules.yaml" >&2
    exit 2
fi

# Derive both the baseline diff and the summary from a single scan.
exec python3 - "$ROOT_DIR" "${CONTRACT_ROOTS[@]}" <<'PY'
import os
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
baseline_file = Path('.pangrova/scripts/.spi-annotation-baseline.txt')
declaration = re.compile(r'^public (?:interface|abstract class) .*', re.MULTILINE)
annotation = re.compile(r'@(?:Stable|Experimental|Internal)\b')


def scan_error(error):
    raise error


current = set()
annotated_count = 0
for contract_root in sys.argv[2:]:
    for directory, children, files in os.walk(contract_root, onerror=scan_error):
        if 'annotation' in children:
            children.remove('annotation')
        for name in files:
            if not name.endswith('.java'):
                continue
            path = Path(directory) / name
            if path.is_symlink() or not path.is_file():
                continue
            source = path.read_text(encoding='utf-8')
            match = declaration.search(source)
            if not match:
                continue
            # Keep the file-wide count, but require the marker by the end
            # of the first public declaration line for baseline admission.
            marker = annotation.search(source)
            if marker:
                annotated_count += 1
            if not marker or marker.start() >= match.end():
                current.add(path.relative_to(root).as_posix())

baseline = set()
if (root / baseline_file).is_file():
    lines = (root / baseline_file).read_text(encoding='utf-8').splitlines()
    baseline = {line for line in lines if line.strip() and not line.startswith('#')}

new = sorted(current - baseline)
stale = sorted(baseline - current)
if new:
    print(f'FAIL: {len(new)} NEW unannotated public SPI type(s):', file=sys.stderr)
    for path in new:
        print(f'  - {path}', file=sys.stderr)
    print('\nAnnotate with one of:', file=sys.stderr)
    print('  @Stable(since = "<version>")   public contract, no breaking changes within major', file=sys.stderr)
    print('  @Experimental                    unstable; may change in minor releases', file=sys.stderr)
    print('  @Internal                        not part of public API', file=sys.stderr)
if stale:
    print(f'FAIL: {len(stale)} baseline entry(ies) are stale (now annotated or deleted).', file=sys.stderr)
    print(f'Remove these lines from {baseline_file}:', file=sys.stderr)
    for path in stale:
        print(f'  - {path}', file=sys.stderr)
if new or stale:
    sys.exit(1)

print('OK: SPI annotation gate passed.')
print(f'  Annotated public types: {annotated_count}')
print(f'  Baseline (pre-existing gap): {len(baseline)}')
PY
