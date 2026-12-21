#!/usr/bin/env bash
# Verifies that the committed module fact baseline matches the reactor and that
# every modular artifact declares an ownership entry.
#
# The Java gate (ModuleDependencyPropertyTest) is authoritative for policy and
# package ownership. This script fails fast in CI before the Maven reactor starts
# and catches a stale baseline when tests are skipped.
#
# Usage:  .pangrova/scripts/check-module-manifest.sh
# Exit:   0 = current, 1 = stale/missing declaration, 2 = environment error.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
GENERATOR="${ROOT_DIR}/.pangrova/scripts/generate-module-baseline.py"
MANIFEST="${ROOT_DIR}/.pangrova/modules.yaml"

if ! command -v python3 >/dev/null 2>&1; then
    echo "ERROR: python3 is required to verify the module baseline." >&2
    exit 2
fi
if [[ ! -f "${GENERATOR}" || ! -f "${MANIFEST}" ]]; then
    echo "ERROR: module manifest files are missing." >&2
    exit 2
fi

# The generator checks ownership against the same leaf set it uses for facts.
exec python3 "${GENERATOR}" --check
