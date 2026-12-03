#!/usr/bin/env bash
# Copyright (c) Pangrova contributors. All rights reserved.
# Licensed under the Apache License, Version 2.0.
# Independent official SDK compatibility; not a packaged Native/SQL gate.
set -euo pipefail

if [[ $# != 1 ]]; then
  echo "Usage: $0 <new-fixture-directory>" >&2
  exit 2
fi

sdk_tests="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
if [[ -e "$1" || -L "$1" ]]; then
  echo "Use a new isolated fixture directory: $1" >&2
  exit 2
fi
work="$(python3 -c 'from pathlib import Path; import sys; print(Path(sys.argv[1]).resolve())' "$1")"
if [[ -e "$work" || -L "$work" ]]; then
  echo "Use a new isolated fixture directory: $work" >&2
  exit 2
fi
mkdir -p -- "$work"
cd -- "$sdk_tests/.."

# Keep both Python SDKs in independent processes and use published wheels.
# The source corpus uses a fixed historical version, not the moving latest.
python3 -m venv "$work/legacy-python"
legacy="$work/legacy-python/bin/python"
"$legacy" -m pip install --only-binary=:all: \
  pylance==0.20.0 pyarrow==20.0.0 numpy==2.3.5
"$legacy" -m pip check
python3 -m venv "$work/modern-python"
modern="$work/modern-python/bin/python"
"$modern" -m pip install --only-binary=:all: -r "$sdk_tests/requirements-blob-v2-oracle.txt"
"$modern" -m pip check

# Generate genuine old-format and modern historical file/manifest bytes. The
# same physical fixture root is used for the reverse old-reader check below.
fixture="$sdk_tests/modern-catalog"
export PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT="$work/physical"
export PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT="$work/schema"
export PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT="$work/lineage"
export PANGROVA_LANCE_PARTITION_FIXTURE_ROOT="$work/partitions"
export PANGROVA_LANCE_TRANSACTION_LEGACY_FIXTURE_ROOT="$work/transactions-legacy"
export PANGROVA_LANCE_TRANSACTION_MODERN_FIXTURE_ROOT="$work/transactions-modern"
"$legacy" "$fixture/physical_fixtures.py" legacy "$PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT"
"$modern" "$fixture/physical_fixtures.py" modern "$PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT"
"$modern" "$fixture/lineage_fixtures.py" "$PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT"
"$modern" "$fixture/schema_evolution_fixtures.py" "$PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT"
"$modern" "$fixture/partition_fixtures.py" "$PANGROVA_LANCE_PARTITION_FIXTURE_ROOT"
"$legacy" "$fixture/transaction_fixtures.py" 0.20.0 "$PANGROVA_LANCE_TRANSACTION_LEGACY_FIXTURE_ROOT"
"$modern" "$fixture/transaction_fixtures.py" 14.0.3 "$PANGROVA_LANCE_TRANSACTION_MODERN_FIXTURE_ROOT"

# One official SDK dependency graph, without joining the incompatible legacy
# array engine or maintaining a local fork. The joined C++ owner fixture
# requires the real Native archive and belongs to packaged runtime validation.
export CARGO_TARGET_DIR="$work/target"
host="$(rustc -vV | sed -n 's/^host: //p')"
test -n "$host"
if command -v free >/dev/null 2>&1; then
  free -h
fi
df -h "$work"
# Build the private reader, ordinary staged writer and schema project as a
# normal library without test-only authority, before the real SDK corpus.
cargo build --locked --jobs 1 --target "$host" \
  --manifest-path "$fixture/Cargo.toml" \
  --no-default-features --features snapshot-reader,staged-writer,schema-project,ordinary-append --lib
cargo test --locked --jobs 1 --target "$host" \
  --manifest-path "$fixture/Cargo.toml" \
  --features schema-fixtures,transaction-compatibility -- --test-threads=1
"$legacy" "$fixture/physical_fixtures.py" verify-reverse "$PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT"
