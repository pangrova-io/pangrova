#!/usr/bin/env bash
# Sourced by the Linux SDK workflow. Keep every case in a fresh process.
build_lance_tests() {
  local work=$1 host=$2
  local target="$work/test-target"
  test ! -e "$target" || return 1
  cargo test --locked --jobs 1 --target "$host" --target-dir "$target" \
    --manifest-path pangrova-lance/Cargo.toml --features qualification --lib \
    --no-run --message-format=json-render-diagnostics > "$work/test-build.jsonl" || return 1
  python3 - "$work/test-build.jsonl" "$target/$host/debug/deps" <<'PY'
import json
from pathlib import Path
import sys

manifest = Path("pangrova-lance/Cargo.toml").resolve(strict=True)
deps = Path(sys.argv[2]).resolve(strict=True)
tests = []
with open(sys.argv[1]) as stream:
    for line in stream:
        entry = json.loads(line)
        if (entry["reason"] == "compiler-artifact" and entry.get("executable")
                and entry["target"]["name"] == "lance_c_ffi" and entry["profile"]["test"]
                and Path(entry["manifest_path"]).resolve(strict=True) == manifest):
            tests.append(Path(entry["executable"]).resolve(strict=True))
if len(tests) != 1 or tests[0].parent != deps or not tests[0].is_file():
    raise SystemExit("Expected exactly one Lance test executable from this build")
print(tests[0])
PY
}

run_lance_case() {
  local log=$1 name=$2
  shift 2
  local deps
  deps=$(dirname "$LANCE_TEST_BIN")
  (
    cd pangrova-lance || exit 1
    export LD_LIBRARY_PATH="$deps:$deps/..:${LANCE_RUST_LIB}${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    "$LANCE_TEST_BIN" --exact "$name" --test-threads=1 "$@"
  ) 2>&1 | tee "$work/$log.log" || return 1
  grep -Fxq "test $name ... ok" "$work/$log.log" &&
    grep -Fq 'test result: ok. 1 passed; 0 failed; 0 ignored;' "$work/$log.log"
}
