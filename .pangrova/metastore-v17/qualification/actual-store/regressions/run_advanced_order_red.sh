#!/usr/bin/env bash
set -euo pipefail
root="$(git rev-parse --show-toplevel)"
cd "$root"
# Exact previously selected actual source, set only after the pre-fix
# coherent commit is published and its exact source blobs verified.
PRE_FIX_SOURCE="a4520ad7af75deedc1684b40cb7e9ebbb7ff2503"
old_store_sha="d0f87e8fcd28ad55f5b44dc01d3786a6d47dd210ca4183eb5c104b7a0459b1f5"
new_store_sha="726dcdc9d0c7ba366853935637c5539686d059c4ea6005b03030448c2e92998e"
new_order_sha="01361e1623c429430cde114590d003f507d44331a7105f76f263aba10e417f60"
old_test_sha="1132baca14fd8044ce6f00f16730d214c857f21db903e4655fda2b9ef9651910"
# Use actual complete SHA values; no selection of a different prior source.
new_test_sha="0da78c2b08cb7f8e41470c4ee7e00e8dd2077e940a0b920f23969159c653ba38"
current_test_sha="a3cde2c846afba4c61acc6a83076f6b2734268d7225cb35f82ae0c953391029a"
lock_sha="282389516d9d0ccb9b19d5df2628596d0ba7a336e60712090243450bd444de6b"
patch_sha="79a123de63da78c0ace2ec9da60e3e1b3355953140dde4e0284287f1f82e0731"
probe=".pangrova/metastore-v17/qualification/actual-store"
source="pangrova-metastore/pangrova-metastore-server"
rel="$source/crates/meta-raft/src/store_adapter"
patch="$root/$probe/regressions/advanced-order-red.patch"
evidence="${RUNNER_TEMP:?}/s08-evidence"
old="$RUNNER_TEMP/s08-pre-fix-advanced-order"
[[ "$PRE_FIX_SOURCE" =~ ^[0-9a-f]{40}$ ]]
test "$(git rev-parse HEAD)" = "$TESTED_SHA"
test "${CARGO_TARGET_DIR:?old isolated target missing}" = "$RUNNER_TEMP/s08-pre-fix-target"
test ! -e "$CARGO_TARGET_DIR"
test ! -e "$old"
printf '%s  %s\n' "$patch_sha" "$patch" | sha256sum -c -
printf '%s  %s\n' "$current_test_sha" "$rel/qualification.rs" | sha256sum -c -
printf '%s  %s\n' "$new_store_sha" "$rel/store.rs" | sha256sum -c -
printf '%s  %s\n' "$new_order_sha" "$rel/order.rs" | sha256sum -c -
printf '%s  %s\n' "$lock_sha" "$probe/Cargo.lock" | sha256sum -c -
if ! git cat-file -e "$PRE_FIX_SOURCE^{commit}" 2>/dev/null; then
  git fetch --no-tags --depth=1 origin "$PRE_FIX_SOURCE"
  test "$(git rev-parse FETCH_HEAD)" = "$PRE_FIX_SOURCE"
fi
mkdir -m 700 "$old"
# Ephemeral original-source regression only; no old executable or code
# is committed/published as a product or reusable authority.
git archive "$PRE_FIX_SOURCE" "$source" "$probe" | tar -xf - -C "$old"
test -z "$(find "$old" -type l -print -quit)"
printf '%s  %s\n' "$old_store_sha" "$old/$rel/store.rs" | sha256sum -c -
printf '%s  %s\n' "$old_test_sha" "$old/$rel/qualification.rs" | sha256sum -c -
printf '%s  %s\n' "$lock_sha" "$old/$probe/Cargo.lock" | sha256sum -c -
(
  cd "$old"
  git apply --check --whitespace=error-all "$patch"
  git apply --whitespace=error-all "$patch"
)
printf '%s  %s\n' "$new_test_sha" "$old/$rel/qualification.rs" | sha256sum -c -
printf '%s  %s\n' "$old_store_sha" "$old/$rel/store.rs" | sha256sum -c -
printf 'pre_fix_source=%s\nfixture_patch_sha256=%s\nlock_sha256=%s\n' "$PRE_FIX_SOURCE" "$patch_sha" "$lock_sha" > "$evidence/advanced-order-red-identity.txt"
cargo test --manifest-path "$old/$probe/Cargo.toml" --locked -p meta-raft --lib --no-run --message-format=json > "$evidence/advanced-order-red-build.jsonl"
python3 "$root/$probe/verify-build-provenance.py" build "$evidence/advanced-order-red-build.jsonl" "$old" "$CARGO_TARGET_DIR" "$evidence/advanced-order-red-provenance.json" meta-raft
set +e
cargo test --manifest-path "$old/$probe/Cargo.toml" --locked -p meta-raft --lib --no-fail-fast actual_concrete_native_advanced_log_order -- --test-threads=1 2>&1 | tee "$evidence/advanced-order-red.log"
status=${PIPESTATUS[0]}
set -e
# A successful old defect test, compilation failure, skip or wrong assertion
# is not RED evidence. New actual source will run the same named tests in
# the complete qualification from a separate freshly compiled target on this host.
test "$status" != 0
python3 "$root/$probe/regressions/verify_advanced_order_red.py" "$evidence/advanced-order-red.log"

python3 "$root/$probe/verify-build-provenance.py" run "$evidence/advanced-order-red.log" "$evidence/advanced-order-red-provenance.json"
