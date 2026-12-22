#!/usr/bin/env bash
# Verify the pinned compiler emits usable static link flags for a real release archive.
set -euo pipefail
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
cd "$work"
mkdir src
cat > Cargo.toml <<'TOML'
[package]
name = "pangrova_link_probe"
version = "0.0.0"
edition = "2021"

[lib]
crate-type = ["staticlib"]
TOML
cat > src/lib.rs <<'RS'
#[no_mangle]
pub extern "C" fn pangrova_link_probe() -> i32 { 42 }
RS
cargo generate-lockfile --offline
host="$(rustc -vV | sed -n 's/^host: //p')"
test -n "$host"
archive="target/$host/release/libpangrova_link_probe.a"
build=(cargo rustc --color never --locked --offline --release --target "$host"
       --lib -- --print native-static-libs)
"${build[@]}" 2>&1 | tee cold.log
mapfile -t receipts < <(sed -n 's/^note: native-static-libs: //p' cold.log)
test "${#receipts[@]}" -eq 1
read -r -a libs <<< "${receipts[0]}"
test "${#libs[@]}" -gt 0
for flag in "${libs[@]}"; do
  [[ "$flag" =~ ^-l[A-Za-z0-9_+-]+$ ]]
done
sha256sum "$archive" > archive.sha256
"${build[@]}" 2>&1 | tee warm.log
sha256sum --check archive.sha256
if grep -q '^ *Compiling ' warm.log; then
  echo "Fresh release probe unexpectedly recompiled" >&2
  exit 1
fi
printf 'Fresh native-static-libs receipts: %s\n' "$(grep -c '^note: native-static-libs: ' warm.log || true)"
printf '%s\n' 'extern int pangrova_link_probe(void);' \
  'int main(void) { return pangrova_link_probe() == 42 ? 0 : 1; }' > probe.c
cc probe.c "$archive" "${libs[@]}" -o probe
./probe
