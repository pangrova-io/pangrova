#!/usr/bin/env bash
set -euo pipefail
# Official RustSec release cargo-audit/v0.22.2 (verified release tag).
# GitHub official release asset digest, release ID 334918644.
asset=cargo-audit-x86_64-unknown-linux-gnu-v0.22.2.tgz
digest=ab28a1bdb54db4d5d8ad5981cf1f959410370b3d28250dbd35f6a44248620e39
url="https://github.com/rustsec/rustsec/releases/download/cargo-audit/v0.22.2/$asset"
[[ "$(uname -s):$(uname -m)" == Linux:x86_64 ]]
[[ $# == 2 ]]
lock="$(realpath -- "$1")"
evidence="$(realpath -- "$2")"
test -s "$lock"
test -d "$evidence"
before="$(sha256sum "$lock" | cut -d' ' -f1)"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
umask 077
cd "$work"
echo "expected_scanner_archive_sha256=$digest" > "$evidence/scanner.txt"
curl --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL --retry 2 --retry-delay 2 --connect-timeout 15 --max-time 180 "$url" -o "$asset"
printf '%s  %s\n' "$digest" "$asset" | sha256sum --check --strict
# Extract the single exact reviewed executable, never arbitrary archive paths.
member=cargo-audit-x86_64-unknown-linux-gnu-v0.22.2/cargo-audit
tar -xOzf "$asset" "$member" > cargo-audit
chmod 700 cargo-audit
./cargo-audit --version | tee -a "$evidence/scanner.txt"
grep -Eq '(^| )0\.22\.2$' "$evidence/scanner.txt"
git -c http.lowSpeedTime=30 -c http.lowSpeedLimit=1000 clone --depth 1 --single-branch https://github.com/RustSec/advisory-db.git advisory-db
test "$(git -C advisory-db remote get-url origin)" = https://github.com/RustSec/advisory-db.git
git -C advisory-db fsck --strict --no-dangling
git -C advisory-db show -s --format='%H %cI' HEAD > "$evidence/advisory-db.txt"
mkdir -p cargo-home
export CARGO_HOME="$work/cargo-home"
# No project/global config, ignored advisories, --stale, --no-yanked, or fix mode.
status=0
./cargo-audit audit --file "$lock" --db "$work/advisory-db" --no-fetch --json --deny warnings > "$evidence/audit.json" 2> "$evidence/audit.log" || status=$?
printf '%s\n' "$status" > "$evidence/audit-exit.txt"
test "$(sha256sum "$lock" | cut -d' ' -f1)" = "$before"
test -s "$evidence/audit.json"
# Never treat a scanner failure (including inability to fetch yanked status) as qualification.
exit "$status"
