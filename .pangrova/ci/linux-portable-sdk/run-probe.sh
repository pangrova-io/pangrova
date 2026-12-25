#!/usr/bin/env bash
# Runs in the exact sealed qualification image, without a Docker socket or network.
set -euo pipefail
export LC_ALL=C OPENBLAS_NUM_THREADS=1
mode="${1:?build, consume, or check-only}"
[[ "$mode" == build || "$mode" == consume || "$mode" == check-only ]]
arch="$(uname -m)"
case "$arch" in
  x86_64)
    cpp_flags=(-march=x86-64-v3 -mtune=generic)
    rust_flags=(-C target-cpu=x86-64-v3)
    required='avx avx2 fma f16c abm bmi1 bmi2 movbe xsave pni sse4_1 sse4_2 ssse3 popcnt cx16 lahf_lm'
    ;;
  aarch64)
    cpp_flags=(-march=armv8-a+crc+crypto -mtune=generic)
    rust_flags=(-C target-cpu=generic -C target-feature=+crc,+aes,+sha2)
    required='fp asimd aes pmull sha1 sha2 crc32'
    ;;
  *) echo "Unsupported platform $arch" >&2; exit 1 ;;
esac
[[ "$arch" == "${EXPECTED_MACHINE:?missing expected architecture}" ]]
# Check every CPU the process can actually run on before executing the binary.
python3 - "$required" "$mode" <<'PY'
import os,sys
required=set(sys.argv[1].split())
affinity=os.sched_getaffinity(0)
cores={}
for group in open("/proc/cpuinfo").read().strip().split("\n\n"):
    fields=dict(line.split(":",1) for line in group.splitlines() if ":" in line)
    fields={k.strip():v.strip() for k,v in fields.items()}
    if "processor" in fields:
        cores[int(fields["processor"])]=set(fields.get("flags",fields.get("Features","")).split())
assert affinity and affinity <= cores.keys(), "Missing actual available CPU identities"
for cpu in sorted(affinity):
    missing=required-cores[cpu]
    if missing: raise SystemExit(f"Unsupported CPU {cpu}: {sorted(missing)}")
    if sys.argv[2] == "check-only":
        print(f"cpu={cpu} flags={','.join(sorted(cores[cpu]))}")
PY
[[ "$mode" != check-only ]] || exit 0
rustc_bin="/opt/rustup/toolchains/1.98.1-$arch-unknown-linux-gnu/bin/rustc"
[[ -x "$rustc_bin" ]]
java_home="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
mkdir -p "$mode"
{
    printf '%s\n' "machine=$arch" 'profile=portable-noble-gcc13-probe-v1'
    printf 'cxx_flags=%s\n' "${cpp_flags[*]}"
    printf 'rust_flags=%s\n' "${rust_flags[*]}"
    dpkg-query -W -f='${binary:Package}=${Version} ${db:Status-Status}\n' | sort
    for tool in gcc-13 g++-13 as ld readelf cmake ninja java javac "$rustc_bin"; do
        binary="$(readlink -f "$(command -v "$tool")")"
        sha256sum "$binary"
    done
    for program in cc1 cc1plus as ld; do
        backend="$(g++-13 -print-prog-name="$program")"
        [[ "$backend" == */* ]] || backend="$(command -v "$backend")"
        sha256sum "$(readlink -f "$backend")"
    done
    g++-13 "${cpp_flags[@]}" -Q --help=target
    "$rustc_bin" -Vv
    "$rustc_bin" "${rust_flags[@]}" --print cfg | sort
} > "$mode/userspace.txt"
javac -d "$mode" Probe.java
"$rustc_bin" --edition=2024 --crate-type staticlib -C panic=abort -C opt-level=2 -C relocation-model=pic \
    "${rust_flags[@]}" probe.rs -o "$mode/librustprobe.a"
g++-13 -std=c++20 -O2 -fPIC -shared "${cpp_flags[@]}" -I"$java_home/include" -I"$java_home/include/linux" \
    probe.cpp "$mode/librustprobe.a" -Wl,-z,defs -lgflags -lopenblas -o "$mode/libprobe.so"
report_link_inputs() {
    local library="$1"
    readelf -d "$library" | sed -n -E 's/.*\((NEEDED|RPATH|RUNPATH)\)[[:space:]]+.*\[([^]]+)\].*/\1=\2/p' | sort
    local resolved
    resolved="$(ldd "$library")"
    if grep -Fq 'not found' <<< "$resolved"; then
        printf '%s\n' "$resolved" >&2
        return 1
    fi
    awk '/=> \// {print $3} /^[[:space:]]*\// {print $1}' <<< "$resolved" | sort -u |
        while IFS= read -r lib; do sha256sum "$(readlink -f "$lib")"; done
}
report_link_inputs "$mode/libprobe.so" > "$mode/link-inputs.txt"
java -cp "$mode" Probe "$PWD/$mode/libprobe.so" > "$mode/result.txt"
grep -Fx 'JNI-CXX-RUST-BLAS-GFLAGS=64' "$mode/result.txt"
if [[ "$mode" == consume ]]; then
    cmp build/userspace.txt consume/userspace.txt
    cmp build/link-inputs.txt consume/link-inputs.txt
    # Independently prove the original producer binary resolves the very
    # same dynamic inputs here, then execute its original Java class + JNI.
    report_link_inputs build/libprobe.so > consume/producer-link-inputs.txt
    cmp build/link-inputs.txt consume/producer-link-inputs.txt
    java -cp build Probe "$PWD/build/libprobe.so" > consume/producer-result.txt
    cmp build/result.txt consume/producer-result.txt
fi
