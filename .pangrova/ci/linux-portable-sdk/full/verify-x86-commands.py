#!/usr/bin/env python3
"""Fail closed on host-selected or above-contract x86 compiler inputs.

This is a first real SDK qualification, not a claim that all dependencies are
portable. Dynamic library CPU dispatch requires its separate execution proof.
"""
import re
import sys
from pathlib import Path


NATIVE = re.compile(r"(?:^|[\s'\"])-(?:march|mtune|mcpu)(?:=|\s+)native(?:$|[\s'\"])")
ABOVE = re.compile(r"(?:^|[\s'\"])-(?:march|mcpu)(?:=|\s+)(?!x86-64(?:-v[123])?(?:$|[\s'\"])|generic(?:$|[\s'\"])|i[3-6]86(?:$|[\s'\"]))[^\s'\"]+")
DISPATCH = re.compile(r"(?:^|[\s'\"])-(?:mavx512[^\s'\"]*|mamx[^\s'\"]*|msve[^\s'\"]*)(?:$|[\s'\"])")
RUST_NATIVE = re.compile(r"target-cpu=(?!x86-64(?:-v[123])?(?:$|[\s'\"])|generic(?:$|[\s'\"]))[^\s'\"]+|target-feature=[^\s'\"]*\+(?:avx512|avx10|avxvnni|amx|gfni|sha|vaes|vpclmulqdq)")
COMPILER = re.compile(r'execve\("[^"\n]*/(?:[^/"\n]*-)?(?:gcc|g\+\+|cc|c\+\+|clang\+\+|clang|cc1plus|cc1|rustc)(?:-[0-9]+)?",')
M_FLAG = re.compile(r"(?:^|[\s'\"])(-m[a-zA-Z0-9][a-zA-Z0-9_.=+-]*)(?:$|(?=[\s'\"]))")
# Reject new explicit ISA flags until they are reviewed and their runtime
# dispatch is proven. Mechanical ABI/compiler options are separate from ISA.
V3_OPTIONS = frozenset("-m64 -mavx -mavx2 -mfma -mf16c -mlzcnt -mbmi -mbmi2 -mpopcnt -msse -msse2 -msse3 -mssse3 -msse4 -msse4.1 -msse4.2 -msahf -mmovbe -mxsave -mcx16 -mabm -mfxsr -m80387 -mhard-float -mfp-ret-in-387 -msse2avx -mcrc32 -mstackrealign -mred-zone -mcld -mmmx -mfpmath=sse -mabi=sysv".split())


def unexpected_m_flag(line):
    for flag in M_FLAG.findall(line):
        if flag in V3_OPTIONS or flag.startswith(("-mno-", "-march=", "-mcpu=", "-mstack-protector-guard")):
            continue
        if flag == "-mtune=generic":
            continue
        return flag
    return None


def main():
    data = Path(sys.argv[1]).read_text(errors="strict")
    if not data.strip():
        raise SystemExit("no actual compiler commands")
    lines = data.splitlines()
    if len(sys.argv) > 2 and sys.argv[2] == "--execve":
        lines = [line for line in lines if COMPILER.search(line)]
        if not lines:
            raise SystemExit("no actual compiler execve records")
    for line in lines:
        if (NATIVE.search(line) or ABOVE.search(line) or DISPATCH.search(line)
                or RUST_NATIVE.search(line) or unexpected_m_flag(line)):
            raise SystemExit("unqualified host-selected compiler argument: " + line[:500])
    print(f"checked {len(lines)} compiler command records; no unqualified host-selected x86 target")


if __name__ == "__main__":
    main()
