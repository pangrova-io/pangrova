#!/usr/bin/env python3
"""Require every Java native declaration to have a Native definition.

jni-symbol-symmetry.sh proves that a packaged library exports exactly the
declared entry points, but it needs a built library. This static check fails
earlier: a Java `native` method with no Native definition is a one-sided
contract that can only surface at runtime as UnsatisfiedLinkError.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JAVA_ROOTS = (
    ROOT / "pangrova-worker/src/main/java",
    ROOT / "pangrova-ai/pangrova-ai-worker/src/main/java",
)
NATIVE_ROOT = ROOT / "pangrova-worker-native/src"
NATIVE_SUFFIXES = {".cpp", ".cc", ".cxx", ".c", ".h", ".hpp"}

DECLARATION = re.compile(
    r"(?m)^[ \t]*(?:(?:public|private|protected|static|final|synchronized|strictfp)\s+)*"
    r"native\s+[\w<>\[\],.\s]+?\s+(\w+)\s*\([^;{]*\)\s*(?:throws\s+[\w,.\s]+)?;")
SYMBOL = re.compile(r"\b(Java_[A-Za-z0-9_]+)")


def strip_noise(source):
    source = re.sub(r"/\*.*?\*/", "", source, flags=re.S)
    source = re.sub(r"//[^\n]*", "", source)
    return re.sub(r'"(?:\\.|[^"\\])*"', '""', source)


def java_declarations(path):
    source = strip_noise(path.read_text(encoding="utf-8", errors="replace"))
    package = re.search(r"^package\s+([\w.]+);", source, re.M)
    package = package.group(1).replace(".", "_") if package else ""
    return [(package, path.stem, method) for method in DECLARATION.findall(source)]


def native_symbols(texts):
    symbols = set()
    for text in texts:
        symbols.update(SYMBOL.findall(text))
    return symbols


def evaluate(declarations, symbols):
    errors = []
    for package, cls, method in declarations:
        base = f"Java_{package}_{cls}_{method}"
        if any(symbol == base or symbol.startswith(base + "__") for symbol in symbols):
            continue
        nested = re.compile(
            rf"^Java_{re.escape(package)}_{re.escape(cls)}_[\w$]*_{re.escape(method)}(__.*)?$")
        if any(nested.match(symbol) for symbol in symbols):
            continue
        errors.append(f"{cls}.{method} is declared native but no Native definition exports {base}")
    return errors


def repository_declarations():
    found = []
    for root in JAVA_ROOTS:
        if root.is_dir():
            for path in sorted(root.rglob("*.java")):
                found.extend(java_declarations(path))
    return found


def repository_symbols():
    return native_symbols(
        path.read_text(encoding="utf-8", errors="replace")
        for path in NATIVE_ROOT.rglob("*")
        if path.is_file() and path.suffix in NATIVE_SUFFIXES)


def main():
    declarations = repository_declarations()
    if not declarations:
        print("FAIL: no Java native declaration was found", file=sys.stderr)
        return 1
    errors = evaluate(declarations, repository_symbols())
    if errors:
        print("\n".join(f"FAIL: {error}" for error in errors), file=sys.stderr)
        return 1
    print(f"PASS: {len(declarations)} Java native declarations have Native definitions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
