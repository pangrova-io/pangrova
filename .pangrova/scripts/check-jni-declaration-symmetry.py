#!/usr/bin/env python3
"""Require every Java native declaration to have a Native definition.

jni-symbol-symmetry.sh proves that a packaged library exports exactly the
declared entry points, but it needs a built library. This static check fails
earlier: a Java `native` method with no Native definition is a one-sided
contract that can only surface at runtime as UnsatisfiedLinkError.
"""

import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JAVA_ROOTS = (
    ROOT / "pangrova-worker/src/main/java",
    ROOT / "pangrova-ai/pangrova-ai-worker/src/main/java",
)
NATIVE_ROOT = ROOT / "pangrova-worker-native/src"
NATIVE_SUFFIXES = {".cpp", ".cc", ".cxx", ".c", ".h", ".hpp"}

JAVA_EVENTS = re.compile(
    r"\b(?:class|interface|enum|record)\s+(?P<class>[\w$]+)[^;{]*\{"
    r"|\bnative\s+[\w$<>\[\],.?\s]+?\s+(?P<method>[\w$]+)\s*"
    r"\((?P<parameters>[^;{}]*)\)\s*(?:throws\s+[\w$,.\s]+)?;"
    r"|[{}]")
SYMBOL = re.compile(r"\b(Java_[A-Za-z0-9_]+)\s*\(")
PRIMITIVES = dict(zip(
    ("boolean", "byte", "char", "short", "int", "long", "float", "double"), "ZBCSIJFD"))
JAVA_LANG = {
    "Object", "String", "Class", "Runnable", "CharSequence", "Throwable", "Exception",
    "Boolean", "Byte", "Character", "Short", "Integer", "Long", "Float", "Double", "Number",
}
# Match whole tokens in source order, never comments inside literals (or vice versa).
QUOTED_NOISE = (
    r'/\*.*?(?:\*/|\Z)|"(?:\\[\s\S]|[^"\\])*(?:"|\Z)'
    r"|(?:u8|[uUL])?'(?:\\[\s\S]|[^'\\])*(?:'|\Z)")
CPP_NOISE = re.compile(
    r'(?:u8|[uUL])?R"(?P<delimiter>[^\s()\\]{0,16})\(.*?(?:\)(?P=delimiter)"|\Z)'
    # Consume numeric tokens too: C++ digit separators are not character literals.
    r"|\b\d(?:[eEpP][+-]|[\w.]|'\w)*"
    r"|//(?:\\\r?\n|[^\n])*|" + QUOTED_NOISE, re.S)
JAVA_NOISE = re.compile(
    r'"""(?:\\[\s\S]|(?!""")[\s\S])*(?:"""|\Z)|//[^\n]*|' + QUOTED_NOISE, re.S)


def strip_noise(source, *, cpp=False):
    """Blank comments/literals while preserving token boundaries and line breaks."""
    pattern = CPP_NOISE if cpp else JAVA_NOISE
    return pattern.sub(lambda match: re.sub(r"[^\r\n]", " ", match.group()), source)


def jni_mangle(value):
    """JNI escapes are defined on UTF-16 code units, not Unicode code points."""
    escaped = {ord("/"): "_", ord("_"): "_1", ord(";"): "_2", ord("["): "_3"}
    encoded = value.encode("utf-16-be")
    result = []
    for offset in range(0, len(encoded), 2):
        unit = int.from_bytes(encoded[offset:offset + 2], "big")
        if 48 <= unit <= 57 or 65 <= unit <= 90 or 97 <= unit <= 122:
            result.append(chr(unit))
        else:
            result.append(escaped.get(unit, f"_0{unit:04x}"))
    return "".join(result)


def parameter_signature(parameters, package, owner, classes, imports):
    """Resolve ordinary JNI parameter types; this is not a Java compiler.

    Named member classes, explicit imports, common java.lang types and same-package
    types are supported. Wildcard/inherited type resolution and generic type-variable
    erasure require compiler information and are outside this source-level check.
    """
    parameters = re.sub(r"@[\w$.]+(?:\([^()]*\))?\s*", "", parameters)
    # Erase parameterized reference types before splitting on parameter commas.
    while re.search(r"<[^<>]*>", parameters):
        parameters = re.sub(r"<[^<>]*>", "", parameters)
    descriptors = []
    for parameter in parameters.split(",") if parameters.strip() else ():
        parameter = parameter.replace("...", "[] ")
        match = re.fullmatch(
            r"\s*(?:final\s+)?([\w$.]+)((?:\s*\[\s*\])*)\s+"
            r"[\w$]+((?:\s*\[\s*\])*)\s*", parameter)
        if not match:
            raise ValueError(f"Unsupported native parameter in {owner}: {parameter.strip()}")
        typename, before, after = match.groups()
        descriptor = PRIMITIVES.get(typename)
        if descriptor is None:
            # Search lexical member types before imports, including declarations later
            # in the file. '$' is the binary separator for actual member classes only.
            parts = typename.split(".")
            enclosing = owner.split("$")
            candidates = ["$".join(enclosing[:depth] + parts)
                          for depth in range(len(enclosing), -1, -1)]
            local = next((name for name in candidates if name in classes), None)
            if local:
                qualified = ".".join(filter(None, (package, local)))
            elif parts[0] in imports:
                qualified = imports[parts[0]] + "".join("$" + part for part in parts[1:])
            elif typename in JAVA_LANG:
                qualified = "java.lang." + typename
            elif "." in typename:
                qualified = typename
            else:
                qualified = ".".join(filter(None, (package, typename)))
            descriptor = "L" + qualified.replace(".", "/") + ";"
        descriptors.append("[" * (before + after).count("[") + descriptor)
    return "".join(descriptors)


def java_declarations(path):
    source = strip_noise(path.read_text(encoding="utf-8", errors="replace"))
    package_match = re.search(r"\bpackage\s+([\w.]+)\s*;", source)
    package = package_match.group(1) if package_match else ""
    imports = {name.rsplit(".", 1)[-1]: name for name in
               re.findall(r"\bimport\s+([\w$.]+)\s*;", source)}
    scopes, classes, methods = [], set(), []
    for event in JAVA_EVENTS.finditer(source):
        if event.group("class"):
            scopes.append(event.group("class"))
            classes.add("$".join(scope for scope in scopes if scope is not None))
        elif event.group("method"):
            if not scopes or None in scopes:
                raise ValueError(f"Unsupported local/anonymous native class in {path}")
            methods.append(("$".join(scopes), event.group("method"), event.group("parameters")))
        elif event.group() == "{":
            scopes.append(None)
        elif scopes:
            scopes.pop()
    return [(package, owner, method,
             parameter_signature(parameters, package, owner, classes, imports))
            for owner, method, parameters in methods]


def native_symbols(texts):
    """Only a parameter list followed by a body is source evidence of a definition.

    Preprocessing, linkage and exports remain the packaged-library gate's job.
    """
    symbols = set()
    for text in texts:
        source = strip_noise(text, cpp=True)
        for match in SYMBOL.finditer(source):
            depth, end = 1, match.end()
            while end < len(source) and depth:
                if source[end] == "(":
                    depth += 1
                elif source[end] == ")":
                    depth -= 1
                elif source[end] in ";{}":
                    break
                end += 1
            if depth == 0 and source[end:].lstrip().startswith("{"):
                symbols.add(match.group(1))
    return symbols


def short_symbol(package, cls, method):
    owner = "/".join(filter(None, (package.replace(".", "/"), cls)))
    return f"Java_{jni_mangle(owner)}_{jni_mangle(method)}"


def packaged_short_symbols(declarations):
    # The packaged ABI is short-only; do not guess names for future overloads.
    owners = Counter((package, cls, method) for package, cls, method, _ in declarations)
    for (package, cls, method), count in owners.items():
        if count > 1:
            qualified_owner = ".".join(filter(None, (package, cls)))
            raise ValueError(f"overloaded JNI method requires javac -h: {qualified_owner}.{method}")
    return sorted(short_symbol(*owner) for owner in owners)


def evaluate(declarations, symbols):
    errors = []
    overloads = Counter((package, cls, method) for package, cls, method, _ in declarations)
    for package, cls, method, signature in declarations:
        base = short_symbol(package, cls, method)
        overloaded = overloads[package, cls, method] > 1
        qualified = base + "__" + jni_mangle(signature)
        if qualified in symbols or (not overloaded and base in symbols):
            continue
        expected = qualified if overloaded else base
        errors.append(f"{cls}.{method} is declared native but no Native definition exports {expected}")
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
    if sys.argv[1:] == ["--print-packaged-short-symbols"]:
        try:
            print("\n".join(packaged_short_symbols(declarations)))
        except ValueError as error:
            print(f"FAIL: {error}", file=sys.stderr)
            return 1
        return 0
    if sys.argv[1:]:
        print("Usage: check-jni-declaration-symmetry.py [--print-packaged-short-symbols]", file=sys.stderr)
        return 2
    errors = evaluate(declarations, repository_symbols())
    if errors:
        print("\n".join(f"FAIL: {error}" for error in errors), file=sys.stderr)
        return 1
    print(f"PASS: {len(declarations)} Java native declarations have Native definitions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
