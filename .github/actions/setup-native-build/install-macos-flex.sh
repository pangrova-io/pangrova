#!/usr/bin/env bash
# Use the release already selected by the qualified Native toolchain, not
# Homebrew's rolling Tier 3 dependency graph. stdout is the selected prefix.
set -euo pipefail

version=2.7.21
sha256=f85b538f997f50e3f391b87d051021aad41c4335b61a43bf82e82659044bb361
url="https://github.com/westes/flex/releases/download/v$version/flex-$version.tar.gz"
: "${RUNNER_TEMP:?missing runner temporary directory}"
: "${PANGROVA_LLVM_PREFIX:?missing selected LLVM prefix}"
: "${SDKROOT:?missing selected macOS SDK}"
: "${MACOSX_DEPLOYMENT_TARGET:?missing deployment target}"
: "${PANGROVA_BISON_BIN:?missing selected Bison}"
export CC="$PANGROVA_LLVM_PREFIX/bin/clang"
export CXX="$PANGROVA_LLVM_PREFIX/bin/clang++"
[[ -x "$CC" && -x "$CXX" && -x "$PANGROVA_BISON_BIN" ]] || {
    echo "ERROR: selected compiler or Bison is unavailable" >&2; exit 1;
}
export PATH="$(dirname "$PANGROVA_BISON_BIN"):$PATH"

work="$(mktemp -d "$RUNNER_TEMP/pangrova-flex.XXXXXX")"
trap 'rm -rf -- "$work"' EXIT
arch="$(uname -m)"
cat > "$work/scanner.l" <<'FLEX'
%option c++ noyywrap
%%
[[:alpha:]]+ return 7;
.             return 1;
%%
int main() { yyFlexLexer lexer; return lexer.yylex() == 7 ? 0 : 1; }
FLEX
cat > "$work/scanner-c.l" <<'FLEX'
%%
[[:alpha:]]+ return 7;
.             return 1;
%%
int main(void) { return yylex() == 7 ? 0 : 1; }
FLEX

# Verify the same executable, actual C/C++ generator, matching header/
# runtime library, architecture and selected compile/link environment.
verify_prefix() {
    local prefix="$1" lib probe
    [[ "$prefix" == /* && "$prefix" != "/" && "$prefix" != "/usr" &&
       -x "$prefix/bin/flex" && -s "$prefix/include/FlexLexer.h" ]] || return 1
    [[ "$("$prefix/bin/flex" --version)" == "flex $version" ]] || return 1
    if [[ -s "$prefix/lib/libfl.a" ]]; then
        lib="$prefix/lib/libfl.a"
    elif [[ -s "$prefix/lib/libfl.dylib" ]]; then
        lib="$prefix/lib/libfl.dylib"
    else
        return 1
    fi
    xcrun lipo "$prefix/bin/flex" -verify_arch "$arch" >&2 || return 1
    xcrun lipo "$lib" -verify_arch "$arch" >&2 || return 1
    probe="$(mktemp -d "$work/probe.XXXXXX")" || return 1
    cp "$work/scanner.l" "$work/scanner-c.l" "$probe/" || return 1
    (
        cd "$probe" || exit 1
        "$prefix/bin/flex" --c++ -o scanner.cpp scanner.l || exit 1
        [[ -s scanner.cpp ]] || exit 1
        cat >> scanner.cpp <<'CPP'
static_assert(YY_FLEXLEXER_MAJOR_VERSION == 2 && YY_FLEXLEXER_MINOR_VERSION == 7
              && YY_FLEXLEXER_SUBMINOR_VERSION == 21, "FlexLexer.h is not the pinned generator version");
CPP
        "$CXX" -std=c++17 -I"$prefix/include" scanner.cpp -o scanner-cxx || exit 1
        printf 'hello' | ./scanner-cxx || exit 1
        "$prefix/bin/flex" -o scanner.c scanner-c.l || exit 1
        [[ -s scanner.c ]] || exit 1
        "$CC" scanner.c "$lib" "-Wl,-rpath,$prefix/lib" -o scanner-c || exit 1
        printf 'hello' | ./scanner-c || exit 1
    ) >&2 || return 1
}

installed="$(brew --prefix flex 2>/dev/null || true)"
if verify_prefix "$installed"; then
    printf '%s\n' "$installed"
    exit 0
fi

# A private, versioned prefix; never install/upgrade gettext/libunistring,
# clear Homebrew locks or change the system keg. Build solely the pinned
# release's generator, header and support library (not localized manuals).
prefix="$HOME/.pangrova-tools/flex-$version"
if [[ -e "$prefix" ]]; then
    verify_prefix "$prefix" || {
        echo "ERROR: existing private Flex prefix fails qualification: $prefix" >&2; exit 1;
    }
    printf '%s\n' "$prefix"
    exit 0
fi
for tool in curl shasum tar make m4; do
    command -v "$tool" >/dev/null || { echo "ERROR: missing Flex build tool $tool" >&2; exit 1; }
done
archive="$work/flex.tar.gz"
verify_archive() {
    printf '%s  %s\n' "$sha256" "$archive" | shasum -a 256 --check --status
}
# Reuse the original Homebrew source cache only after copying the exact
# pinned bytes into this private directory and verifying them. Never alter
# the cache, and never trust the current rolling formula's version.
cached="$(brew --cache --build-from-source flex 2>/dev/null || true)"
if [[ -n "$cached" && -f "$cached" && -s "$cached" ]]; then
    cp -- "$cached" "$archive"
    if verify_archive; then
        echo "Using the exact verified Flex source from the existing cache" >&2
    else
        echo "Ignoring nonmatching Flex archive; downloading the pinned release" >&2
        rm -f -- "$archive"
    fi
fi
if [[ ! -f "$archive" ]]; then
    curl --proto '=https' --proto-redir '=https' --tlsv1.2 --fail --location \
        --silent --show-error --connect-timeout 10 --max-time 60 --retry 2 \
        --retry-all-errors --retry-delay 1 --retry-max-time 120 --output "$archive" "$url"
fi
verify_archive
tar -xzf "$archive" -C "$work"
(
    cd "$work/flex-$version"
    # No NLS: the generator and runtime library do not require gettext.
    # Avoid embedding the private temporary build directory in generated
    # tools handed between the separately bounded Native CI stages.
    export CFLAGS="-O2 -g0 -ffile-prefix-map=$work=/pangrova/flex-$version"
    export CXXFLAGS="$CFLAGS"
    # Reproducible archive metadata matters because each separately bounded
    # SDK job validates the actual selected tool/header/runtime identities.
    export ZERO_AR_DATE=1 SOURCE_DATE_EPOCH=1797286062
    ./configure --prefix="$prefix" --disable-nls --enable-shared --enable-static
    make -C src -j2
    make -C src install DESTDIR="$work/install"
) >&2
mkdir -p "$(dirname "$prefix")"
# Publish only a completed install from the private build directory.
[[ ! -e "$prefix" ]] || { echo "ERROR: private Flex prefix appeared during build" >&2; exit 1; }
mv "$work/install$prefix" "$prefix"
verify_prefix "$prefix" || { echo "ERROR: built Flex prefix fails qualification" >&2; exit 1; }
printf '%s\n' "$prefix"
