"""Verify the CI compiler selection reaches the native bootstrap."""

import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
ACTION = ROOT / ".github/actions/setup-native-build/action.yml"
MACOS_CACHE_ACTION = ROOT / ".github/actions/setup-macos-native-cache/action.yml"
BOOTSTRAP = ROOT / "pangrova-velox/bin/setup-native-build-env.sh"


def action_script(name, action_path=ACTION):
    action = action_path.read_text()
    step = action.split(f"    - name: {name}\n", 1)[1].split("\n    - name:", 1)[0]
    return "\n".join(line[8:] for line in step.split("      run: |\n", 1)[1].splitlines())


class NativeToolchainTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="native-toolchain-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.env = dict(os.environ, HOME=str(self.root), PATH=f"{self.bin}{os.pathsep}{os.defpath}")
        self.env.pop("MACOSX_DEPLOYMENT_TARGET", None)

    @staticmethod
    def executable(path, body):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/bin/sh\n" + body + "\n")
        path.chmod(0o755)

    def without_ripgrep(self):
        # Model a runner with no rg even when the developer machine has it.
        shell_env = self.root / "without-ripgrep.sh"
        shell_env.write_text("""command() {
    if [[ "$*" == "-v rg" ]]; then return 1; fi
    builtin command "$@"
}
""")
        self.env["BASH_ENV"] = str(shell_env)

    def run_action(self, name, action_path=ACTION):
        github_env = self.root / "github-env"
        github_path = self.root / "github-path"
        github_env.touch()
        github_path.touch()
        env = dict(self.env, GITHUB_ENV=str(github_env), GITHUB_PATH=str(github_path),
                   TRACE=str(self.root / "trace"), LLVM_PREFIX=str(self.root / "llvm"),
                   TEST_SDKROOT=str(self.root / "macos sdk"), RUNNER_TEMP=str(self.root),
                   GITHUB_ACTION_PATH=str(action_path.parent))
        result = subprocess.run(["bash", "-e", "-c", action_script(name, action_path)], env=env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return github_env.read_text(), github_path.read_text(), (self.root / "trace").read_text()

    def test_macos_disk_cleanup_keeps_the_selected_xcode(self):
        self.executable(self.bin / "sudo", 'printf "%s\\n" "$*" >> "$TRACE"')
        xcodes = self.root / "Applications"
        for name in ("Xcode_15.4.app", "Xcode_16.4.app"):
            (xcodes / name).mkdir(parents=True)
        self.executable(self.bin / "xcode-select",
                        f'printf "{xcodes / "Xcode_16.4.app"}/Contents/Developer\\n"')
        self.env["TRACE"] = str(self.root / "trace")
        script = action_script("Free runner disk space (macOS)").replace(
            "/Applications/Xcode*.app", str(xcodes / "Xcode*.app"))
        result = subprocess.run(["bash", "-e", "-c", script], env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        trace = (self.root / "trace").read_text()
        self.assertIn("Xcode_15.4.app", trace)
        self.assertNotIn("Xcode_16.4.app", trace)

    def test_linux_action_installs_and_exports_matching_compilers(self):
        self.executable(self.bin / "sudo", 'printf "%s\\n" "$*" >> "$TRACE"')
        environment, _, trace = self.run_action("Install build tools (Linux)")
        self.assertIn("gcc-13 g++-13", trace)
        self.assertIn("libgflags-dev", trace)
        self.assertNotIn("ripgrep", trace)
        self.assertEqual(environment, "CC=gcc-13\nCXX=g++-13\n")

    def test_linux_action_checks_and_runs_a_static_gflags_consumer(self):
        compiler = self.bin / "cxx"
        self.executable(compiler, """
printf '%s\\n' "$*" >> "$TRACE"
cat >> "$TRACE"
while [ "$#" -gt 0 ]; do
  if [ "$1" = "-o" ]; then
    shift
    printf '#!/bin/sh\\nprintf "ABI check ran\\\\n" >> "$TRACE"\\n' > "$1"
    chmod +x "$1"
    exit 0
  fi
  shift
done
exit 1
""")
        self.env["CXX"] = str(compiler)
        _, _, trace = self.run_action("Verify Linux system C++ ABI")
        self.assertIn("GFLAGS_NAMESPACE::ParseCommandLineFlags", trace)
        self.assertIn("-Wl,-Bstatic -lgflags -Wl,-Bdynamic", trace)
        self.assertIn("ABI check ran", trace)

    def test_linux_action_propagates_a_gflags_link_failure(self):
        compiler = self.bin / "cxx"
        self.executable(compiler, "exit 1")
        env = dict(self.env, CXX=str(compiler), RUNNER_TEMP=str(self.root))
        result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c",
                                 action_script("Verify Linux system C++ ABI")],
                                env=env, text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)

    def fake_flex_prefix(self, prefix):
        self.executable(prefix / "bin/flex", """
if [ "$1" = "--version" ]; then echo "flex 2.7.21"; exit 0; fi
printf 'generate %s\n' "$*" >> "$TRACE"
while [ "$#" -gt 0 ]; do
  if [ "$1" = "-o" ]; then shift; printf "%s\n" "fixture scanner" > "$1"; exit 0; fi
  shift
done
exit 1
""")
        (prefix / "include").mkdir(parents=True, exist_ok=True)
        (prefix / "include/FlexLexer.h").write_text("fixture header\n")
        (prefix / "lib").mkdir(parents=True, exist_ok=True)
        (prefix / "lib/libfl.a").write_text("fixture runtime\n")

    def test_flex_probe_compiles_links_runs_and_rejects_wrong_header(self):
        gcc, gxx, ar = map(shutil.which, ("gcc", "g++", "ar"))
        if not all((gcc, gxx, ar)):
            self.skipTest("actual local compiler and static archiver unavailable")
        self.macos_tooling()
        prefix = self.root / "flex"
        self.executable(prefix / "bin/flex", r"""
if [ "$1" = "--version" ]; then echo "flex 2.7.21"; exit 0; fi
case "$*" in
  *scanner.cpp*)
    printf '%s\n' '#include <FlexLexer.h>' 'int main() { return 0; }' > scanner.cpp.tmp
    mv scanner.cpp.tmp scanner.cpp ;;
  *scanner.c*)
    printf '%s\n' 'extern int yywrap(void); int main(void){return yywrap()==1?0:1;}' > "$2" ;;
  *) exit 1 ;;
esac
""")
        header = prefix / "include/FlexLexer.h"
        header.write_text("#define YY_FLEXLEXER_MAJOR_VERSION 2\n"
                          "#define YY_FLEXLEXER_MINOR_VERSION 7\n"
                          "#define YY_FLEXLEXER_SUBMINOR_VERSION 21\n")
        source = self.root / "runtime.c"
        source.write_text("int yywrap(void) {return 1;}\n")
        obj = self.root / "runtime.o"
        subprocess.run([gcc, "-c", str(source), "-o", str(obj)], check=True)
        (prefix / "lib/libfl.a").unlink()
        subprocess.run([ar, "rcs", str(prefix / "lib/libfl.a"), str(obj)], check=True)
        compiler = self.root / "llvm17/bin"
        self.executable(compiler / "clang", f"exec {shlex.quote(gcc)} \"$@\"")
        self.executable(compiler / "clang++", f"exec {shlex.quote(gxx)} \"$@\"")
        self.executable(self.bin / "curl", "exit 22")
        env = dict(self.env, TRACE=str(self.root / "trace"), RUNNER_TEMP=str(self.root),
                   PANGROVA_LLVM_PREFIX=str(compiler.parent),
                   PANGROVA_BISON_BIN=str(self.root / "bison/bin/bison"),
                   SDKROOT=str(self.root), MACOSX_DEPLOYMENT_TARGET="13.0")
        script = ACTION.parent / "install-macos-flex.sh"
        result = subprocess.run(["bash", str(script)], env=env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), str(prefix))
        header.write_text(header.read_text().replace("MINOR_VERSION 7", "MINOR_VERSION 6"))
        result = subprocess.run(["bash", str(script)], env=env, text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("static assertion failed", result.stderr)

    def fake_flex_release(self, failure=""):
        archive = self.root / "flex-release.tar.gz"
        source = self.root / "release/flex-2.7.21"
        (source / "src").mkdir(parents=True)
        self.executable(source / "configure", """
printf '%s\n' "$*" >> "$TRACE"
test "$FLEX_FAILURE" != configure || exit 1
for arg in "$@"; do
  case "$arg" in --prefix=*) printf '%s\n' "${arg#--prefix=}" > prefix ;;
  esac
done
""")
        template = self.root / "template-flex"
        self.fake_flex_prefix(template)
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(source, arcname="flex-2.7.21")
        self.executable(self.bin / "curl", """
printf 'download %s\n' "$*" >> "$TRACE"
test "$FLEX_FAILURE" != download || exit 22
while [ "$#" -gt 0 ] && [ "$1" != "--output" ]; do shift; done
test "$#" -ge 2 || exit 1
cp "$FLEX_FIXTURE_ARCHIVE" "$2"
""")
        self.executable(self.bin / "shasum", """
printf '%s\n' "$*" >> "$TRACE"
read -r digest archive
printf 'digest %s\n' "$digest" >> "$TRACE"
test "$digest" = f85b538f997f50e3f391b87d051021aad41c4335b61a43bf82e82659044bb361 &&
  test -f "$archive" && test "$FLEX_FAILURE" != checksum && tar -tzf "$archive" >/dev/null
""")
        self.executable(self.bin / "make", """
printf 'make %s\n' "$*" >> "$TRACE"
test "$FLEX_FAILURE" != build || exit 1
for arg in "$@"; do
  case "$arg" in DESTDIR=*) destination="${arg#DESTDIR=}";; esac
done
if [ -n "${destination:-}" ]; then
  prefix="$(cat prefix)"
  mkdir -p "$(dirname "$destination$prefix")"
  cp -R "$FLEX_TEMPLATE" "$destination$prefix"
  if [ "$FLEX_FAILURE" = header ]; then rm "$destination$prefix/include/FlexLexer.h"; fi
fi
""")
        self.env.update(FLEX_FIXTURE_ARCHIVE=str(archive), FLEX_TEMPLATE=str(template), FLEX_FAILURE=failure)

    def macos_tooling(self, llvm_formula="llvm@17", bison_installed=True, flex_installed=True):
        for name in ("cmake", "ninja", "autoconf", "automake", "glibtoolize",
                     "pkg-config", "flex", "m4"):
            self.executable(self.bin / name, "exit 0")
        self.executable(self.bin / "bison", 'echo "bison (GNU Bison) 2.3"')
        bison = self.root / "bison/bin/bison"
        if bison_installed:
            self.executable(bison, 'echo "bison (GNU Bison) 3.8.2"')
        flex = self.root / "flex/bin/flex"
        if flex_installed:
            self.fake_flex_prefix(self.root / "flex")
        prefix = self.root / llvm_formula.replace("@", "")
        compiler = """
if [ "$1" = "--version" ]; then echo "Homebrew clang version 17.0.6"; exit 0; fi
printf 'compile %s\n' "$*" >> "$TRACE"
while [ "$#" -gt 0 ]; do
  if [ "$1" = "-o" ]; then
    shift
    printf '%s\n' '#!/bin/sh' 'exit 0' > "$1"
    chmod +x "$1"
    exit 0
  fi
  shift
done
exit 1
"""
        self.executable(prefix / "bin/clang++", compiler)
        self.executable(prefix / "bin/clang", compiler)
        self.executable(self.bin / "brew", f"""
printf 'auto-update=%s install-upgrade=%s\\n' "${{HOMEBREW_NO_AUTO_UPDATE:-}}" "${{HOMEBREW_NO_INSTALL_UPGRADE:-}}" >> "$TRACE"
printf '%s\\n' "$*" >> "$TRACE"
if [ "$1" = "--cache" ]; then
  printf '%s\n' "${{FLEX_CACHE_PATH:-}}"
  exit 0
fi
if [ "$1" = "--prefix" ]; then
  case "$2" in
    {llvm_formula}) printf '%s\\n' "{prefix}" ;;
    bison|flex) printf '%s/%s\\n' "$HOME" "$2" ;;
    *) exit 1 ;;
  esac
fi
if [ "$1" = "list" ]; then
  case "$3" in
    bison|flex) test -x "$HOME/$3/bin/$3"; exit $? ;;
  esac
fi
if [ "$1" = "install" ] && [ "$2" = "bison" ]; then
  mkdir -p "$HOME/bison/bin"
  printf '%s\\n' '#!/bin/sh' 'echo "bison (GNU Bison) 3.8.2"' > "$HOME/bison/bin/bison"
  chmod +x "$HOME/bison/bin/bison"
fi
if [ "$1" = "install" ] && [ "$2" = "flex" ]; then
  echo "unexpected rolling Homebrew Flex install" >&2
  exit 1
fi
""")
        sdk_root = self.root / "macos sdk"
        (sdk_root / "usr/include").mkdir(parents=True)
        self.executable(self.bin / "xcrun", 'if [ "$1" = "lipo" ]; then exit 0; fi; printf "%s\\n" "$TEST_SDKROOT"')
        return sdk_root, prefix

    def test_macos_action_exports_the_selected_llvm_prefix(self):
        self.without_ripgrep()
        sdk_root, prefix = self.macos_tooling()
        environment, path, trace = self.run_action("Install build tools (macOS)")
        self.assertIn("auto-update=1 install-upgrade=1", trace)
        self.assertNotIn("install llvm@17", trace)
        self.assertNotIn("ccache", trace)
        self.assertNotIn("update --quiet", trace)
        self.assertEqual(environment, f"PANGROVA_LLVM_PREFIX={prefix}\nSDKROOT={sdk_root}\n"
                                      f"MACOSX_DEPLOYMENT_TARGET=13.0\nPANGROVA_FLEX_PREFIX={self.root / 'flex'}\n")
        self.assertIn(f"{prefix / 'bin'}\n", path)
        self.assertIn(f"{self.root / 'bison/bin'}\n", path)
        self.assertNotIn("install bison\n", trace)
        self.assertNotIn("install flex\n", trace)
        self.assertNotIn("ripgrep", trace)

    def macos_cache_fixture(self, failure=""):
        archive = self.root / "release.tar.gz"
        release = self.root / "release/ccache"
        self.executable(release, 'printf "ccache version %s\n" "$CCACHE_FIXTURE_VERSION"')
        with tarfile.open(archive, "w:gz") as fixture:
            fixture.add(release, arcname="ccache-4.14.4-darwin/ccache")
        self.executable(self.bin / "brew", 'echo "unexpected brew call" >> "$TRACE"; exit 1')
        self.executable(self.bin / "curl", """
printf 'download %s\n' "$*" >> "$TRACE"
test "$CACHE_FAILURE" != download || exit 22
while [ "$#" -gt 0 ] && [ "$1" != '--output' ]; do shift; done
test "$#" -eq 2 || exit 1
cp "$CCACHE_FIXTURE_ARCHIVE" "$2"
""")
        self.executable(self.bin / "shasum", """
printf 'check %s\n' "$*" >> "$TRACE"
test "$*" = '-a 256 --check --status' || exit 1
read -r digest archive
printf 'digest %s\n' "$digest" >> "$TRACE"
test -f "$archive" && test "$CACHE_FAILURE" != checksum
""")
        self.executable(self.bin / "xcrun", """
printf '%s\n' "$*" >> "$TRACE"
# Apple lipo consumes all arguments after -verify_arch as architecture names.
test "$#" -eq 5 && test "$1" = lipo && test -x "$2" &&
    test "$3 $4 $5" = '-verify_arch x86_64 arm64' && test "$CACHE_FAILURE" != arch
""")
        paths = {kind: self.root / f"github-{kind}" for kind in ("env", "path")}
        result = subprocess.run(
            ["bash", "-e", "-c", action_script("Provision compiler cache (macOS)", MACOS_CACHE_ACTION)],
            env=dict(self.env, RUNNER_TEMP=str(self.root), TRACE=str(self.root / "trace"), CACHE_FAILURE=failure,
                     CCACHE_FIXTURE_ARCHIVE=str(archive),
                     CCACHE_FIXTURE_VERSION="4.14.3" if failure == "version" else "4.14.4",
                     GITHUB_ENV=str(paths["env"]), GITHUB_PATH=str(paths["path"])),
            text=True, capture_output=True)
        return result, paths

    def test_macos_compiler_cache_installs_only_the_verified_release(self):
        self.executable(self.bin / "ccache", 'echo "unexpected PATH ccache" >> "$TRACE"; exit 1')
        result, paths = self.macos_cache_fixture()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        trace = (self.root / "trace").read_text()
        self.assertIn("https://github.com/ccache/ccache/releases/download/v4.14.4/ccache-4.14.4-darwin.tar.gz", trace)
        self.assertIn("digest de1429cbcd37d761c5b01153aa99f6f7df7b9a6796d0bd6661bea72782954c72", trace)
        self.assertNotIn("unexpected", trace)
        tool_dir = Path(paths["path"].read_text().strip())
        self.assertIn(f"lipo {tool_dir / 'ccache'} -verify_arch x86_64 arm64", trace)
        self.assertTrue(os.access(tool_dir / "ccache", os.X_OK))
        self.assertFalse((tool_dir / "ccache.tar.gz").exists())
        environment = paths["env"].read_text()
        self.assertIn(f"CCACHE_DIR={self.root}/.cache/ccache", environment)
        self.assertIn("CCACHE_COMPILERCHECK=content", environment)
        self.assertIn("CCACHE_MAXSIZE=3G", environment)
        self.assertIn(f"CMAKE_CXX_COMPILER_LAUNCHER={tool_dir}/ccache", environment)
        self.assertIn(f"CMAKE_C_COMPILER_LAUNCHER={tool_dir}/ccache", environment)

    def test_macos_compiler_cache_failure_never_exports_a_launcher(self):
        for failure in ("download", "checksum", "arch", "version"):
            with self.subTest(failure=failure):
                result, paths = self.macos_cache_fixture(failure)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(paths["env"].exists())
                self.assertFalse(paths["path"].exists())

    def test_macos_action_installs_bison_when_only_the_system_version_exists(self):
        self.macos_tooling(bison_installed=False)
        _, path, trace = self.run_action("Install build tools (macOS)")
        self.assertIn("install bison\n", trace)
        self.assertIn(f"{self.root / 'bison/bin'}\n", path)

    def test_macos_action_never_installs_rolling_homebrew_flex(self):
        self.macos_tooling(flex_installed=False)
        self.fake_flex_release()
        environment, path, trace = self.run_action("Install build tools (macOS)")
        qualified = self.root / ".pangrova-tools/flex-2.7.21"
        self.assertNotIn("install flex", trace)
        self.assertIn(f"PANGROVA_FLEX_PREFIX={qualified}\n", environment)
        self.assertIn(f"{qualified / 'bin'}\n", path)
        self.assertTrue((qualified / "include/FlexLexer.h").is_file())
        self.assertIn("flex-2.7.21.tar.gz", trace)
        self.assertIn("--disable-nls", trace)

    def test_flex_source_cache_reuse_is_exact_and_read_only(self):
        self.macos_tooling(flex_installed=False)
        self.fake_flex_release()
        self.env["FLEX_CACHE_PATH"] = self.env["FLEX_FIXTURE_ARCHIVE"]
        original = Path(self.env["FLEX_CACHE_PATH"]).read_bytes()
        _, _, trace = self.run_action("Install build tools (macOS)")
        self.assertIn("--cache --build-from-source flex", trace)
        self.assertNotIn("download --proto", trace)
        self.assertEqual(Path(self.env["FLEX_CACHE_PATH"]).read_bytes(), original)

    def test_nonmatching_flex_source_cache_is_not_modified_or_used(self):
        self.macos_tooling(flex_installed=False)
        self.fake_flex_release()
        cache = self.root / "other-version.tar.gz"
        cache.write_bytes(b"not the pinned release")
        self.env["FLEX_CACHE_PATH"] = str(cache)
        _, _, trace = self.run_action("Install build tools (macOS)")
        self.assertIn("download --proto", trace)
        self.assertEqual(cache.read_bytes(), b"not the pinned release")

    def test_flex_source_failures_never_export_unqualified_prefix(self):
        for failure in ("download", "checksum", "configure", "build", "header"):
            with self.subTest(failure=failure):
                fixture = NativeToolchainTest()
                fixture.setUp()
                self.addCleanup(fixture.doCleanups)
                fixture.macos_tooling(flex_installed=False)
                fixture.fake_flex_release(failure)
                github_env = fixture.root / "github-env"
                github_path = fixture.root / "github-path"
                env = dict(fixture.env, GITHUB_ENV=str(github_env), GITHUB_PATH=str(github_path),
                           TRACE=str(fixture.root / "trace"), LLVM_PREFIX=str(fixture.root / "llvm"),
                           TEST_SDKROOT=str(fixture.root / "macos sdk"), RUNNER_TEMP=str(fixture.root),
                           GITHUB_ACTION_PATH=str(ACTION.parent))
                result = subprocess.run(["bash", "-e", "-c", action_script("Install build tools (macOS)")],
                                        env=env, text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(github_env.exists())
                self.assertFalse(github_path.exists())
                trace = (fixture.root / "trace").read_text()
                self.assertNotIn("install flex", trace)
                if failure in ("download", "checksum"):
                    self.assertNotIn("--disable-nls", trace)

    def test_macos_action_prefers_an_installed_newer_llvm_without_installing(self):
        _, prefix = self.macos_tooling(llvm_formula="llvm@18")
        environment, path, _ = self.run_action("Install build tools (macOS)")
        self.assertEqual(environment, f"PANGROVA_LLVM_PREFIX={prefix}\n"
                                      f"SDKROOT={self.root / 'macos sdk'}\n"
                                      f"MACOSX_DEPLOYMENT_TARGET=13.0\nPANGROVA_FLEX_PREFIX={self.root / 'flex'}\n")
        self.assertIn(f"{prefix / 'bin'}\n", path)

    def bootstrap(self, prefix=None, sdkroot=None, full=False, build_deps=False, arch="arm64"):
        self.executable(self.bin / "uname", f"""
case "$1" in
  -s) echo Darwin ;;
  -m) echo {arch} ;;
esac
""")
        for name in ("cmake", "ninja", "git", "cargo", "rustc", "autoconf",
                     "automake", "pkg-config", "glibtoolize", "xcode-select", "brew"):
            self.executable(self.bin / name, "exit 0")
        openssl = self.root / "OpenSSL 3"
        for name in ("include/openssl/ssl.h", "lib/libssl.a", "lib/libcrypto.a"):
            path = openssl / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        self.executable(self.bin / "brew", """
if [ "$*" = "--prefix openssl@3" ]; then
    printf '%s\\n' "$TEST_OPENSSL_PREFIX"
fi
""")
        self.executable(self.bin / "xcrun", 'printf "%s\\n" "$TEST_SDKROOT"')
        sdk = self.root / "macos sdk"
        (sdk / "usr/include").mkdir(parents=True, exist_ok=True)
        default = self.root / ".pangrova/llvm/bin/clang++"
        self.executable(default, 'if [ "$1" = -dumpversion ]; then echo 17.0.6; else echo default-clang; fi')
        env = dict(self.env, PANGROVA_HOME=str(self.root / ".pangrova"),
                   PANGROVA_NATIVE_BUILD_DIR=str(self.root / "build"),
                   PANGROVA_BREW=str(self.bin / "brew"), TEST_OPENSSL_PREFIX=str(openssl),
                   TEST_SDKROOT=str(sdk), CMAKE_BUILD_PARALLEL_LEVEL="1")
        env.pop("PANGROVA_LLVM_PREFIX", None)
        env.pop("SDKROOT", None)
        if prefix is not None:
            env["PANGROVA_LLVM_PREFIX"] = str(prefix)
        if sdkroot is not None:
            env["SDKROOT"] = str(sdkroot)
        if full:
            env.update(SKIP_DEPS="1", SKIP_VELOX="1")
            self.executable(self.root / "build/re2-contract-build/pangrova_re2_contract", "exit 0")
            deps = self.root / ".pangrova/native-deps"
            for name in ("bin/protoc", "bin/grpc_cpp_plugin"):
                self.executable(deps / name, "exit 0")
            for name in ("lib/cmake/protobuf/protobuf-config.cmake", "lib/cmake/grpc/gRPCConfig.cmake"):
                path = deps / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
        if build_deps:
            env["SKIP_DEPS"] = "0"
            env["TRACE"] = str(self.root / "cmake-trace")
            self.executable(self.bin / "cmake", """
printf 'ssl=%s\\npc=%s\\n' "$OPENSSL_ROOT_DIR" "$PKG_CONFIG_PATH" >> "$TRACE"
printf '%s\\n' "$@" >> "$TRACE"
""")
            for name in ("abseil-cpp", "protobuf", "re2", "grpc"):
                (self.root / "build" / name).mkdir(parents=True, exist_ok=True)
            copts = self.root / "build/abseil-cpp/absl/copts/AbseilConfigureCopts.cmake"
            copts.parent.mkdir(parents=True)
            copts.write_text('foreach(_arch IN ITEMS "x86_64" "arm64")\n')
        args = [] if full else ["--check-tools"]
        return subprocess.run(["/bin/bash", str(BOOTSTRAP), *args], env=env,
                              text=True, capture_output=True)

    def test_macos_intel_bootstrap_reaches_dependency_configure(self):
        self.without_ripgrep()
        result = self.bootstrap(full=True, build_deps=True, arch="x86_64")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        trace = (self.root / "cmake-trace").read_text()
        self.assertIn(str(self.root / "build/abseil-cpp"), trace)
        self.assertIn(str(self.root / "build/grpc"), trace)
        self.assertIn("-DgRPC_DOWNLOAD_ARCHIVES=OFF", trace.splitlines())
        self.assertNotIn("-DCMAKE_OSX_ARCHITECTURES=arm64", trace)

    def test_macos_arm_bootstrap_keeps_the_architecture_argument(self):
        result = self.bootstrap(full=True, build_deps=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("-DCMAKE_OSX_ARCHITECTURES=arm64",
                      (self.root / "cmake-trace").read_text())

    def test_macos_bootstrap_propagates_openssl3_to_dependency_builds_and_consumers(self):
        self.env["OPENSSL_ROOT_DIR"] = "/system/openssl@4"
        self.env["PKG_CONFIG_PATH"] = "/system/pkgconfig"
        result = self.bootstrap(full=True, build_deps=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        openssl = self.root / "OpenSSL 3"
        trace = (self.root / "cmake-trace").read_text()
        self.assertTrue(trace.startswith(f"ssl={openssl}\npc={openssl}/lib/pkgconfig:/system/pkgconfig\n"))
        self.assertIn(f"-DOPENSSL_ROOT_DIR={openssl}\n", trace)
        self.assertNotIn("/system/openssl@4", trace)
        env_file = self.root / ".pangrova/env.sh"
        activated = subprocess.check_output(
            ["bash", "-c", 'source "$1"; printf "%s\\n" "$OPENSSL_ROOT_DIR"', "bash", str(env_file)],
            env=self.env, text=True,
        )
        self.assertEqual(activated, f"{openssl}\n")

    def test_darwin_fbthrift_replaces_an_unqualified_cached_install(self):
        source = BOOTSTRAP.read_text()
        body = source.split("    install_fbthrift() {\n", 1)[1].split("\n    }", 1)[0]
        reuse = "    if [[ -f \"$fbthrift_stamp\" ]]; then\n" + source.split(
            '    if [[ -f "$fbthrift_stamp" ]]; then\n', 1
        )[1].split("\n  elif", 1)[0]
        prefix = self.root / "prefix"
        (prefix / "include").mkdir(parents=True)
        (prefix / "include/xxhash.h").touch()
        dependency_dir = self.root / "sources"
        builder = dependency_dir / "fbthrift/thrift/lib/cpp2/dynamic/TypeSystemBuilder.cpp"
        builder.parent.mkdir(parents=True)
        builder.write_text("    auto uninitDef = std::invoke([&]() -> TSDefinition {\n")
        stamp = prefix / ".pangrova-fbthrift-ready"
        stamp.touch()
        openssl = self.root / "OpenSSL 3"
        env = dict(self.env, INSTALL_PREFIX=str(prefix), DEPENDENCY_DIR=str(dependency_dir),
                   OPENSSL_PREFIX=str(openssl), FB_OS_VERSION="test-version", fbthrift_stamp=str(stamp))

        script = """
die() { printf '%s\\n' "$*" >&2; exit 1; }
wget_and_untar() { :; }
cmake_install_dir() { printf '%s\\n' "$@"; }
darwin_folly_has_release_archive() { return 0; }
run_and_time() {
    if [[ "$1" == install_fbthrift ]]; then install_fbthrift; fi
}
folly_alignment_digest=unused
install_fbthrift() {
""" + body + "\n}\n" + reuse
        result = subprocess.run(["bash", "-eu", "-c", script], env=env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(f"-DOPENSSL_ROOT_DIR={openssl}\n", result.stdout)
        self.assertEqual(stamp.read_text(), "openssl@3\n")

        reused = subprocess.run(["bash", "-eu", "-c", script], env=env, text=True, capture_output=True)
        self.assertEqual(reused.returncode, 0, reused.stdout + reused.stderr)
        self.assertEqual(reused.stdout, "")

    def test_optional_argument_arrays_preserve_empty_and_quoted_values(self):
        for script in (BOOTSTRAP, BOOTSTRAP.with_name("setup-native-asan-env.sh")):
            expansions = [line.strip().rstrip("\\").strip()
                          for line in script.read_text().splitlines()
                          if "[@]" in line and not line.lstrip().startswith("#")]
            self.assertTrue(expansions)
            for expansion in expansions:
                names = sorted(set(re.findall(r'\$\{(\w+)\[@\]', expansion)))
                for values in ([], ["-DPREFIX=/path with spaces", "-DOPTION=ON"]):
                    with self.subTest(script=script.name, expansion=expansion, values=values):
                        items = " ".join(shlex.quote(value) for value in values)
                        assignments = "; ".join(f"{name}=({items})" for name in names)
                        command = (f"set -eu; {assignments}; "
                                   'capture() { printf "%s\\n" "$#" "$@"; }; '
                                   f"capture {expansion}")
                        result = subprocess.run(["/bin/bash", "-c", command], env=self.env,
                                                text=True, capture_output=True)
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stdout.splitlines(),
                                         [str(len(values) * len(names)), *values * len(names)])

    def test_dependency_phase_prepares_sources_without_compiling_release_velox(self):
        sdk = self.root / "velox"
        (sdk / ".git").mkdir(parents=True)
        aws = sdk / "deps-install/lib/cmake/AWSSDK/AWSSDKConfig.cmake"
        aws.parent.mkdir(parents=True)
        aws.touch()
        self.executable(sdk / "scripts/setup-ubuntu.sh", 'printf "prepared duckdb=%s\\n" "$BUILD_DUCKDB" >> "$TRACE"')
        self.executable(self.bin / "git", "exit 0")
        self.executable(self.bin / "bash", "exit 0")
        self.executable(self.bin / "cmake", 'printf "compiled\\n%s\\n" "$@" >> "$TRACE"; exit 73')
        source = BOOTSTRAP.read_text()
        function = "\n".join(
            name + "() {" + source.split(f"\n{name}() {{", 1)[1].split("\n}\n", 1)[0] + "\n}"
            for name in ("prepare_velox_dependencies", "build_velox")
        )
        env = dict(self.env, VELOX_DIR=str(sdk), WORK_DIR=str(self.root),
                   VELOX_REF="fixture", GRPC_VERSION="fixture", PROTOBUF_VERSION="fixture",
                   ABSEIL_VERSION="fixture", OS="Linux", NPROC="1", CC="cc", CXX="c++",
                   # The isolated PATH may only expose an older system Python.
                   PANGROVA_FUNCTION_CONTRACT_PYTHON=sys.executable,
                   PANGROVA_PRODUCTION_BUILD="OFF", CMAKE_LAUNCHER_FLAGS="",
                   PANGROVA_CMAKE_BIN=str(self.bin / "cmake"), DEPS_PREFIX=str(self.root / "deps"),
                   PANGROVA_BOOTSTRAP_SCRIPT_DIR=str(BOOTSTRAP.parent))
        env.pop("BUILD_DUCKDB", None)
        for phase, expected in (("dependencies", 0), ("velox", 73)):
            with self.subTest(phase=phase):
                trace = self.root / f"{phase}-trace"
                command = ('set -euo pipefail\nlog() { :; }\nstep() { :; }\n'
                           'ensure_folly_compiler_abi() { :; }\n' + function + '\nbuild_velox\n')
                result = subprocess.run(["/bin/bash", "-c", command], text=True, capture_output=True,
                                        env=dict(env, PANGROVA_NATIVE_BUILD_PHASE=phase, TRACE=str(trace)))
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                observed = trace.read_text()
                self.assertIn("prepared duckdb=false", observed)
                self.assertEqual("compiled" in observed, phase == "velox")
                self.assertEqual("-DVELOX_ENABLE_DUCKDB=OFF" in observed, phase == "velox")
                if phase == "velox":
                    self.assertIn(f"-DPython3_EXECUTABLE={sys.executable}", observed.splitlines())

    def test_prepared_macos_velox_requires_prerequisites_and_does_not_rebuild_them(self):
        sdk = self.root / "velox"
        (sdk / ".git").mkdir(parents=True)
        self.executable(sdk / "scripts/setup-macos.sh", 'export INSTALL_PREFIX="$VELOX_DIR/deps-install"')
        for relative in ("lib/libfolly.a", "lib/cmake/Snappy/SnappyConfig.cmake",
                         "lib/libsnappy.a", "lib/cmake/AWSSDK/AWSSDKConfig.cmake"):
            output = sdk / "deps-install" / relative
            output.parent.mkdir(parents=True, exist_ok=True)
            output.touch()
        import hashlib
        patch = BOOTSTRAP.parent.parent / "patches/folly-2026.01.05-spookyhash-alignment.patch"
        stamp = sdk / "deps-install/.pangrova-folly-alignment"
        stamp.write_text(f"Release {hashlib.sha256(patch.read_bytes()).hexdigest()}\n")
        fbthrift = sdk / "deps-install/.pangrova-fbthrift-ready"
        fbthrift.write_text("openssl@3\n")
        self.executable(self.bin / "git", "exit 0")
        self.executable(self.bin / "bash", "exit 0")
        link = self.root / "libevent"
        for relative in ("include/event.h", "lib/libevent.a"):
            output = link / relative
            output.parent.mkdir(parents=True, exist_ok=True)
            output.touch()
        self.executable(self.bin / "brew", f'printf "%s\\n" "{link}"')
        source = BOOTSTRAP.read_text()
        functions = "\n".join(
            name + "() {" + source.split(f"\n{name}() {{", 1)[1].split("\n}\n", 1)[0] + "\n}"
            for name in ("darwin_folly_has_release_archive", "verify_prepared_velox_dependencies")
        )
        command = ('set -euo pipefail\nstep() { :; }\n'
                   'die() { echo "$*" >&2; exit 1; }\n'
                   'ensure_folly_compiler_abi() { printf "checked Folly ABI\\n"; }\n'
                   + functions + '\nverify_prepared_velox_dependencies')
        env = dict(self.env, OS="Darwin", SKIP_DEPS="1", VELOX_DIR=str(sdk),
                   PANGROVA_BREW=str(self.bin / "brew"),
                   PANGROVA_BOOTSTRAP_SCRIPT_DIR=str(BOOTSTRAP.parent),
                   GRPC_VERSION="fixture", PROTOBUF_VERSION="fixture", ABSEIL_VERSION="fixture")
        result = subprocess.run(["/bin/bash", "-c", command], env=env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("checked Folly ABI", result.stdout)
        fbthrift.unlink()
        result = subprocess.run(["/bin/bash", "-c", command], env=env,
                                text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("dependency installation is incomplete", result.stderr)
        result = subprocess.run(["/bin/bash", "-c", command], env=dict(env, OS="Linux"),
                                text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires a verified macOS dependency prefix", result.stderr)

    def test_darwin_snappy_requires_a_complete_static_package(self):
        source = BOOTSTRAP.read_text()
        provision = "ensure_darwin_snappy() {" + source.split(
            "\nensure_darwin_snappy() {", 1)[1].split("\n}", 1)[0] + "\n}"
        prefix = self.root / "dependency prefix"
        command = """
set -eu
die() { printf '%s\\n' "$*" >&2; exit 1; }
run_and_time() { "$@"; }
install_snappy() {
  printf 'install_snappy\\n'
  mkdir -p "$PREFIX/lib/cmake/Snappy" "$PREFIX/include"
  touch "$PREFIX/lib/cmake/Snappy/SnappyConfig.cmake" "$PREFIX/include/snappy.h"
  if [[ "$COMPLETE" == 1 ]]; then
    touch "$PREFIX/lib/libsnappy.a"
  fi
}
""" + provision + """
ensure_darwin_snappy "$PREFIX"
ensure_darwin_snappy "$PREFIX"
"""
        for complete in (False, True):
            with self.subTest(complete=complete):
                result = subprocess.run(
                    ["/bin/bash", "-c", command], capture_output=True, text=True,
                    env=dict(self.env, PREFIX=str(prefix), COMPLETE=str(int(complete))))
                self.assertEqual(result.stdout.splitlines(), ["install_snappy"])
                if complete:
                    self.assertEqual(result.returncode, 0, result.stderr)
                else:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("Pinned Snappy package is incomplete", result.stderr)

    def test_darwin_folly_requires_release_archive_and_current_alignment_stamp(self):
        source = BOOTSTRAP.read_text()
        name = "darwin_folly_has_release_archive"
        function = name + "() {" + source.split(f"\n{name}() {{", 1)[1].split("\n}", 1)[0] + "\n}"
        prefix = self.root / "cached dependency prefix"
        (prefix / "lib").mkdir(parents=True)
        stamp = prefix / ".pangrova-folly-alignment"
        archive = prefix / "lib/libfolly.a"
        command = function + f'\n{name} "$1" current-digest'

        for saved_receipt, has_archive, reuse in (
            (None, True, False),
            ("current-digest", True, False),
            ("Debug current-digest", True, False),
            ("Release old-digest", True, False),
            ("Release current-digest", False, False),
            ("Release current-digest", True, True),
        ):
            with self.subTest(saved_receipt=saved_receipt, has_archive=has_archive):
                if saved_receipt is None:
                    stamp.unlink(missing_ok=True)
                else:
                    stamp.write_text(saved_receipt + "\n")
                if has_archive:
                    archive.touch()
                else:
                    archive.unlink(missing_ok=True)
                result = subprocess.run(
                    ["/bin/bash", "-eu", "-c", command, "bash", prefix],
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode == 0, reuse, result.stderr)

    def darwin_libevent(self, mode, fixture):
        prefix = self.root / "brew formula"
        trace = self.root / "brew-log"
        self.executable(self.bin / "brew", """
printf '%s\\n' "$*" >> "$TRACE"
case "$*" in
  '--prefix libevent') [ "$FIXTURE" = no-prefix ] || printf '%s\\n' "$PREFIX" ;;
  'install --formula libevent')
    [ "$FIXTURE" != install-fails ] || exit 8
    [ "$HOMEBREW_NO_AUTO_UPDATE:$HOMEBREW_NO_INSTALL_UPGRADE" = 1:1 ] || exit 9
    mkdir -p "$PREFIX/include" "$PREFIX/lib"
    touch "$PREFIX/include/event.h" "$PREFIX/lib/libevent.dylib" ;;
  *) exit 10 ;;
esac
""")
        if fixture == "present":
            (prefix / "include").mkdir(parents=True)
            (prefix / "lib").mkdir()
            (prefix / "include/event.h").touch()
            (prefix / "lib/libevent.dylib").touch()
        helper = BOOTSTRAP.with_name("resolve-darwin-libevent.sh")
        cmd = ('die() { echo "$1" >&2; exit 1; }; '
               'source "$1"; selected="$(resolve_darwin_libevent "$2" "$3")"; '
               'printf "configure:%s\\n" "$selected" >> "$TRACE"')
        result = subprocess.run(
            ["/bin/bash", "-eu", "-c", cmd, "test", str(helper), str(self.bin / "brew"), mode],
            env=dict(self.env, TRACE=str(trace), PREFIX=str(prefix), FIXTURE=fixture),
            text=True, capture_output=True,
        )
        return result, prefix, trace.read_text().splitlines()

    def test_darwin_libevent_installs_before_configure(self):
        result, prefix, trace = self.darwin_libevent("install", "absent")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(trace, ["--prefix libevent", "install --formula libevent",
                                 "--prefix libevent", f"configure:{prefix}"])

    def test_darwin_libevent_reuses_an_installed_formula(self):
        result, prefix, trace = self.darwin_libevent("install", "present")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(trace, ["--prefix libevent", f"configure:{prefix}"])

    def test_darwin_libevent_fails_before_configure_on_install_error(self):
        result, _, trace = self.darwin_libevent("install", "install-fails")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("could not install libevent", result.stderr)
        self.assertEqual(trace, ["--prefix libevent", "install --formula libevent"])

    def test_darwin_libevent_fails_before_configure_without_resolved_prefix(self):
        result, _, trace = self.darwin_libevent("install", "no-prefix")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("libevent headers or library not found", result.stderr)
        self.assertEqual(trace, ["--prefix libevent", "install --formula libevent", "--prefix libevent"])

    def test_darwin_asan_libevent_check_does_not_install(self):
        result, _, trace = self.darwin_libevent("check", "absent")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("run setup-native-build-env.sh", result.stderr)
        self.assertEqual(trace, ["--prefix libevent"])

    def test_darwin_folly_builds_pass_the_formula_prefix(self):
        release = BOOTSTRAP.read_text()
        asan = BOOTSTRAP.with_name("setup-native-asan-env.sh").read_text()
        self.assertIn('resolve_darwin_libevent "$PANGROVA_BREW" install', release)
        self.assertIn('$INSTALL_PREFIX;$libevent_prefix;$HOMEBREW_PREFIX', release)
        self.assertIn('ensure_folly_compiler_abi "$libevent_prefix"', release)
        self.assertIn('$VELOX_DIR/deps-install;$libevent_prefix', release)
        self.assertIn('resolve_darwin_libevent "$PANGROVA_BREW"', asan)
        self.assertIn('$VELOX_HOME/deps-install${libevent_prefix:+;$libevent_prefix}', asan)

    def test_macos_boost_installer_passes_component_names_and_preserves_failure(self):
        source = BOOTSTRAP.read_text()
        installer = 'install_boost() {' + source.split('    install_boost() {', 1)[1].split(
            '\n    }', 1)[0] + '\n}'
        boost = self.root / 'dependency sources/boost'
        boost.mkdir(parents=True)
        self.executable(boost / 'bootstrap.sh', 'printf "%s\\n" "$@" > "$BOOTSTRAP_TRACE"')
        self.executable(boost / 'b2', 'printf "%s\\n" "$@" > "$TRACE"; exit "$BUILD_EXIT"')
        prepare = self.root / 'prepare-boost-source.sh'
        self.executable(prepare, 'printf "%s\\n" "$@" > "$PREPARE_TRACE"; exit "$PREPARE_EXIT"')
        env = dict(self.env, BOOST_VERSION='boost-1.84.0', DEPENDENCY_DIR=str(boost.parent),
                   PANGROVA_BOOST_PREPARE_SCRIPT=str(prepare), PREPARE_TRACE=str(self.root / 'prepare-trace'),
                   INSTALL_PREFIX=str(self.root / 'install prefix'), NPROC='2', SUDO='',
                   TRACE=str(self.root / 'b2-trace'), BOOTSTRAP_TRACE=str(self.root / 'bootstrap-trace'))
        for exit_code in (0, 37):
            with self.subTest(exit_code=exit_code):
                result = subprocess.run(
                    ['/bin/bash', '-c', 'set -euo pipefail\n' +
                     installer + '\ninstall_boost\n'], env=dict(env, BUILD_EXIT=str(exit_code), PREPARE_EXIT='0'),
                    capture_output=True, text=True)
                self.assertEqual(result.returncode, exit_code, result.stdout + result.stderr)
                self.assertEqual((self.root / 'prepare-trace').read_text().splitlines(),
                                 ['boost-1.84.0', str(boost.parent)])
                self.assertEqual((self.root / 'bootstrap-trace').read_text().splitlines(),
                                 [f'--prefix={self.root / "install prefix"}'])
                self.assertEqual((self.root / 'b2-trace').read_text().splitlines(),
                                 ['-j2', '-d0', 'install', 'threading=multi', '--without-python',
                                  '--without-log'])
        (self.root / 'bootstrap-trace').unlink()
        result = subprocess.run(['/bin/bash', '-c', 'set -euo pipefail\n' + installer + '\ninstall_boost\n'],
                                env=dict(env, BUILD_EXIT='0', PREPARE_EXIT='7'), capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.root / 'bootstrap-trace').exists())

    def test_macos_bootstrap_patches_folly_sources_before_configure(self):
        source = BOOTSTRAP.read_text()
        self.assertIn('folly-2026.01.05-openssl-asn1.patch', source)
        self.assertIn('folly-2026.01.05-openssl-const.patch', source)
        self.assertLess(source.index('apply_folly_source_patches "$DEPENDENCY_DIR/folly"'),
                        source.index('cmake_install_dir folly'))
        const_patch = (ROOT / 'pangrova-velox/patches/'
                       'folly-2026.01.05-openssl-const.patch').read_text()
        for patched_file in ('folly/io/async/ssl/OpenSSLUtils.cpp',
                             'folly/ssl/OpenSSLCertUtils.cpp'):
            self.assertIn(patched_file, const_patch)
        self.assertIn('wangle-2026.01.05-openssl-const.patch', source)
        self.assertIn('fizz-2026.01.05-openssl-const.patch', source)
        self.assertIn('folly-2026.01.05-libcxx-exception-path.patch', source)
        self.assertIn('apply_dependency_source_patches "$dir"', source)
        exception_patch = (ROOT / 'pangrova-velox/patches/'
                           'folly-2026.01.05-libcxx-exception-path.patch').read_text()
        self.assertIn('folly/lang/Exception.cpp', exception_patch)
        wangle_patch = (ROOT / 'pangrova-velox/patches/'
                        'wangle-2026.01.05-openssl-const.patch').read_text()
        self.assertIn('wangle/ssl/SSLUtil.cpp', wangle_patch)
        fizz_patch = (ROOT / 'pangrova-velox/patches/'
                      'fizz-2026.01.05-openssl-const.patch').read_text()
        self.assertIn('fizz/protocol/test/CertUtil.h', fizz_patch)

    def test_macos_bootstrap_prefers_explicit_llvm_prefix(self):
        prefix = self.root / "selected toolchain"
        self.executable(prefix / "bin/clang++",
                        'if [ "$1" = -dumpversion ]; then echo 17.0.6; else echo selected-clang; fi')
        result = self.bootstrap(prefix)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Using selected-clang", result.stdout)
        self.assertIn(f"Using macOS SDK {self.root / 'macos sdk'}", result.stdout)
        self.assertNotIn("default-clang", result.stdout)

    def test_macos_bootstrap_rejects_an_invalid_explicit_prefix(self):
        result = self.bootstrap(self.root / "missing")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("check PANGROVA_LLVM_PREFIX", result.stderr)

    def test_macos_bootstrap_keeps_the_existing_default(self):
        result = self.bootstrap()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Using default-clang", result.stdout)

    def test_macos_bootstrap_preserves_the_requested_sdk(self):
        sdk = self.root / "requested sdk"
        (sdk / "usr/include").mkdir(parents=True)
        result = self.bootstrap(sdkroot=sdk)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(f"Using macOS SDK {sdk}", result.stdout)

    def test_macos_bootstrap_resolves_a_named_sdk(self):
        result = self.bootstrap(sdkroot="macosx")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(f"Using macOS SDK {self.root / 'macos sdk'}", result.stdout)

    def test_macos_bootstrap_rejects_an_invalid_sdk(self):
        result = self.bootstrap(sdkroot=self.root / "missing sdk")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("macOS SDK headers not found", result.stderr)

    def test_macos_bootstrap_uses_sdk_libcxx_with_llvm_18(self):
        prefix = self.root / "selected toolchain"
        sdk_headers = self.root / "macos sdk/usr/include/c++/v1"
        sdk_headers.mkdir(parents=True)
        (sdk_headers / "__config").touch()
        compiler = prefix / "bin/clang++"
        self.executable(compiler, """
case "$1" in
  -dumpversion) echo 18.1.8; exit ;;
  --version) echo 'clang version 18.1.8'; exit ;;
esac
[ "$MACOSX_DEPLOYMENT_TARGET" = 13.0 ] || exit 1
printf '%s\\n' "$@" > "${0%/*}/arguments"
while [ "$1" != -o ]; do shift; done
printf '#!/usr/bin/env bash\\nexit 0\\n' > "$2"
chmod +x "$2"
""")
        result = self.bootstrap(prefix, full=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(f"Using macOS SDK libc++ headers at {sdk_headers}", result.stdout)
        self.assertEqual((compiler.parent / "arguments").read_text().splitlines()[:3],
                         ["-nostdinc++", "-isystem", str(sdk_headers)])
        drivers = list((self.root / ".pangrova/toolchain").glob("*/clang++"))
        self.assertEqual(len(drivers), 1)
        env_file = self.root / ".pangrova/env.sh"
        self.assertIn(f'export CXX="{drivers[0]}"', env_file.read_text())

    def test_macos_bootstrap_requires_sdk_libcxx_with_llvm_18(self):
        prefix = self.root / "selected toolchain"
        self.executable(prefix / "bin/clang++", "echo 18.1.8")
        result = self.bootstrap(prefix)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("macOS SDK does not contain libc++ headers", result.stderr)

    def test_macos_bootstrap_records_the_sdk_and_deployment_target_for_later_builds(self):
        self.env["MACOSX_DEPLOYMENT_TARGET"] = "13.3"
        result = self.bootstrap(full=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        env_file = self.root / ".pangrova/env.sh"
        del self.env["MACOSX_DEPLOYMENT_TARGET"]
        result = subprocess.run(["bash", "-c",
                                 'source "$1"; printf "%s\\n" "$SDKROOT" "$MACOSX_DEPLOYMENT_TARGET"',
                                 "test", str(env_file)], env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), [str(self.root / "macos sdk"), "13.3"])


if __name__ == "__main__":
    unittest.main()
