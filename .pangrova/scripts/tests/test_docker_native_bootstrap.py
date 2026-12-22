"""Check that the pinned container builder stages native bootstrap inputs."""

from pathlib import Path
import hashlib
import os
import re
import shlex
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
DOCKERFILE = ROOT / "deploy/docker/Dockerfile.native-build"
ATOMIC_PATCH = "pangrova-velox/patches/velox-darwin-atomic-link.patch"


def copy_source_exists(root: Path, source: str) -> bool:
    path = root / source
    if any(marker in path.name for marker in "*?["):
        return any(candidate.exists() for candidate in path.parent.glob(path.name))
    return path.exists()


class DockerNativeBootstrapTest(unittest.TestCase):
    def setUp(self):
        # Treat multi-line RUN instructions as one and ignore comments.
        self.instructions = re.sub(r"\\\n\s*", " ", DOCKERFILE.read_text()).splitlines()

    def test_local_copy_sources_exist(self):
        copies = [shlex.split(line)[1:] for line in self.instructions
                  if line.startswith("COPY ") and not line.startswith("COPY --from=")]
        self.assertTrue(copies)
        for copy in copies:
            for source in copy[:-1]:
                with self.subTest(source=source):
                    self.assertTrue(copy_source_exists(ROOT, source), f"missing Docker build input: {source}")

    def test_native_rename_excludes_only_local_build_and_dependency_residue(self):
        legacy = "pangrova-worker-native"
        current = "pangrova-velox"
        build_paths = ("build/Makefile", "build-debug/build.ninja", "deps-install/receipt",
                       "deps-download/archive.tar.gz")
        source_paths = (f"{legacy}/README.md", f"{legacy}/src/Unexpected.cpp",
                        f"{current}/CMakeLists.txt", f"{current}/src/Expected.cpp",
                        f"examples/{legacy}/build/Makefile")
        # Git uses its own matcher on disk, independent of a developer's global ignore rules.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", "--template=", str(root)], check=True)
            (root / ".gitignore").write_bytes((ROOT / ".gitignore").read_bytes())
            expected_git = {f"{module}/{path}" for module in (legacy, current) for path in build_paths}
            for name in (*expected_git, *source_paths):
                p = root / name
                p.parent.mkdir(parents=True, exist_ok=True)
                p.touch()
            result = subprocess.run(
                ["git", "-c", "core.excludesFile=/dev/null", "check-ignore", "--stdin"],
                cwd=root, input="".join(f"{name}\n" for name in (*expected_git, *source_paths)),
                capture_output=True, text=True, check=True,
            )
            # The existing Git glob **/build-*/ and dependency exclusions
            # intentionally protect other generated paths too.
            self.assertEqual(set(result.stdout.splitlines()), expected_git)
        # Require literal, descendant-scoped context exclusions so ordinary source
        # and other modules are not masked, and forbid late override rules.
        rules = [line.strip() for line in (ROOT / ".dockerignore").read_text().splitlines()
                 if line.strip() and not line.lstrip().startswith("#")]
        expected_docker = {f"{module}/{path}" for module in (legacy, current)
                           for path in ("build", "build-*", "deps-download", "deps-install")}
        self.assertLessEqual(expected_docker, set(rules))
        for module in (legacy, current):
            self.assertNotIn(module, rules)
            self.assertNotIn(f"{module}/**", rules)
            self.assertFalse(any(line.startswith(f"!{module}/") for line in rules))

    def test_native_and_release_contexts_stage_both_rust_source_owners(self):
        release = (ROOT / "deploy/docker/Dockerfile").read_text()
        rust_owners = ("pangrova-lance", "pangrova-filesystem/pangrova-filesystem-native")
        for source in rust_owners:
            with self.subTest(source=source):
                native_copy = f"COPY {source}/ /workspace/{source}/"
                self.assertIn(native_copy, self.instructions)
                self.assertLess(self.instructions.index(native_copy),
                                next(index for index, line in enumerate(self.instructions)
                                     if line.startswith("RUN ") and "build-lance-ffi.sh" in line))
                self.assertIn(f"COPY {source}/ /expected/{source}/", release.splitlines())
        verifier = (ROOT / "deploy/docker/verify-native-source.sh").read_text()
        for path in ("pangrova-lance/include", "pangrova-lance/Cargo.lock",
                     "pangrova-filesystem/pangrova-filesystem-native/include"):
            self.assertIn(path, verifier)

    def test_copy_source_patterns_require_an_existing_match(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertFalse(copy_source_exists(root, "velox-runtime-*.patch"))
            (root / "velox-runtime-owned.patch").touch()
            self.assertTrue(copy_source_exists(root, "velox-runtime-*.patch"))
            self.assertTrue(copy_source_exists(root, "velox-runtime-owned.patch"))
            self.assertFalse(copy_source_exists(root, "missing.patch"))
            self.assertFalse(copy_source_exists(root, "velox-runtime-*.json"))

    def test_velox_atomic_patch_is_staged_before_velox_bootstrap(self):
        velox_bootstrap = next(i for i, line in enumerate(self.instructions)
                               if line.startswith("RUN ") and "PANGROVA_NATIVE_BUILD_PHASE=velox" in line)
        self.assertIn(f"COPY {ATOMIC_PATCH} /workspace/{ATOMIC_PATCH}",
                      self.instructions[:velox_bootstrap])

    @staticmethod
    def split_native_cache_inputs(instructions):
        dependency = next(i for i, line in enumerate(instructions)
                          if line.startswith("RUN ") and "SKIP_VELOX=1" in line)
        system = next(i for i, line in enumerate(instructions)
                      if line.startswith("RUN ") and "build-static-system-deps.sh" in line)
        velox = next(i for i, line in enumerate(instructions)
                     if line.startswith("RUN ") and "PANGROVA_NATIVE_BUILD_PHASE=velox" in line)
        if not dependency < system < velox:
            raise ValueError("Production Native build phases are out of dependency order")

        def copied_sources(lines):
            return {part for line in lines if line.startswith("COPY ") and not line.startswith("COPY --from=")
                    for part in shlex.split(line)[1:-1]}

        first_layers = copied_sources(instructions[:system])
        velox_sources = copied_sources(instructions[system:velox])
        contract_roots = ("pangrova-protocol/tools/function-contracts/",
                          "pangrova-protocol/src/main/resources/function-contracts/")
        if any(path.startswith(contract_roots) or "velox-runtime" in path for path in first_layers):
            raise ValueError("Velox contract input leaks into the fixed dependency cache")
        return first_layers, velox_sources

    def test_production_foundation_cache_is_independent_of_velox_registry_changes(self):
        foundation, velox = self.split_native_cache_inputs(self.instructions)
        for path in (
            "pangrova-velox/bin/setup-native-build-env.sh",
            "pangrova-velox/cmake/dependency-checks/re2/",
            "deploy/docker/build-static-system-deps.sh",
            "pangrova-velox/jni_exported_symbols.map",
        ):
            self.assertIn(path, foundation)
        for path in (
            "pangrova-velox/bin/apply-velox-patches.sh",
            "pangrova-velox/bin/record-function-provenance.sh",
            "pangrova-velox/bin/materialize-velox-patch.py",
            "pangrova-velox/patches/velox-runtime.json",
            "pangrova-velox/patches/velox-runtime-*.patch",
            "pangrova-velox/tools/function-contracts/FunctionGenerationIdentity.cpp",
            "pangrova-protocol/tools/function-contracts/generate_execution_selection.py",
            "pangrova-protocol/src/main/resources/function-contracts/execution-selection.json",
        ):
            self.assertIn(path, velox)
            self.assertNotIn(path, foundation)

    def test_premature_registry_copy_invalidates_the_foundation_cache(self):
        for path in ("pangrova-velox/patches/velox-runtime-*.patch",
                     "pangrova-protocol/src/main/resources/function-contracts/execution-selection.json"):
            with self.subTest(path=path):
                early = next(line for line in self.instructions if line.startswith("COPY ") and path in line)
                mutated = [early, *(line for line in self.instructions if line != early)]
                with self.assertRaisesRegex(ValueError, "leaks into the fixed dependency cache"):
                    self.split_native_cache_inputs(mutated)

    def test_direct_and_container_builds_use_the_same_lz4_archive(self):
        container = " ".join(self.instructions)
        url = re.search(r"https://codeload\.github\.com/lz4/lz4/tar\.gz/refs/tags/v[^ ]+",
                        container)
        self.assertIsNotNone(url)
        for mode in ("build", "asan"):
            with self.subTest(mode=mode):
                script = ROOT / f"pangrova-velox/bin/setup-native-{mode}-env.sh"
                self.assertIn('export ARROW_LZ4_URL="${ARROW_LZ4_URL:-' + url[0] + '}"',
                              script.read_text())

    def test_release_and_asan_bootstrap_use_the_same_upstream_snappy_archive(self):
        url = "https://codeload.github.com/google/snappy/tar.gz/refs/tags/1.1.10"
        for mode in ("build", "asan"):
            with self.subTest(mode=mode):
                script = ROOT / f"pangrova-velox/bin/setup-native-{mode}-env.sh"
                self.assertIn('export ARROW_SNAPPY_URL="${ARROW_SNAPPY_URL:-' + url + '}"',
                              script.read_text())

    def test_libunwind_pic_check_rescans_the_same_archives_as_the_production_link(self):
        script = (ROOT / "deploy/docker/build-static-libunwind.sh").read_text()
        compiler_link = script.split('-fPIC -shared -Wl,-z,defs', 1)[1].split(' -o ', 1)[0]
        self.assertRegex(compiler_link, r'--start-group "\$prefix/lib/libunwind\.a" '
                                         r'"\$prefix/lib/libunwind-\$\{arch\}\.a"')
        self.assertLess(compiler_link.index('libunwind-${arch}.a'),
                        compiler_link.index('-Wl,--end-group'))

    def test_libunwind_release_asset_keeps_the_exact_existing_digest(self):
        script = (ROOT / "deploy/docker/build-static-libunwind.sh").read_text()
        self.assertIn("sha256=4a6aec666991fb45d0889c44aede8ad6eb108071c3554fcdff671f9c94794976",
                      script)
        self.assertIn("https://github.com/libunwind/libunwind/releases/download/"
                      "v${version}/libunwind-${version}.tar.gz", script)
        self.assertIn("https://download.savannah.nongnu.org/releases/libunwind/"
                      "libunwind-${version}.tar.gz", script)
        self.assertIn("--proto-redir '=https'", script)

    def exercise_pinned_fetch(self, mode):
        # Controlled transport fixture only: run the actual production
        # download policy, real sha256sum, and final-file publication.
        with tempfile.TemporaryDirectory(prefix="pinned-native-fetch-") as directory:
            root = Path(directory)
            fixture = root / "fixture"
            fixture.write_bytes(b"fixed release archive test bytes")
            log = root / "transports"
            curl = root / "curl"
            curl.write_text(
                "#!/usr/bin/env python3\n"
                "from pathlib import Path\n"
                "import os, sys\n"
                "url=next(arg for arg in sys.argv[1:] if arg.startswith('https://'))\n"
                "output=Path(sys.argv[sys.argv.index('-o')+1])\n"
                "with open(os.environ['FETCH_TEST_LOG'], 'a') as stream:\n"
                "    stream.write(url+'\\n')\n"
                "mode=os.environ['FETCH_TEST_MODE']\n"
                "if mode=='unavailable' or (mode=='fallback' and 'primary' in url):\n"
                "    output.write_bytes(b'partial transport bytes')\n"
                "    sys.exit(22)\n"
                "if mode=='corrupt' and 'primary' in url:\n"
                "    output.write_bytes(b'different archive content')\n"
                "else:\n"
                "    output.write_bytes(Path(os.environ['FETCH_TEST_FIXTURE']).read_bytes())\n")
            curl.chmod(0o755)
            output = root / "archive.tar.gz"
            script = ROOT / "deploy/docker/build-static-libunwind.sh"
            primary = "https://primary.example.invalid/archive"
            backup = "https://backup.example.invalid/archive"
            env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ["PATH"],
                       FETCH_TEST_MODE=mode, FETCH_TEST_LOG=str(log),
                       FETCH_TEST_FIXTURE=str(fixture))
            result = subprocess.run(
                ["bash", "-c", 'source "$1"; fetch_pinned_archive "$2" "$3" "$4" "$5"',
                 "bash", str(script), str(output),
                 hashlib.sha256(fixture.read_bytes()).hexdigest(), primary, backup],
                env=env, capture_output=True, text=True, check=False)
            self.assertFalse(Path(str(output) + ".part").exists())
            attempts = log.read_text().splitlines()
            if mode in ("normal", "fallback"):
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(output.read_bytes(), fixture.read_bytes())
                self.assertEqual(attempts, [primary] if mode == "normal" else [primary, backup])
            else:
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())
                self.assertEqual(attempts, [primary] if mode == "corrupt" else [primary, backup])

    def test_pinned_source_success_uses_verified_bytes_once(self):
        self.exercise_pinned_fetch("normal")

    def test_transport_failure_uses_verified_alternate_without_partial_file(self):
        self.exercise_pinned_fetch("fallback")

    def test_digest_mismatch_does_not_try_an_alternate_or_publish_archive(self):
        self.exercise_pinned_fetch("corrupt")

    def test_all_transport_failures_leave_no_archive(self):
        self.exercise_pinned_fetch("unavailable")

    def test_production_builds_and_link_checks_pic_boost_and_curl(self):
        boost_patch = "pangrova-velox/patches/velox-linux-production-pic-boost.patch"
        velox_bootstrap = next(i for i, line in enumerate(self.instructions)
                               if line.startswith("RUN ") and "PANGROVA_NATIVE_BUILD_PHASE=velox" in line)
        self.assertIn(f"COPY {boost_patch} /workspace/{boost_patch}",
                      self.instructions[:velox_bootstrap])
        self.assertEqual((ROOT / boost_patch).read_text().count("cflags=-fPIC cxxflags=-fPIC"), 2)
        bootstrap = (ROOT / "pangrova-velox/bin/setup-native-build-env.sh").read_text()
        self.assertIn('git apply "$boost_patch"', bootstrap)
        curl = (ROOT / "deploy/docker/build-static-curl.sh").read_text()
        self.assertIn("-DCMAKE_POSITION_INDEPENDENT_CODE=ON", curl)
        for source, archive in ((bootstrap, "libboost_filesystem.a"), (curl, "libcurl.a")):
            with self.subTest(archive=archive):
                probe = source.split("-shared -Wl,-z,defs,-z,text -Wl,--whole-archive", 1)[1]
                self.assertIn(archive, probe.split("-Wl,--no-whole-archive", 1)[0])

    def test_production_link_checks_the_rebuilt_system_archives(self):
        script = (ROOT / "deploy/docker/build-static-system-deps.sh").read_text()
        for package in ("libbz2-dev", "libzstd-dev", "libevent-dev", "libicu-dev", "libxml2-dev"):
            self.assertIn(f"download_source {package}", script)
        prepare = (ROOT / "deploy/docker/prepare-static-system-sources.sh").read_text()
        self.assertIn("${source:Package}=${source:Version}", prepare)
        self.assertIn('source --download-only --only-source "$reference"', prepare)
        self.assertIn('sha256sum -c SHA256SUMS', prepare)
        self.assertIn('dpkg-source -x', prepare)
        self.assertNotIn("apt-get", script)
        acquire_index = next(i for i, line in enumerate(self.instructions)
                             if line.startswith("RUN ") and "apt-get install" in line)
        acquisition = self.instructions[acquire_index]
        self.assertLess(acquisition.index("deb-src"), acquisition.index("apt-get update"))
        self.assertLess(acquisition.index("apt-get update"), acquisition.index("apt-get install"))
        self.assertLess(acquisition.index("apt-get install"),
                        acquisition.index("prepare-static-system-sources.sh"))
        self.assertLess(acquisition.index("prepare-static-system-sources.sh"),
                        acquisition.index("rm -rf /var/lib/apt/lists"))
        self.assertIn("COPY deploy/docker/prepare-static-system-sources.sh "
                      "/workspace/prepare-static-system-sources.sh",
                      self.instructions[:acquire_index])
        self.assertIn('-Wl,-z,defs,-z,text -Wl,--version-script="$version_map"', script)
        preflight_index = next(i for i, line in enumerate(self.instructions)
                               if line.startswith("RUN bash /workspace/build-static-system-deps.sh"))
        velox_index = next(i for i, line in enumerate(self.instructions)
                           if line.startswith("RUN ") and "PANGROVA_NATIVE_BUILD_PHASE=velox" in line)
        self.assertLess(preflight_index, velox_index)

    def test_folly_source_and_bootstrap_patches_are_staged_before_velox(self):
        velox_bootstrap = next(i for i, line in enumerate(self.instructions)
                               if line.startswith("RUN ") and "PANGROVA_NATIVE_BUILD_PHASE=velox" in line)
        copies = " ".join(line for line in self.instructions[:velox_bootstrap]
                          if line.startswith("COPY "))
        for patch in ("velox-folly-common-build.patch", "velox-folly-alignment-build.patch",
                      "folly-2026.01.05-openssl-const.patch",
                      "folly-2026.01.05-spookyhash-alignment.patch"):
            with self.subTest(patch=patch):
                self.assertIn(f"pangrova-velox/patches/{patch}", copies)


if __name__ == "__main__":
    unittest.main()
