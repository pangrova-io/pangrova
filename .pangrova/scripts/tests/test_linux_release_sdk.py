"""Test strict Linux SDK artifact boundaries without building the SDK."""
import importlib.util
import io
import json
import os
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / (name + ".py"))
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


archive = load("validate-linux-sdk-archive")
identity = load("linux-sdk-install-identity")


def stream(entries):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name, kind, target in entries:
            info = tarfile.TarInfo(name)
            if kind == "file":
                data = b"archive content"
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
            else:
                info.type = {"dir": tarfile.DIRTYPE, "link": tarfile.SYMTYPE,
                             "hardlink": tarfile.LNKTYPE, "device": tarfile.CHRTYPE}[kind]
                info.linkname = target
                tar.addfile(info)
    buf.seek(0)
    return tarfile.open(fileobj=buf, mode="r")


class LinuxReleaseSdkTest(unittest.TestCase):
    def test_real_handoff_preflight_distinguishes_host_miss_from_corruption(self):
        """Execute the real validation gates on a tiny sealed bundle with injected host identities."""
        script = (SCRIPTS / "linux-release-sdk-stage.sh").read_text()
        functions = script.split('case "$operation" in', 1)[0]
        with tempfile.TemporaryDirectory() as work:
            work = Path(work)
            global_root = work / "global"
            for component in identity.ALLOWED:
                (global_root / component).mkdir(parents=True)
            prefix_source = work / "prefix"
            (prefix_source / "native-deps").mkdir(parents=True)
            (prefix_source / "velox").mkdir()
            (prefix_source / "env.sh").write_text("actual")
            bundle = work / "bundle"
            bundle.mkdir()
            subprocess.run(["tar", "--zstd", "-cf", str(bundle / "prefix.tar.zst"), "-C",
                            str(prefix_source), "env.sh", "native-deps", "velox"], check=True)
            install = work / "install"
            (install / "lib").mkdir(parents=True)
            (install / "lib/a").write_text("new actual library")
            subprocess.run(["tar", "--zstd", "-cf", str(bundle / "install.tar.zst"), "-C",
                            str(install), "lib/a"], check=True)
            (bundle / "install-identity.json").write_text(json.dumps({
                "lib/a": {"before": None, "after": identity.object_identity(install / "lib/a", install)}
            }))
            (bundle / "unchanged-link-inputs.json").write_text("{}")
            marker = "pangrova-sdk-source-roster-v1"
            sources = "fake-source-sha  pinned/source"
            current = f"current-host\n{marker}\n{sources}\n"
            (bundle / "producer.txt").write_text("producer-run=1\nproducer-revision=test\n")
            members = ["prefix.tar.zst", "install.tar.zst", "install-identity.json",
                       "unchanged-link-inputs.json", "dependency-identity.txt", "build-abi.txt", "producer.txt"]
            exit_marker = work / "linux-sdk-incompatibility"
            selected = work / "selected"
            harness = work / "harness.sh"
            harness.write_text(functions + """
# Inject only fake host identity and private temp paths. Actual SHA,
# archive structure, preimage checks and incompatibility logic are unchanged.
global="$TEST_GLOBAL"
root="$TEST_ROOT"
script_dir="$TEST_SCRIPTS"
bundle="$TEST_BUNDLE"
dependency_identity() { printf '%s' "$TEST_CURRENT"; }
toolchain_identity() { printf 'current-abi\n'; }
validate_bundle
""")
            env = dict(os.environ, GITHUB_RUN_ID="1", GITHUB_SHA="test", GITHUB_WORKSPACE=str(work),
                       RUNNER_TEMP=str(work), CC="cc", CXX="c++", TEST_GLOBAL=str(global_root),
                       TEST_ROOT=str(selected), TEST_SCRIPTS=str(SCRIPTS), TEST_BUNDLE=str(bundle),
                       TEST_CURRENT=current)

            def check(sealed, abi, expected, corrupt=False, broken_receipt=False,
                      broken_unchanged=False, unchanged_text=None, extra_receipt_key=False):
                install_entry = {"after": identity.object_identity(install / "lib/a", install)}
                if not broken_receipt:
                    install_entry["before"] = None
                if extra_receipt_key:
                    install_entry["unexpected"] = True
                (bundle / "install-identity.json").write_text(json.dumps({"lib/a": install_entry}))
                (bundle / "unchanged-link-inputs.json").write_text(
                    unchanged_text if unchanged_text is not None else "[]" if broken_unchanged else "{}")
                exit_marker.unlink(missing_ok=True)
                (bundle / "dependency-identity.txt").write_text(sealed)
                (bundle / "build-abi.txt").write_text(abi)
                with (bundle / "checksums.sha256").open("wb") as out:
                    subprocess.run(["sha256sum", *members], cwd=bundle, stdout=out, check=True)
                if corrupt:
                    (bundle / "build-abi.txt").write_text("tampered")
                result = subprocess.run(["bash", str(harness)], env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertEqual(exit_marker.exists(), expected == 42)
                self.assertFalse(selected.exists())
                self.assertFalse((global_root / "lib/a").exists())

            check(current, "current-abi\n", 0)
            check(current.replace("current-host", "other-host"), "current-abi\n", 42)
            check(current, "other-abi\n", 42)
            check(current.replace(sources, "different-source"), "current-abi\n", 1)
            check(current.replace(marker, "unknown"), "current-abi\n", 1)
            check(current.replace("current-host", "other-host"), "current-abi\n", 1, corrupt=True)
            check(current.replace("current-host", "other-host"), "current-abi\n", 1,
                  broken_receipt=True)
            # A malformed unchanged receipt must also never classify as a miss.
            check(current.replace("current-host", "other-host"), "current-abi\n", 1,
                  broken_unchanged=True)

            # Reproduce the actual UBSan host mismatch without silently
            # excluding any Python bytecode from the native SDK roster.
            cache = global_root / "lib/python3.12/dist-packages/argcomplete/__pycache__/__init__.cpython-312.pyc"
            cache.parent.mkdir(parents=True)
            cache.write_bytes(b"producer cache")
            cache_key = cache.relative_to(global_root).as_posix()
            unchanged_text = json.dumps({cache_key: identity.object_identity(cache)})
            cache.write_bytes(b"consumer cache")
            check(current, "current-abi\n", 42, unchanged_text=unchanged_text)
            check(current.replace(sources, "different-source"), "current-abi\n", 1,
                  unchanged_text=unchanged_text)
            check(current, "current-abi\n", 1, corrupt=True, unchanged_text=unchanged_text)
            check(current, "current-abi\n", 1, extra_receipt_key=True, unchanged_text=unchanged_text)
            check(current, "current-abi\n", 1, unchanged_text=json.dumps({cache_key: ["file", 420, 0, "invalid"]}))
            check(current, "current-abi\n", 1, unchanged_text=json.dumps({"lib/a": identity.object_identity(cache)}))
            check(current, "current-abi\n", 1, unchanged_text="{" + json.dumps(cache_key) + ":null," +
                  json.dumps(cache_key) + ":null}")
            # The strict post-activation check must remain fatal on exactly
            # the same mismatch: no local-build path after mutation.
            (bundle / "unchanged-link-inputs.json").write_text(unchanged_text)
            strict = subprocess.run(["python3", str(SCRIPTS / "linux-sdk-install-identity.py"),
                                     "verify-unchanged", str(global_root), str(bundle / "unchanged-link-inputs.json"),
                                     "--receipt", str(bundle / "install-identity.json")], capture_output=True)
            self.assertEqual(strict.returncode, 1)

    def test_changed_receipt_rejects_bool_size_and_mode_before_host_mismatch(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            for component in identity.ALLOWED:
                (root / component).mkdir()
            path = root / "lib/a"
            path.write_bytes(b"x")
            after = identity.object_identity(path)
            receipt = root / "receipt.json"
            for position in (1, 2):
                malformed = after.copy()
                malformed[position] = True
                receipt.write_text(json.dumps({"lib/a": {"before": None, "after": malformed}}))
                with self.assertRaises(ValueError):
                    identity.load_receipt(root, receipt)
            receipt.write_text(json.dumps({"lib/a": {"before": None, "after": after}}))
            self.assertEqual(identity.load_receipt(root, receipt)["lib/a"]["after"], after)

    def test_prefix_has_all_roots_and_safe_soname_chain(self):
        entries = [("env.sh", "file", ""), ("native-deps", "dir", ""), ("velox", "dir", ""),
                   ("native-deps/lib", "dir", ""),
                   ("native-deps/lib/liba.so.1.2", "file", ""),
                   ("native-deps/lib/liba.so.1", "link", "liba.so.1.2"),
                   ("native-deps/lib/liba.so", "link", "liba.so.1")]
        with tempfile.TemporaryDirectory() as work, stream(entries) as tar:
            self.assertEqual(len(archive.validate(tar, "prefix", Path(work))), len(entries))

    def test_archive_rejects_outside_paths_and_special_files(self):
        for entries in (
                [("../usr/local/lib/x", "file", "")],
                [("/usr/local/lib/x", "file", "")],
                [("etc/shadow", "file", "")],
                [("lib/x", "device", "")],
                [("lib/x", "file", ""), ("lib/x", "file", "")],
                [("lib/x", "link", "../../etc/passwd")],
                [("lib/x", "link", "y"), ("lib/y", "link", "x")],
                [("lib/x", "link", "y"), ("lib/x/nested", "file", "")],
                [("lib/x", "hardlink", "lib/not-archived")],
                [("lib/x", "dir", "")]):
            with self.subTest(entries=entries), tempfile.TemporaryDirectory() as work, stream(entries) as tar:
                with self.assertRaises(ValueError):
                    archive.validate(tar, "install", Path(work))

    def test_prefix_rejects_lexical_escape_via_intermediate_symlink(self):
        entries = [("env.sh", "file", ""), ("native-deps", "dir", ""), ("velox", "dir", ""),
                   ("native-deps/lib/a", "file", ""), ("native-deps/lib/alias", "link", "../../velox"),
                   ("native-deps/lib/pointer", "link", "alias/../../lib/a")]
        with tempfile.TemporaryDirectory() as work, stream(entries) as tar:
            with self.assertRaisesRegex(ValueError, "noncanonical SDK link traversal"):
                archive.validate(tar, "prefix", Path(work))

    def test_unchanged_link_inputs_have_exact_roster_and_bytes(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work) / "install"
            root.mkdir()
            for component in identity.ALLOWED:
                (root / component).mkdir()
            existing = root / "lib/unchanged.a"
            existing.write_bytes(b"stable")
            before, marker, listing, receipt, unchanged = [Path(work) / name for name in ("before", "marker", "list", "receipt", "unchanged")]
            identity.capture(root, before)
            marker.touch()
            (root / "lib/new.a").write_bytes(b"new")
            identity.delta(root, before, marker, listing, receipt, unchanged)
            identity.verify_unchanged(root, unchanged, receipt)
            existing.write_bytes(b"changed")
            with self.assertRaises(ValueError):
                identity.verify_unchanged(root, unchanged, receipt)
            existing.write_bytes(b"stable")
            (root / "lib/unsealed.a").touch()
            with self.assertRaises(ValueError):
                identity.verify_unchanged(root, unchanged, receipt)

    def test_archive_rejects_existing_symlink_parent(self):
        with tempfile.TemporaryDirectory() as work, tempfile.TemporaryDirectory() as other:
            root = Path(work)
            (root / "lib").symlink_to(other, target_is_directory=True)
            with stream([("lib/x", "file", "")]) as tar:
                with self.assertRaises(ValueError):
                    archive.validate(tar, "install", root)

    def test_decompresses_and_requires_exact_install_receipt_roster(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "lib").mkdir()
            (root / "lib" / "a").write_text("actual")
            tar_path = root / "bundle.tar.zst"
            subprocess.run(["tar", "--zstd", "-cf", str(tar_path), "-C", str(root), "lib/a"], check=True)
            receipt = root / "receipt.json"
            receipt.write_text(json.dumps({"lib/a": {"before": None, "after": identity.object_identity(root / "lib/a", root)}}))
            command = ["python3", str(SCRIPTS / "validate-linux-sdk-archive.py"),
                       "install", str(tar_path), str(root), "--receipt", str(receipt)]
            self.assertEqual(subprocess.run(command, capture_output=True).returncode, 0)
            for shape in (["file", 0o644, 6, "0" * 64], ["file", 0o755, 6, identity.object_identity(root / "lib/a", root)[3]]):
                receipt.write_text(json.dumps({"lib/a": {"before": None, "after": shape}}))
                self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)
            receipt.write_text(json.dumps({"lib/b": {"before": None, "after": []}}))
            self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)

    def test_global_symlink_content_and_link_identity_are_verified_before_install(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "lib").mkdir()
            target = root / "lib" / "library.so.1"
            target.write_bytes(b"same")
            link = root / "lib" / "library.so"
            link.symlink_to(target.name)
            receipt = {"lib/library.so": {"before": None, "after": identity.object_identity(link, root)},
                       "lib/library.so.1": {"before": None, "after": identity.object_identity(target, root)}}
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w") as out:
                out.add(link, arcname="lib/library.so")
                out.add(target, arcname="lib/library.so.1")
            for expected, good in ((receipt, True), ({**receipt, "lib/library.so": {
                    "before": None, "after": ["symlink", 0o777, "other", "lib/other", receipt["lib/library.so.1"]["after"]]}}, False)):
                buf.seek(0)
                with tarfile.open(fileobj=buf, mode="r|") as tar:
                    if good:
                        self.assertEqual(len(archive.validate(tar, "install", root, expected)), 2)
                    else:
                        with self.assertRaises(ValueError):
                            archive.validate(tar, "install", root, expected)

    def test_preimage_and_after_identity_positive_and_tamper_negative(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work) / "install"
            root.mkdir()
            for component in identity.ALLOWED:
                (root / component).mkdir()
            observed = root / "lib" / "liboriginal.a"
            observed.write_bytes(b"old")
            preimage = Path(work) / "before.json"
            marker = Path(work) / "marker"
            listing = Path(work) / "files"
            receipt = Path(work) / "receipt.json"
            identity.capture(root, preimage)
            marker.touch()
            # Ensure the actual install modification is strictly after the marker.
            for _ in range(100):
                observed.write_bytes(b"new")
                if observed.stat().st_ctime_ns > marker.stat().st_ctime_ns:
                    break
            identity.delta(root, preimage, marker, listing, receipt)
            self.assertEqual(listing.read_bytes(), b"lib/liboriginal.a\x00")
            identity.verify(root, receipt, "after")
            with self.assertRaises(ValueError):
                identity.verify(root, receipt, "before")
            observed.write_bytes(b"old")
            identity.verify(root, receipt, "before")
            observed.write_bytes(b"wrong")
            with self.assertRaises(ValueError):
                identity.verify(root, receipt, "after")

    def test_installed_symlink_identity_binds_resolved_file_bytes(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work) / "install"
            root.mkdir()
            for component in identity.ALLOWED:
                (root / component).mkdir()
            target = root / "lib" / "library.so.1"
            target.write_bytes(b"original SDK")
            link = root / "lib" / "library.so"
            link.symlink_to(target.name)
            first = identity.object_identity(link, root)
            target.write_bytes(b"changed SDK")
            self.assertNotEqual(identity.object_identity(link, root), first)
            link.unlink()
            link.symlink_to("/etc/passwd")
            with self.assertRaises(ValueError):
                identity.object_identity(link, root)

    def test_removed_original_system_file_is_never_silently_recreated(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work) / "install"
            root.mkdir()
            for component in identity.ALLOWED:
                (root / component).mkdir()
            original = root / "lib" / "original"
            original.write_text("known")
            before = Path(work) / "before"
            marker = Path(work) / "marker"
            identity.capture(root, before)
            marker.touch()
            original.unlink()
            with self.assertRaisesRegex(ValueError, "deleted an existing runner file"):
                identity.delta(root, before, marker, Path(work) / "list", Path(work) / "receipt")


if __name__ == "__main__":
    unittest.main()
