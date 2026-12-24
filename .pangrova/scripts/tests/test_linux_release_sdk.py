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
