"""Local configuration/read-predicate tests; never a real FUSE provider test."""
import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

_path = Path(__file__).resolve().parents[1] / "acceptance/storage_acceleration_mount_preflight.py"
_spec = importlib.util.spec_from_file_location("mount_preflight", _path)
preflight = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(preflight)


class StorageAccelerationMountPreflightTest(unittest.TestCase):
    def test_exact_private_read_only_mount_record(self):
        juice = r"12 1 0:8 / /private\040mount ro,relatime - fuse.juicefs ignored rw,user_id=1000"
        self.assertEqual(preflight.mount_record(juice, "/private mount", "juicefs-ce"),
                         (12, "fuse.juicefs"))
        alluxio = juice.replace("fuse.juicefs", "fuse.alluxio-fuse")
        self.assertEqual(preflight.mount_record(alluxio, "/private mount", "alluxio"),
                         (12, "fuse.alluxio-fuse"))

    def test_reject_wrong_provider_path_overlay_shared_or_writable(self):
        valid = "12 1 0:8 / /mount ro,relatime - fuse.juicefs ignored rw,user_id=1000"
        for invalid in (
            valid.replace("/mount", "/other"),
            valid.replace("fuse.juicefs", "ext4"),
            valid.replace("ro,relatime", "rw,relatime"),
            valid + ",allow_other",
            valid + ",allow_root",
            valid + "\n" + valid.replace("12 1", "13 1"),
        ):
            with self.assertRaises(ValueError):
                preflight.mount_record(invalid, "/mount", "juicefs-ce")
        with self.assertRaises(ValueError):
            preflight.mount_record(valid, "/mount", "alluxio")

    def test_local_fixture_identity_and_rejection(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = root / preflight.FIXTURE_NAME
            fixture.write_bytes(preflight.FIXTURE_BYTES)
            fixture.chmod(0o600)
            fd = preflight._open_mount(str(root))
            try:
                mount_id = preflight._fd_mount_id(fd)
                first = preflight.read_fixture(fd, mount_id)
                second = preflight.read_fixture(fd, mount_id)
                self.assertEqual(first[1], second[1])
                with self.assertRaises(ValueError):
                    preflight.read_fixture(fd, mount_id + 1)
                other = root / "linked-alias"
                os.link(fixture, other)
                with self.assertRaises(ValueError):
                    preflight.read_fixture(fd, mount_id)
                other.unlink()
                fixture.write_bytes(b"x" * len(preflight.FIXTURE_BYTES))
                with self.assertRaises(ValueError):
                    preflight.read_fixture(fd, mount_id)
                fixture.write_bytes(preflight.FIXTURE_BYTES)
                fixture.chmod(0o644)
                with self.assertRaises(ValueError):
                    preflight.read_fixture(fd, mount_id)
                fixture.unlink()
                fixture.symlink_to("absent")
                with self.assertRaises(OSError):
                    preflight.read_fixture(fd, mount_id)
            finally:
                os.close(fd)
            # Local directory never qualifies as an actual provider mount.
            with self.assertRaises(ValueError):
                preflight.observe(str(root), "juicefs-ce")

    def test_fixed_non_aligned_range_and_partial_reads(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = root / preflight.FIXTURE_NAME
            fixture.write_bytes(preflight.FIXTURE_BYTES)
            fixture.chmod(0o600)
            fd = preflight._open_mount(str(root))
            try:
                mount_id = preflight._fd_mount_id(fd)
                actual_pread = os.pread
                with patch.object(preflight.os, "pread", wraps=actual_pread) as observed:
                    first = preflight.read_fixture(fd, mount_id, "exact-range")
                    second = preflight.read_fixture(fd, mount_id, "exact-range")
                    self.assertEqual(first[1], second[1])
                    self.assertEqual([(call.args[1], call.args[2]) for call in observed.call_args_list],
                                     [(1031, 251), (1031, 251)])
                positions = []
                def partial(read_fd, size, offset):
                    positions.append(offset)
                    return actual_pread(read_fd, min(257, size), offset)
                with patch.object(preflight.os, "pread", side_effect=partial):
                    preflight.read_fixture(fd, mount_id, "exact-range")
                self.assertEqual(positions, [251, 508, 765, 1022, 1279])
                with patch.object(preflight.os, "pread", return_value=b""):
                    with self.assertRaisesRegex(ValueError, "truncated"):
                        preflight.read_fixture(fd, mount_id, "exact-range")
                with patch.object(preflight.os, "pread", wraps=actual_pread) as observed:
                    with self.assertRaises(ValueError):
                        preflight.read_fixture(fd, mount_id + 1, "exact-range")
                    observed.assert_not_called()
                    with self.assertRaisesRegex(ValueError, "Unsupported"):
                        preflight.read_fixture(fd, mount_id, "any-file")
                    observed.assert_not_called()
                changed = bytearray(preflight.FIXTURE_BYTES)
                changed[300] ^= 1
                fixture.write_bytes(changed)
                with self.assertRaises(ValueError):
                    preflight.read_fixture(fd, mount_id, "exact-range")
                fixture.write_bytes(preflight.FIXTURE_BYTES[:-1])
                with self.assertRaises(ValueError):
                    preflight.read_fixture(fd, mount_id, "exact-range")
            finally:
                os.close(fd)

    def test_mount_ancestor_symlink_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "target"
            target.mkdir(mode=0o700)
            (root / "link").symlink_to(target)
            with self.assertRaises(OSError):
                preflight._open_mount(str(root / "link"))


if __name__ == "__main__":
    unittest.main()
