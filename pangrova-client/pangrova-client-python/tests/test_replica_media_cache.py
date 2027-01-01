"""Local simulation of read-only replica qualification; never real JuiceFS/Alluxio."""
from __future__ import annotations

import hashlib
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pangrova.integrations.cache import (AlluxioReadOnlyReplicaCache, CacheProviderKind,
                                         ExactFileIdentity, JuiceFSReadOnlyReplicaCache,
                                         LocalVerifiedMediaCache, MountObservation, MountQualification,
                                         UnavailableCache, create_cache)
from pangrova.integrations.cache import replica as replica_module


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _identity(payload: bytes, *, tenant: str = "tenant-a", version: str = "object-v1",
              acl: str = "acl-1") -> ExactFileIdentity:
    return ExactFileIdentity(
        tenant=tenant,
        store_incarnation="store-incarnation-1",
        object_version=version,
        sha256=_digest(payload),
        size=len(payload),
        offset=0,
        length=len(payload),
        schema_identity="jpeg-v1",
        acl_generation=acl,
        retention_generation="retention-7",
    )


class _Authorization:
    def __init__(self):
        self.revoked = False
        self.calls = 0

    def __call__(self, identity):
        self.calls += 1
        if self.revoked:
            raise PermissionError("The original media authorization was revoked")


class _Loader:
    def __init__(self, payload: bytes):
        self.payload = payload
        self.calls = 0

    def __call__(self, identity):
        self.calls += 1
        return self.payload


class SimulatedMountProbe:
    """Test-only stand-in for OS/FUSE mount observation; not a real provider probe."""

    def __init__(self, root: Path, *, provider: str = "JUICEFS", provider_version: str = "1.1.0-ce",
                 filesystem_type: str = "fuse.juicefs", mount_id: int = 7):
        self.root = Path(root)
        self.provider = provider
        self.provider_version = provider_version
        self.filesystem_type = filesystem_type
        self.mount_id = mount_id
        self.live = True
        self.observations = 0

    def observe(self, qualification):
        self.observations += 1
        if not self.live:
            raise OSError("Simulated mount is unmounted")
        if (not isinstance(qualification, MountQualification)
                or qualification.provider != self.provider
                or qualification.provider_version != self.provider_version
                or qualification.filesystem_type != self.filesystem_type):
            raise ValueError("Simulated mount differs from the requested qualification")
        info = os.lstat(self.root)
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise OSError("Simulated mount root is not a real directory")
        return MountObservation(
            provider=self.provider,
            provider_version=self.provider_version,
            mount=qualification.mount,
            filesystem_type=self.filesystem_type,
            read_only=True,
            private=True,
            mount_id=self.mount_id,
            root_device=info.st_dev,
            root_inode=info.st_ino,
        )


def _qualification(mount: Path, *, provider: str = "JUICEFS", filesystem_type: str = "fuse.juicefs",
                   provider_version: str = "1.1.0-ce", mount_id: int = 7) -> MountQualification:
    return MountQualification(
        provider=provider,
        provider_version=provider_version,
        mount=str(mount),
        filesystem_type=filesystem_type,
        read_only=True,
        private=True,
        mount_id=mount_id,
    )


def _snapshot(root: Path) -> dict:
    entries = {}
    for path in sorted(root.rglob("*")):
        info = path.lstat()
        relative = str(path.relative_to(root))
        entries[relative] = (
            stat.S_IFMT(info.st_mode), stat.S_IMODE(info.st_mode), info.st_nlink,
            info.st_ino, info.st_size, info.st_mtime_ns,
            path.read_bytes() if stat.S_ISREG(info.st_mode) else None,
            os.readlink(path) if stat.S_ISLNK(info.st_mode) else None,
        )
    return entries


def _seed_replica(root: Path, identity: ExactFileIdentity, payload: bytes) -> Path:
    path = root / (identity.cache_key + ".bin")
    path.write_bytes(payload)
    path.chmod(0o400)
    return path


class ReadOnlyReplicaCacheTest(unittest.TestCase):
    def test_injected_qualification_and_live_probe_fail_closed(self):
        with tempfile.TemporaryDirectory() as temporary:
            mount = Path(temporary).resolve() / "mount"
            mount.mkdir(mode=0o700)
            good = _qualification(mount)
            self.assertEqual(good.provider, "JUICEFS")
            alluxio = _qualification(mount, provider="ALLUXIO", filesystem_type="fuse.alluxio")
            alluxio_fuse = _qualification(mount, provider="ALLUXIO", filesystem_type="fuse.alluxio-fuse")

            for change in (
                {"provider": "OTHER"}, {"provider_version": ""}, {"provider_version": " v1"},
                {"mount": "relative/mount"}, {"mount": "/"}, {"mount": str(mount) + "/"},
                {"mount": str(mount) + "/../mount"}, {"mount": str(mount) + " "},
                {"filesystem_type": "fuse.alluxio"}, {"read_only": False}, {"private": False},
                {"mount_id": -1}, {"mount_id": True},
            ):
                with self.subTest(change=change):
                    values = {
                        "provider": good.provider, "provider_version": good.provider_version,
                        "mount": good.mount, "filesystem_type": good.filesystem_type,
                        "read_only": good.read_only, "private": good.private,
                        "mount_id": good.mount_id,
                    } | change
                    with self.assertRaises(ValueError):
                        MountQualification(**values)

            probe = SimulatedMountProbe(mount)
            adapter = JuiceFSReadOnlyReplicaCache(good, probe)
            self.assertIsInstance(adapter, JuiceFSReadOnlyReplicaCache)
            self.assertEqual(adapter.kind, "JUICEFS")
            self.assertIs(adapter.available, True)
            self.assertEqual(adapter.provider_version, "1.1.0-ce")
            self.assertIn("JUICEFS 1.1.0-ce", adapter.diagnostic())
            self.assertIn("read_only=True private=True", adapter.diagnostic())
            self.assertGreaterEqual(probe.observations, 1)

            alluxio_adapter = AlluxioReadOnlyReplicaCache(alluxio, SimulatedMountProbe(
                mount, provider="ALLUXIO", filesystem_type="fuse.alluxio"))
            self.assertEqual(alluxio_adapter.kind, "ALLUXIO")
            AlluxioReadOnlyReplicaCache(alluxio_fuse, SimulatedMountProbe(
                mount, provider="ALLUXIO", filesystem_type="fuse.alluxio-fuse"))

            # An adapter cannot accept a qualification for another provider/fs.
            with self.assertRaises(ValueError):
                JuiceFSReadOnlyReplicaCache(alluxio, SimulatedMountProbe(
                    mount, provider="ALLUXIO", filesystem_type="fuse.alluxio"))
            with self.assertRaises(ValueError):
                AlluxioReadOnlyReplicaCache(good, probe)
            with self.assertRaises(TypeError):
                JuiceFSReadOnlyReplicaCache("not-a-qualification", probe)
            with self.assertRaises(TypeError):
                JuiceFSReadOnlyReplicaCache(good, object())

            unmounted = SimulatedMountProbe(mount)
            unmounted.live = False
            with self.assertRaises(ValueError):
                JuiceFSReadOnlyReplicaCache(good, unmounted)
            mismatched = SimulatedMountProbe(mount, mount_id=99)
            with self.assertRaises(ValueError):
                JuiceFSReadOnlyReplicaCache(good, mismatched)
            wrong_version = SimulatedMountProbe(mount, provider_version="1.0.0-ce")
            with self.assertRaises(ValueError):
                JuiceFSReadOnlyReplicaCache(good, wrong_version)
            mount.chmod(0o755)
            try:
                with self.assertRaises(ValueError):
                    JuiceFSReadOnlyReplicaCache(good, probe)
            finally:
                mount.chmod(0o700)

    def test_factory_accepts_only_exact_injected_qualification_and_probe(self):
        with tempfile.TemporaryDirectory() as temporary:
            mount = Path(temporary).resolve() / "mount"
            mount.mkdir(mode=0o700)
            juice = _qualification(mount)
            alluxio = _qualification(mount, provider="ALLUXIO", filesystem_type="fuse.alluxio-fuse")
            probe = SimulatedMountProbe(mount)
            self.assertIsInstance(create_cache("juicefs", qualification=juice, probe=probe),
                                  JuiceFSReadOnlyReplicaCache)
            alluxio_probe = SimulatedMountProbe(mount, provider="ALLUXIO", filesystem_type="fuse.alluxio-fuse")
            self.assertIsInstance(create_cache(CacheProviderKind.ALLUXIO, qualification=alluxio,
                                               probe=alluxio_probe), AlluxioReadOnlyReplicaCache)
            self.assertIsInstance(create_cache("JUICEFS"), UnavailableCache)
            with self.assertRaises(ValueError):
                create_cache("JUICEFS", qualification=juice)
            with self.assertRaises(ValueError):
                create_cache("JUICEFS", probe=probe)
            with self.assertRaises(ValueError):
                create_cache("JUICEFS", qualification=alluxio, probe=probe)
            with self.assertRaises(ValueError):
                create_cache("ALLUXIO", qualification=juice, probe=probe)
            with self.assertRaises(ValueError):
                create_cache("JUICEFS", qualification=juice, probe=probe, root=mount)
            with self.assertRaises(ValueError):
                create_cache("JUICEFS", qualification=juice, probe=probe,
                             backend=type("Backend", (), {"available": True, "kind": "JUICEFS"})())
            with self.assertRaises(ValueError):
                create_cache("NONE", qualification=juice, probe=probe)
            with self.assertRaises(ValueError):
                create_cache("LOCAL", root=mount, qualification=juice)
            with self.assertRaises(ValueError):
                create_cache("JUICEFS", qualification="not-qualified", probe=probe)

    def test_preseeded_hit_miss_and_fallback_on_unmount_tamper_or_mismatch_without_writes(self):
        payload = b"exact-authorized-replica-bytes"
        identity = _identity(payload)
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary).resolve()
            mount = base / "mount"
            mount.mkdir(mode=0o700)
            qualification = _qualification(mount)
            probe = SimulatedMountProbe(mount)
            adapter = JuiceFSReadOnlyReplicaCache(qualification, probe, max_entry_bytes=len(payload))
            loader = _Loader(payload)
            authorization = _Authorization()
            before_seed = _snapshot(mount)

            # A missing replica never writes and falls back to the original loader.
            handle = adapter.read(identity, loader, authorization)
            self.assertEqual(handle.read_at(0, identity.length), payload)
            handle.close()
            self.assertEqual((adapter.hits, adapter.misses, adapter.failures, loader.calls), (0, 1, 1, 1))
            self.assertEqual(_snapshot(mount), before_seed)
            self.assertEqual(list(mount.iterdir()), [])

            # External pre-seeding of the exact identity makes the next read a replica hit.
            entry = _seed_replica(mount, identity, payload)
            seeded = _snapshot(mount)
            try:
                handle = adapter.read(identity, loader, authorization)
                self.assertEqual(handle.read_all(), payload)
                handle.close()
                self.assertEqual((adapter.hits, adapter.misses, loader.calls), (1, 1, 1))
                self.assertEqual(_snapshot(mount), seeded)

                # Same-length tamper and truncation fall back without repairing or writing the mount.
                entry.chmod(0o600)
                entry.write_bytes(b"X" * len(payload))
                entry.chmod(0o400)
                tampered = _snapshot(mount)
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual((adapter.hits, adapter.misses, loader.calls), (1, 2, 2))
                self.assertEqual(_snapshot(mount), tampered)

                entry.chmod(0o600)
                entry.write_bytes(payload[:-1])
                entry.chmod(0o400)
                truncated = _snapshot(mount)
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual(loader.calls, 3)
                self.assertEqual(_snapshot(mount), truncated)

                entry.chmod(0o600)
                entry.write_bytes(payload)
                entry.chmod(0o644)
                wide = _snapshot(mount)
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual(loader.calls, 4)
                self.assertEqual(_snapshot(mount), wide)
                entry.chmod(0o400)

                # Replaced by a symlink: never followed and outside target is untouched.
                outside = base / "outside"
                outside.write_bytes(payload)
                outside_before = outside.read_bytes()
                entry.unlink()
                entry.symlink_to(outside)
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual(loader.calls, 5)
                self.assertTrue(entry.is_symlink())
                self.assertEqual(outside.read_bytes(), outside_before)
                entry.unlink()
                entry = _seed_replica(mount, identity, payload)

                # Unmount or live mount identity change falls back to the original loader.
                probe.live = False
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual(loader.calls, 6)
                probe.live = True
                probe.mount_id = 8
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual(loader.calls, 7)
                probe.mount_id = qualification.mount_id
                probe.provider_version = "9.9.9"
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual(loader.calls, 8)
                probe.provider_version = qualification.provider_version

                # The live private-mode check rejects a widening mount even if a probe claimed private.
                mount.chmod(0o755)
                widened = _snapshot(mount)
                self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
                self.assertEqual(loader.calls, 9)
                self.assertEqual(_snapshot(mount), widened)
                mount.chmod(0o700)

                # An oversized identity is never admitted to the bounded replica reader.
                large = _identity(payload * 16)
                self.assertEqual(adapter.read(large, lambda _: payload * 16, authorization).read_all(),
                                 payload * 16)
                self.assertEqual(adapter.misses, 10)
            finally:
                if mount.exists():
                    mount.chmod(0o700)

    def test_replica_reads_only_open_read_only_flags_and_authorization_rechecks_every_read(self):
        payload = b"read-only-replica-flags-and-revocation"
        identity = _identity(payload)
        with tempfile.TemporaryDirectory() as temporary:
            mount = Path(temporary).resolve() / "mount"
            mount.mkdir(mode=0o700)
            qualification = _qualification(mount)
            probe = SimulatedMountProbe(mount)
            adapter = JuiceFSReadOnlyReplicaCache(qualification, probe)
            _seed_replica(mount, identity, payload)
            mount.chmod(0o500)
            try:
                loader = _Loader(payload)
                authorization = _Authorization()
                opened = []
                real_open = os.open

                def observed_open(path, flags, *args, **kwargs):
                    opened.append((path, flags))
                    return real_open(path, flags, *args, **kwargs)

                with patch.object(replica_module.os, "open", side_effect=observed_open):
                    handle = adapter.read(identity, loader, authorization)
                    self.assertEqual(handle.read_at(0, 5), payload[:5])
                    self.assertEqual(handle.read_at(5, identity.length - 5), payload[5:])
                self.assertGreaterEqual(len(opened), 3)
                forbidden = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
                for _, flags in opened:
                    self.assertEqual(flags & forbidden, 0)
                self.assertEqual(loader.calls, 0)
                self.assertEqual(adapter.hits, 1)

                authorization.revoked = True
                with self.assertRaises(PermissionError):
                    handle.read_at(0, 1)
                with self.assertRaises(PermissionError):
                    handle.read_all()
                with self.assertRaises(PermissionError):
                    adapter.read(identity, loader, authorization)
                self.assertEqual(loader.calls, 0)
                handle.close()
            finally:
                if mount.exists():
                    mount.chmod(0o700)

    def test_alluxio_replica_adapter_and_mount_replacement_fallback(self):
        payload = b"alluxio-read-only-replica-bytes"
        identity = _identity(payload, tenant="tenant-b")
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary).resolve()
            mount = base / "alluxio"
            mount.mkdir(mode=0o700)
            qualification = _qualification(mount, provider="ALLUXIO", filesystem_type="fuse.alluxio-fuse")
            probe = SimulatedMountProbe(mount, provider="ALLUXIO", filesystem_type="fuse.alluxio-fuse")
            adapter = AlluxioReadOnlyReplicaCache(qualification, probe)
            loader = _Loader(payload)
            authorization = _Authorization()
            _seed_replica(mount, identity, payload)
            self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual((adapter.hits, loader.calls), (1, 0))

            # Replace the mount directory with a symlink to outside content: no follow, fallback.
            outside = base / "outside"
            outside.mkdir(mode=0o700)
            _seed_replica(outside, identity, payload)
            mount.rename(base / "retired")
            mount.symlink_to(outside)
            self.assertEqual(adapter.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual(loader.calls, 1)
            self.assertTrue(mount.is_symlink())
            self.assertEqual((outside / (identity.cache_key + ".bin")).read_bytes(), payload)

    def test_local_provider_remains_separate_from_replica_mounts(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "cache"
            self.assertIsInstance(create_cache("LOCAL", root=root), LocalVerifiedMediaCache)
            self.assertNotIsInstance(create_cache("LOCAL", root=root), JuiceFSReadOnlyReplicaCache)
            self.assertNotIsInstance(create_cache("LOCAL", root=root), AlluxioReadOnlyReplicaCache)


if __name__ == "__main__":
    unittest.main()
