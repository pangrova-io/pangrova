from __future__ import annotations

import hashlib
import os
import stat
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from pangrova.errors import ProtocolError
from pangrova.integrations.cache import (CacheProviderKind, DisabledCache, ExactFileIdentity,
                                         LocalVerifiedMediaCache, UnavailableCache, create_cache)


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _identity(payload: bytes, *, offset: int = 0, size: int | None = None,
              tenant: str = "tenant-a", version: str = "object-v1",
              acl: str = "acl-1") -> ExactFileIdentity:
    return ExactFileIdentity(
        tenant=tenant,
        store_incarnation="store-incarnation-1",
        object_version=version,
        sha256=_digest(payload),
        size=offset + len(payload) if size is None else size,
        offset=offset,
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


def _entry_dir(root: Path, identity: ExactFileIdentity) -> Path:
    return root / identity.cache_key[:2] / identity.cache_key


class VerifiedMediaCacheTest(unittest.TestCase):
    def test_exact_identity_rejects_ambiguous_or_invalid_ranges(self):
        payload = b"authorized-media-range"
        good = _identity(payload, offset=4, size=64)

        for change in (
            {"tenant": ""}, {"tenant": " tenant"}, {"store_incarnation": "x\x00y"},
            {"object_version": "v" * 4097}, {"sha256": "A" * 64}, {"sha256": "a" * 63},
            {"size": -1}, {"offset": -1}, {"length": 0}, {"offset": 60, "size": 64},
            {"schema_identity": " "}, {"acl_generation": ""}, {"retention_generation": "r\n"},
        ):
            with self.subTest(change=change):
                with self.assertRaises(ValueError):
                    replace(good, **change)

        changed = {
            replace(good, tenant="tenant-b").cache_key,
            replace(good, store_incarnation="store-incarnation-2").cache_key,
            replace(good, object_version="object-v2").cache_key,
            replace(good, schema_identity="jpeg-v2").cache_key,
            replace(good, acl_generation="acl-2").cache_key,
            replace(good, retention_generation="retention-8").cache_key,
            replace(good, size=65).cache_key,
            replace(good, sha256="0" * 64).cache_key,
        }
        self.assertNotIn(good.cache_key, changed)
        self.assertEqual(len(changed), 8)
        self.assertEqual(len(good.cache_key), 64)
        self.assertEqual(good.canonical_bytes(), _identity(payload, offset=4, size=64).canonical_bytes())

    def test_local_cache_miss_hit_and_every_handle_read_rechecks_authorization(self):
        payload = b"0123456789abcdef"
        identity = _identity(payload, offset=8, size=128)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "cache"
            cache = create_cache("local", root=root)
            self.assertIsInstance(cache, LocalVerifiedMediaCache)
            self.assertEqual(cache.kind, "LOCAL")
            self.assertIs(cache.available, True)
            self.assertEqual(cache.version, "local-v1")
            self.assertIn("LOCAL local-v1", cache.diagnostic())
            loader = _Loader(payload)
            authorization = _Authorization()

            first = cache.read(identity, loader, authorization)
            self.assertEqual((cache.misses, cache.hits), (1, 0))
            self.assertEqual(loader.calls, 1)
            self.assertGreaterEqual(authorization.calls, 2)
            self.assertEqual(first.read_at(2, 5), b"23456")
            entry = _entry_dir(root, identity) / "entry.bin"
            sidecar = _entry_dir(root, identity) / "entry.sha256"
            self.assertEqual(entry.read_bytes(), payload)
            self.assertEqual(sidecar.read_bytes(), (identity.sha256 + "\n").encode("ascii"))
            self.assertEqual(stat.S_IMODE(entry.stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(_entry_dir(root, identity).stat().st_mode), 0o700)

            second = cache.read(identity, loader, authorization)
            self.assertEqual((cache.misses, cache.hits, loader.calls), (1, 1, 1))
            self.assertEqual(second.read_all(), payload)
            self.assertEqual(second.read_at(0, 0), b"")
            with self.assertRaises(ValueError):
                second.read_at(-1, 1)
            with self.assertRaises(ValueError):
                second.read_at(15, 2)

            authorization.revoked = True
            with self.assertRaises(PermissionError):
                second.read_at(0, 1)
            with self.assertRaises(PermissionError):
                second.read_all()
            with self.assertRaises(PermissionError):
                cache.read(identity, loader, authorization)
            self.assertEqual(loader.calls, 1)

            second.close()
            with self.assertRaises(ValueError):
                second.read_at(0, 1)
            second.close()

    def test_corrupt_cache_entries_are_rejected_and_atomically_refetched(self):
        payload = b"verified-media-bytes"
        identity = _identity(payload)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "cache"
            cache = create_cache(CacheProviderKind.LOCAL, root=root)
            loader = _Loader(payload)
            authorization = _Authorization()
            directory = _entry_dir(root, identity)

            self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual(loader.calls, 1)

            # Same length, wrong bytes: the digest check must reject the poisoned copy.
            corrupted = b"X" * len(payload)
            (directory / "entry.bin").write_bytes(corrupted)
            self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual(loader.calls, 2)
            self.assertGreaterEqual(cache.corruptions, 1)
            self.assertEqual((directory / "entry.bin").read_bytes(), payload)

            # A valid payload with a replaced or missing sidecar is still refused.
            (directory / "entry.sha256").write_bytes(b"0" * 64 + b"\n")
            self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual(loader.calls, 3)
            (directory / "entry.sha256").unlink()
            self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual(loader.calls, 4)

            # A symlink cannot become a cache hit or point outside the verified entry.
            outside = Path(temporary).resolve() / "outside"
            outside.write_bytes(payload)
            (directory / "entry.bin").unlink()
            os.symlink(outside, directory / "entry.bin")
            self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual(loader.calls, 5)
            self.assertFalse((directory / "entry.bin").is_symlink())
            self.assertEqual((directory / "entry.bin").read_bytes(), payload)

    def test_unverified_source_bytes_are_never_published(self):
        payload = b"the-original-authorized-window"
        identity = _identity(payload)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "cache"
            cache = create_cache("LOCAL", root=root)
            authorization = _Authorization()
            directory = _entry_dir(root, identity)

            with self.assertRaises(ProtocolError):
                cache.read(identity, lambda _: b"X" * len(payload), authorization)
            with self.assertRaises(ProtocolError):
                cache.read(identity, lambda _: payload + b"!", authorization)
            with self.assertRaises(ProtocolError):
                cache.read(identity, lambda _: bytearray(payload), authorization)
            self.assertFalse((directory / "entry.bin").exists())
            self.assertFalse((directory / "entry.sha256").exists())
            self.assertEqual((cache.hits, cache.misses), (0, 3))

            loader = _Loader(payload)
            self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual((loader.calls, cache.hits, cache.misses), (1, 0, 4))

    def test_bounded_capacity_evicts_oldest_entry_and_refetches(self):
        first, second, third = (b"1" * 64, b"2" * 64, b"3" * 64)
        ids = (_identity(first, version="v1"), _identity(second, version="v2"),
               _identity(third, version="v3"))
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "cache"
            with self.assertRaises(ValueError):
                LocalVerifiedMediaCache(root, max_entry_bytes=64, max_total_bytes=63)
            with self.assertRaises(ValueError):
                LocalVerifiedMediaCache(root, max_entry_bytes=0, max_total_bytes=64)
            cache = LocalVerifiedMediaCache(root, max_entry_bytes=64, max_total_bytes=128)
            authorization = _Authorization()
            loader = _Loader(first)

            for index, identity in enumerate(ids):
                loader.payload = (first, second, third)[index]
                self.assertEqual(cache.read(identity, loader, authorization).read_all(), loader.payload)
                entry = _entry_dir(root, identity) / "entry.bin"
                os.utime(entry, (index + 1, index + 1))
            self.assertEqual(cache.evictions, 1)
            self.assertFalse((_entry_dir(root, ids[0]) / "entry.bin").exists())
            self.assertEqual((_entry_dir(root, ids[1]) / "entry.bin").read_bytes(), second)
            self.assertEqual((_entry_dir(root, ids[2]) / "entry.bin").read_bytes(), third)
            loader.payload = second
            self.assertEqual(cache.read(ids[1], loader, authorization).read_all(), second)
            self.assertEqual((loader.calls, cache.hits), (3, 1))

            # Refetching the evicted range is verified and cached again within the total bound.
            loader.payload = first
            self.assertEqual(cache.read(ids[0], loader, authorization).read_all(), first)
            self.assertEqual((loader.calls, cache.misses), (4, 4))
            self.assertLessEqual(sum(size for _, _, size in cache._entries()), 128)

            outside = Path(temporary).resolve() / "outside"
            outside.mkdir()
            ordnance = outside / "entry.bin"
            ordnance.write_bytes(b"x" * 1024)
            prefix = root / "ff"
            prefix.mkdir(mode=0o700, exist_ok=True)
            link = prefix / "foreign"
            os.symlink(outside, link)
            loader.payload = second
            self.assertEqual(cache.read(ids[1], loader, authorization).read_all(), second)
            self.assertTrue(link.is_symlink())
            self.assertEqual(ordnance.read_bytes(), b"x" * 1024)

    def test_explicit_reclaim_removes_only_own_entries_by_age(self):
        payload_a, payload_b = b"a" * 32, b"b" * 32
        first, second = _identity(payload_a, version="v1"), _identity(payload_b, version="v2")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "cache"
            cache = LocalVerifiedMediaCache(root)
            authorization = _Authorization()
            loader = _Loader(payload_a)
            self.assertEqual(cache.read(first, loader, authorization).read_all(), payload_a)
            loader.payload = payload_b
            self.assertEqual(cache.read(second, loader, authorization).read_all(), payload_b)
            old_entry = _entry_dir(root, first) / "entry.bin"
            new_entry = _entry_dir(root, second) / "entry.bin"
            os.utime(old_entry, (100, 100))
            os.utime(new_entry, None)

            outside = Path(temporary).resolve() / "outside"
            outside.mkdir()
            outside_file = outside / "entry.bin"
            outside_file.write_bytes(b"keep")
            foreign = root / "ff"
            foreign.mkdir(mode=0o700)
            link = foreign / "foreign"
            os.symlink(outside, link)

            with self.assertRaises(ValueError):
                cache.reclaim(older_than_seconds=-1)
            with self.assertRaises(ValueError):
                cache.reclaim(older_than_seconds=float("nan"))

            self.assertEqual(cache.reclaim(older_than_seconds=3600), 1)
            self.assertFalse(old_entry.exists())
            self.assertTrue(new_entry.exists())
            self.assertEqual(outside_file.read_bytes(), b"keep")
            self.assertTrue(link.is_symlink())
            self.assertEqual(cache.reclaim(), 1)
            self.assertFalse(new_entry.exists())
            self.assertEqual(outside_file.read_bytes(), b"keep")
            self.assertTrue(link.is_symlink())
            self.assertEqual(cache.reclaim(), 0)

    def test_bounded_warmup_processes_only_frozen_identities_once(self):
        first, second, third = b"a" * 64, b"b" * 64, b"c" * 64
        ids = (_identity(first, version="v1"), _identity(second, version="v2"),
               _identity(third, version="v3"))
        payloads = {identity.cache_key: data for identity, data in zip(ids, (first, second, third))}
        calls = []

        def loader(identity):
            calls.append(identity.cache_key)
            return payloads[identity.cache_key]

        authorization = _Authorization()
        with tempfile.TemporaryDirectory() as temporary:
            cache = LocalVerifiedMediaCache(Path(temporary).resolve() / "cache", max_entry_bytes=128,
                                            max_total_bytes=256)
            report = cache.warmup(list(ids) + [ids[0]], loader, authorization,
                                  max_entries=4, max_bytes=128)
            self.assertEqual((report.examined, report.cached, report.already_present, report.skipped,
                              report.bytes_fetched), (4, 2, 0, 2, 128))
            self.assertEqual(len(calls), 2)
            self.assertEqual(cache.read(ids[0], loader, authorization).read_all(), first)
            self.assertEqual(cache.read(ids[1], loader, authorization).read_all(), second)
            self.assertEqual(len(calls), 2)

            again = cache.warmup(ids[:2], loader, authorization, max_entries=2, max_bytes=128)
            self.assertEqual((again.examined, again.cached, again.already_present, again.skipped,
                              again.bytes_fetched), (2, 0, 2, 0, 0))
            self.assertEqual(len(calls), 2)

            with self.assertRaises(ValueError):
                cache.warmup(ids, loader, authorization, max_entries=-1, max_bytes=0)
            with self.assertRaises(ValueError):
                cache.warmup(ids, loader, authorization, max_entries=0, max_bytes=-1)
            with self.assertRaises(ValueError):
                cache.warmup(["not-an-identity"], loader, authorization, max_entries=1, max_bytes=1)
            limited = cache.warmup(ids, loader, authorization, max_entries=1, max_bytes=1024)
            self.assertEqual(limited.examined, 1)
            self.assertEqual(limited.already_present, 1)

    def test_warmup_stops_on_revoked_identity_without_caching_it(self):
        first, second = b"a" * 64, b"b" * 64
        ids = (_identity(first, version="v1"), _identity(second, version="v2"))
        payloads = {ids[0].cache_key: first, ids[1].cache_key: second}
        calls = []

        def loader(identity):
            calls.append(identity.cache_key)
            return payloads[identity.cache_key]

        def authorize(identity):
            if identity == ids[1]:
                raise PermissionError("revoked before warmup")

        with tempfile.TemporaryDirectory() as temporary:
            cache = LocalVerifiedMediaCache(Path(temporary).resolve() / "cache")
            with self.assertRaises(PermissionError):
                cache.warmup(ids, loader, authorize, max_entries=2, max_bytes=1024)
            self.assertEqual(calls, [ids[0].cache_key])
            self.assertEqual((_entry_dir(cache.root, ids[0]) / "entry.bin").read_bytes(), first)
            self.assertFalse((_entry_dir(cache.root, ids[1]) / "entry.bin").exists())

    def test_scope_separation_and_factory_fail_closed(self):
        payload = b"same-bytes-different-authority"
        first = _identity(payload, tenant="tenant-a", acl="acl-1")
        second = _identity(payload, tenant="tenant-b", acl="acl-1")
        third = _identity(payload, tenant="tenant-a", acl="acl-2")
        self.assertEqual(len({first.cache_key, second.cache_key, third.cache_key}), 3)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve() / "cache"
            cache = create_cache("LOCAL", root=root)
            loader = _Loader(payload)
            authorization = _Authorization()
            for identity in (first, second, third):
                self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual((loader.calls, cache.hits, cache.misses), (3, 0, 3))
            self.assertEqual(len({_entry_dir(root, i) for i in (first, second, third)}), 3)

            disabled = create_cache()
            self.assertIsInstance(disabled, DisabledCache)
            self.assertEqual(disabled.kind, "NONE")
            counts = []
            self.assertEqual(disabled.read(first, lambda i: counts.append(i) or payload, authorization).read_all(),
                             payload)
            self.assertEqual(disabled.read(first, lambda i: counts.append(i) or payload, authorization).read_all(),
                             payload)
            self.assertEqual(len(counts), 2)

            with self.assertRaises(ValueError):
                create_cache("NONE", root=root)
            with self.assertRaises(ValueError):
                create_cache("LOCAL")
            with self.assertRaises(ValueError):
                create_cache("LOCAL", root=Path("relative-cache"))
            with self.assertRaises(ValueError):
                create_cache("NOT-A-PROVIDER")

            for kind in ("JUICEFS", "ALLUXIO"):
                unavailable = create_cache(kind)
                self.assertIsInstance(unavailable, UnavailableCache)
                self.assertEqual(unavailable.kind, kind)
                self.assertIs(unavailable.available, False)
                self.assertIn(kind, unavailable.diagnostic())
                self.assertEqual(unavailable.read(first, loader, authorization).read_all(), payload)

            class Backend:
                kind = "JUICEFS"
                available = True

                def diagnostic(self):
                    return "qualified fixture adapter"

                def read(self, identity, loader, authorize):
                    raise AssertionError("The factory must preserve the exact backend instance")

            backend = Backend()
            self.assertIs(create_cache("juicefs", backend=backend), backend)
            with self.assertRaises(ValueError):
                create_cache("ALLUXIO", backend=backend)
            backend.available = False
            with self.assertRaises(ValueError):
                create_cache("JUICEFS", backend=backend)
            with self.assertRaises(ValueError):
                create_cache("LOCAL", root=root, backend=type("Bad", (), {"read": None})())

    def test_symlinked_entry_or_prefix_directory_cannot_escape_cache_root(self):
        payload = b"authorized-media-bytes"
        identity = _identity(payload)
        loader = _Loader(payload)
        authorization = _Authorization()
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary).resolve()
            cache = LocalVerifiedMediaCache(base / "cache")

            outside = base / "outside"
            outside.mkdir()
            (outside / "entry.bin").write_bytes(b"poison")
            (outside / "entry.sha256").write_bytes(b"0" * 64 + b"\n")
            outside_before = {path.name: path.read_bytes() for path in outside.iterdir()}
            entry = _entry_dir(cache.root, identity)
            entry.parent.mkdir(mode=0o700)
            os.symlink(outside, entry)

            self.assertEqual(cache.read(identity, loader, authorization).read_all(), payload)
            self.assertEqual(loader.calls, 1)
            self.assertEqual({path.name: path.read_bytes() for path in outside.iterdir()}, outside_before)
            self.assertFalse(entry.is_symlink())
            self.assertTrue(entry.is_dir())
            self.assertEqual((entry / "entry.bin").read_bytes(), payload)
            self.assertEqual((entry / "entry.sha256").read_bytes(), (identity.sha256 + "\n").encode("ascii"))

            second_payload = b"authorized-second-window"
            second = _identity(second_payload, version="object-v2")
            cache_two = LocalVerifiedMediaCache(base / "cache-two")
            outside_prefix = base / "outside-prefix"
            (outside_prefix / second.cache_key).mkdir(parents=True)
            (outside_prefix / second.cache_key / "entry.bin").write_bytes(b"poison")
            (outside_prefix / second.cache_key / "entry.sha256").write_bytes(b"0" * 64 + b"\n")
            prefix_before = {str(path.relative_to(outside_prefix)): path.read_bytes()
                             for path in outside_prefix.rglob("*") if path.is_file()}
            prefix = cache_two.root / second.cache_key[:2]
            os.symlink(outside_prefix, prefix)
            second_loader = _Loader(second_payload)
            self.assertEqual(cache_two.read(second, second_loader, authorization).read_all(), second_payload)
            self.assertEqual(second_loader.calls, 1)
            self.assertEqual({str(path.relative_to(outside_prefix)): path.read_bytes()
                              for path in outside_prefix.rglob("*") if path.is_file()}, prefix_before)
            self.assertTrue(prefix.is_symlink())

            linked_parent = base / "linked-parent"
            os.symlink(outside, linked_parent)
            with self.assertRaisesRegex(ValueError, "traverse"):
                LocalVerifiedMediaCache(linked_parent / "cache")
            self.assertFalse((outside / "cache").exists())
            self.assertEqual({path.name: path.read_bytes() for path in outside.iterdir()}, outside_before)


if __name__ == "__main__":
    unittest.main()
