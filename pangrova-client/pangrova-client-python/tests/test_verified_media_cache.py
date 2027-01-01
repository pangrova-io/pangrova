from __future__ import annotations

import hashlib
import os
import stat
from dataclasses import replace
from pathlib import Path

import pytest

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


def test_exact_identity_rejects_ambiguous_or_invalid_ranges():
    payload = b"authorized-media-range"
    good = _identity(payload, offset=4, size=64)

    for change in (
        {"tenant": ""}, {"tenant": " tenant"}, {"store_incarnation": "x\x00y"},
        {"object_version": "v" * 4097}, {"sha256": "A" * 64}, {"sha256": "a" * 63},
        {"size": -1}, {"offset": -1}, {"length": 0}, {"offset": 60, "size": 64},
        {"schema_identity": " "}, {"acl_generation": ""}, {"retention_generation": "r\n"},
    ):
        with pytest.raises(ValueError):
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
    assert good.cache_key not in changed
    assert len(changed) == 8
    assert len(good.cache_key) == 64
    assert good.canonical_bytes() == _identity(payload, offset=4, size=64).canonical_bytes()


def test_local_cache_miss_hit_and_every_handle_read_rechecks_authorization(tmp_path):
    payload = b"0123456789abcdef"
    identity = _identity(payload, offset=8, size=128)
    root = tmp_path / "cache"
    cache = create_cache("local", root=root)
    assert isinstance(cache, LocalVerifiedMediaCache)
    assert cache.kind == "LOCAL" and cache.available is True
    assert cache.version == "local-v1" and "LOCAL local-v1" in cache.diagnostic()
    loader = _Loader(payload)
    authorization = _Authorization()

    first = cache.read(identity, loader, authorization)
    assert cache.misses == 1 and cache.hits == 0
    assert loader.calls == 1 and authorization.calls >= 2
    assert first.read_at(2, 5) == b"23456"
    entry = _entry_dir(root, identity) / "entry.bin"
    sidecar = _entry_dir(root, identity) / "entry.sha256"
    assert entry.read_bytes() == payload
    assert sidecar.read_bytes() == (identity.sha256 + "\n").encode("ascii")
    assert stat.S_IMODE(entry.stat().st_mode) == 0o600
    assert stat.S_IMODE(_entry_dir(root, identity).stat().st_mode) == 0o700

    second = cache.read(identity, loader, authorization)
    assert cache.misses == 1 and cache.hits == 1 and loader.calls == 1
    assert second.read_all() == payload
    assert second.read_at(0, 0) == b""
    with pytest.raises(ValueError):
        second.read_at(-1, 1)
    with pytest.raises(ValueError):
        second.read_at(15, 2)

    authorization.revoked = True
    with pytest.raises(PermissionError):
        second.read_at(0, 1)
    with pytest.raises(PermissionError):
        second.read_all()
    with pytest.raises(PermissionError):
        cache.read(identity, loader, authorization)
    assert loader.calls == 1

    second.close()
    with pytest.raises(ValueError):
        second.read_at(0, 1)
    second.close()


def test_corrupt_cache_entries_are_rejected_and_atomically_refetched(tmp_path):
    payload = b"verified-media-bytes"
    identity = _identity(payload)
    root = tmp_path / "cache"
    cache = create_cache(CacheProviderKind.LOCAL, root=root)
    loader = _Loader(payload)
    authorization = _Authorization()
    directory = _entry_dir(root, identity)

    assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 1

    # Same length, wrong bytes: the digest check must reject the poisoned copy.
    corrupted = b"X" * len(payload)
    (directory / "entry.bin").write_bytes(corrupted)
    assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 2 and cache.corruptions >= 1
    assert (directory / "entry.bin").read_bytes() == payload

    # A valid payload with a replaced or missing sidecar is still refused.
    (directory / "entry.sha256").write_bytes(b"0" * 64 + b"\n")
    assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 3
    (directory / "entry.sha256").unlink()
    assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 4

    # A symlink cannot become a cache hit or point outside the verified entry.
    outside = tmp_path / "outside"
    outside.write_bytes(payload)
    (directory / "entry.bin").unlink()
    os.symlink(outside, directory / "entry.bin")
    assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 5
    assert not (directory / "entry.bin").is_symlink()
    assert (directory / "entry.bin").read_bytes() == payload


def test_unverified_source_bytes_are_never_published(tmp_path):
    payload = b"the-original-authorized-window"
    identity = _identity(payload)
    root = tmp_path / "cache"
    cache = create_cache("LOCAL", root=root)
    authorization = _Authorization()
    directory = _entry_dir(root, identity)

    with pytest.raises(ProtocolError):
        cache.read(identity, lambda _: b"X" * len(payload), authorization)
    with pytest.raises(ProtocolError):
        cache.read(identity, lambda _: payload + b"!", authorization)
    with pytest.raises(ProtocolError):
        cache.read(identity, lambda _: bytearray(payload), authorization)
    assert not (directory / "entry.bin").exists()
    assert not (directory / "entry.sha256").exists()
    assert cache.hits == 0 and cache.misses == 3

    loader = _Loader(payload)
    assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 1 and cache.hits == 0 and cache.misses == 4


def test_bounded_capacity_evicts_oldest_entry_and_refetches(tmp_path):
    first, second, third = (b"1" * 64, b"2" * 64, b"3" * 64)
    ids = (_identity(first, version="v1"), _identity(second, version="v2"),
           _identity(third, version="v3"))
    root = tmp_path / "cache"
    with pytest.raises(ValueError):
        LocalVerifiedMediaCache(root, max_entry_bytes=64, max_total_bytes=63)
    with pytest.raises(ValueError):
        LocalVerifiedMediaCache(root, max_entry_bytes=0, max_total_bytes=64)
    cache = LocalVerifiedMediaCache(root, max_entry_bytes=64, max_total_bytes=128)
    authorization = _Authorization()
    loader = _Loader(first)

    for index, identity in enumerate(ids):
        loader.payload = (first, second, third)[index]
        assert cache.read(identity, loader, authorization).read_all() == loader.payload
        entry = _entry_dir(root, identity) / "entry.bin"
        os.utime(entry, (index + 1, index + 1))
    assert cache.evictions == 1
    assert not (_entry_dir(root, ids[0]) / "entry.bin").exists()
    assert (_entry_dir(root, ids[1]) / "entry.bin").read_bytes() == second
    assert (_entry_dir(root, ids[2]) / "entry.bin").read_bytes() == third
    loader.payload = second
    assert cache.read(ids[1], loader, authorization).read_all() == second
    assert loader.calls == 3 and cache.hits == 1

    # Refetching the evicted range is verified and cached again within the total bound.
    loader.payload = first
    assert cache.read(ids[0], loader, authorization).read_all() == first
    assert loader.calls == 4 and cache.misses == 4
    assert sum(size for _, _, size in cache._entries()) <= 128

    outside = tmp_path / "outside"
    outside.mkdir()
    ordnance = outside / "entry.bin"
    ordnance.write_bytes(b"x" * 1024)
    prefix = root / "ff"
    prefix.mkdir(mode=0o700, exist_ok=True)
    link = prefix / "foreign"
    os.symlink(outside, link)
    loader.payload = second
    assert cache.read(ids[1], loader, authorization).read_all() == second
    assert link.is_symlink() and ordnance.read_bytes() == b"x" * 1024


def test_explicit_reclaim_removes_only_own_entries_by_age(tmp_path):
    payload_a, payload_b = b"a" * 32, b"b" * 32
    first, second = _identity(payload_a, version="v1"), _identity(payload_b, version="v2")
    root = tmp_path / "cache"
    cache = LocalVerifiedMediaCache(root)
    authorization = _Authorization()
    loader = _Loader(payload_a)
    assert cache.read(first, loader, authorization).read_all() == payload_a
    loader.payload = payload_b
    assert cache.read(second, loader, authorization).read_all() == payload_b
    old_entry = _entry_dir(root, first) / "entry.bin"
    new_entry = _entry_dir(root, second) / "entry.bin"
    os.utime(old_entry, (100, 100))
    os.utime(new_entry, None)

    outside = tmp_path / "outside"
    outside.mkdir()
    outside_file = outside / "entry.bin"
    outside_file.write_bytes(b"keep")
    foreign = root / "ff"
    foreign.mkdir(mode=0o700)
    link = foreign / "foreign"
    os.symlink(outside, link)

    with pytest.raises(ValueError):
        cache.reclaim(older_than_seconds=-1)
    with pytest.raises(ValueError):
        cache.reclaim(older_than_seconds=float("nan"))

    assert cache.reclaim(older_than_seconds=3600) == 1
    assert not old_entry.exists() and new_entry.exists()
    assert outside_file.read_bytes() == b"keep" and link.is_symlink()
    assert cache.reclaim() == 1
    assert not new_entry.exists()
    assert outside_file.read_bytes() == b"keep" and link.is_symlink()
    assert cache.reclaim() == 0


def test_bounded_warmup_processes_only_frozen_identities_once(tmp_path):
    first, second, third = b"a" * 64, b"b" * 64, b"c" * 64
    ids = (_identity(first, version="v1"), _identity(second, version="v2"),
           _identity(third, version="v3"))
    payloads = {identity.cache_key: data for identity, data in zip(ids, (first, second, third))}
    calls = []

    def loader(identity):
        calls.append(identity.cache_key)
        return payloads[identity.cache_key]

    authorization = _Authorization()
    cache = LocalVerifiedMediaCache(tmp_path / "cache", max_entry_bytes=128, max_total_bytes=256)
    report = cache.warmup(list(ids) + [ids[0]], loader, authorization,
                          max_entries=4, max_bytes=128)
    assert (report.examined, report.cached, report.already_present, report.skipped,
            report.bytes_fetched) == (4, 2, 0, 2, 128)
    assert len(calls) == 2
    assert cache.read(ids[0], loader, authorization).read_all() == first
    assert cache.read(ids[1], loader, authorization).read_all() == second
    assert len(calls) == 2

    again = cache.warmup(ids[:2], loader, authorization, max_entries=2, max_bytes=128)
    assert (again.examined, again.cached, again.already_present, again.skipped,
            again.bytes_fetched) == (2, 0, 2, 0, 0)
    assert len(calls) == 2

    with pytest.raises(ValueError):
        cache.warmup(ids, loader, authorization, max_entries=-1, max_bytes=0)
    with pytest.raises(ValueError):
        cache.warmup(ids, loader, authorization, max_entries=0, max_bytes=-1)
    with pytest.raises(ValueError):
        cache.warmup(["not-an-identity"], loader, authorization, max_entries=1, max_bytes=1)
    limited = cache.warmup(ids, loader, authorization, max_entries=1, max_bytes=1024)
    assert limited.examined == 1 and limited.already_present == 1


def test_warmup_stops_on_revoked_identity_without_caching_it(tmp_path):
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

    cache = LocalVerifiedMediaCache(tmp_path / "cache")
    with pytest.raises(PermissionError):
        cache.warmup(ids, loader, authorize, max_entries=2, max_bytes=1024)
    assert calls == [ids[0].cache_key]
    assert (_entry_dir(cache.root, ids[0]) / "entry.bin").read_bytes() == first
    assert not (_entry_dir(cache.root, ids[1]) / "entry.bin").exists()


def test_scope_separation_and_factory_fail_closed(tmp_path):
    payload = b"same-bytes-different-authority"
    first = _identity(payload, tenant="tenant-a", acl="acl-1")
    second = _identity(payload, tenant="tenant-b", acl="acl-1")
    third = _identity(payload, tenant="tenant-a", acl="acl-2")
    assert len({first.cache_key, second.cache_key, third.cache_key}) == 3
    root = tmp_path / "cache"
    cache = create_cache("LOCAL", root=root)
    loader = _Loader(payload)
    authorization = _Authorization()
    for identity in (first, second, third):
        assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 3 and cache.hits == 0 and cache.misses == 3
    assert len({_entry_dir(root, i) for i in (first, second, third)}) == 3

    disabled = create_cache()
    assert isinstance(disabled, DisabledCache) and disabled.kind == "NONE"
    counts = []
    assert disabled.read(first, lambda i: counts.append(i) or payload, authorization).read_all() == payload
    assert disabled.read(first, lambda i: counts.append(i) or payload, authorization).read_all() == payload
    assert len(counts) == 2

    with pytest.raises(ValueError):
        create_cache("NONE", root=root)
    with pytest.raises(ValueError):
        create_cache("LOCAL")
    with pytest.raises(ValueError):
        create_cache("LOCAL", root=Path("relative-cache"))
    with pytest.raises(ValueError):
        create_cache("NOT-A-PROVIDER")

    for kind in ("JUICEFS", "ALLUXIO"):
        unavailable = create_cache(kind)
        assert isinstance(unavailable, UnavailableCache)
        assert unavailable.kind == kind and unavailable.available is False
        assert kind in unavailable.diagnostic()
        assert unavailable.read(first, loader, authorization).read_all() == payload

    class Backend:
        kind = "JUICEFS"
        available = True

        def diagnostic(self):
            return "qualified fixture adapter"

        def read(self, identity, loader, authorize):
            raise AssertionError("The factory must preserve the exact backend instance")

    backend = Backend()
    assert create_cache("juicefs", backend=backend) is backend
    with pytest.raises(ValueError):
        create_cache("ALLUXIO", backend=backend)
    backend.available = False
    with pytest.raises(ValueError):
        create_cache("JUICEFS", backend=backend)
    with pytest.raises(ValueError):
        create_cache("LOCAL", root=root, backend=type("Bad", (), {"read": None})())


def test_symlinked_entry_or_prefix_directory_cannot_escape_cache_root(tmp_path):
    payload = b"authorized-media-bytes"
    identity = _identity(payload)
    loader = _Loader(payload)
    authorization = _Authorization()
    cache = LocalVerifiedMediaCache(tmp_path / "cache")

    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "entry.bin").write_bytes(b"poison")
    (outside / "entry.sha256").write_bytes(b"0" * 64 + b"\n")
    outside_before = {path.name: path.read_bytes() for path in outside.iterdir()}
    entry = _entry_dir(cache.root, identity)
    entry.parent.mkdir(mode=0o700)
    os.symlink(outside, entry)

    assert cache.read(identity, loader, authorization).read_all() == payload
    assert loader.calls == 1
    assert {path.name: path.read_bytes() for path in outside.iterdir()} == outside_before
    assert not entry.is_symlink() and entry.is_dir()
    assert (entry / "entry.bin").read_bytes() == payload
    assert (entry / "entry.sha256").read_bytes() == (identity.sha256 + "\n").encode("ascii")

    second_payload = b"authorized-second-window"
    second = _identity(second_payload, version="object-v2")
    cache_two = LocalVerifiedMediaCache(tmp_path / "cache-two")
    outside_prefix = tmp_path / "outside-prefix"
    (outside_prefix / second.cache_key).mkdir(parents=True)
    (outside_prefix / second.cache_key / "entry.bin").write_bytes(b"poison")
    (outside_prefix / second.cache_key / "entry.sha256").write_bytes(b"0" * 64 + b"\n")
    prefix_before = {str(path.relative_to(outside_prefix)): path.read_bytes()
                     for path in outside_prefix.rglob("*") if path.is_file()}
    prefix = cache_two.root / second.cache_key[:2]
    os.symlink(outside_prefix, prefix)
    second_loader = _Loader(second_payload)
    assert cache_two.read(second, second_loader, authorization).read_all() == second_payload
    assert second_loader.calls == 1
    assert {str(path.relative_to(outside_prefix)): path.read_bytes()
            for path in outside_prefix.rglob("*") if path.is_file()} == prefix_before
    assert prefix.is_symlink()

    linked_parent = tmp_path / "linked-parent"
    os.symlink(outside, linked_parent)
    with pytest.raises(ValueError, match="traverse"):
        LocalVerifiedMediaCache(linked_parent / "cache")
    assert not (outside / "cache").exists()
    assert {path.name: path.read_bytes() for path in outside.iterdir()} == outside_before
