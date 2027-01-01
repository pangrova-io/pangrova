"""Local reference provider for authorization-bound verified media cache."""

from __future__ import annotations

import hashlib
import math
import os
import secrets
import stat
import time
from dataclasses import dataclass
from pathlib import Path

from ._contract import (AuthorizationCheck, BoundedVerifiedHandle, ExactFileIdentity, Loader,
                        VerifiedHandle, authorize_then)

_MAX_ENTRY_BYTES = 64 * 1024 * 1024
_MAX_TOTAL_BYTES = 256 * 1024 * 1024
_CHUNK = 64 * 1024


class _BasePolicyCache:
    kind: str
    available: bool

    def __init__(self, reason: str, available: bool):
        self._reason = reason
        self.available = available

    def diagnostic(self) -> str:
        return self._reason

    def read(self, identity: ExactFileIdentity, loader: Loader,
             authorize: AuthorizationCheck) -> VerifiedHandle:
        if not isinstance(identity, ExactFileIdentity):
            raise ValueError("A media cache read requires one exact file identity")
        if not callable(loader) or not callable(authorize):
            raise ValueError("A media cache read requires its original loader and authorization check")
        data = authorize_then(identity, authorize, lambda: loader(identity))
        return BoundedVerifiedHandle(identity, data, authorize)


class DisabledCache(_BasePolicyCache):
    """The default provider: always uses the original authorized read path."""

    kind = "NONE"

    def __init__(self):
        super().__init__("Media cache disabled (provider NONE)", True)


class UnavailableCache(_BasePolicyCache):
    """A configured provider without its qualified backend falls back to the original path."""

    def __init__(self, kind: str, reason: str):
        self.kind = kind
        super().__init__(reason, False)


@dataclass(frozen=True, slots=True)
class WarmupResult:
    examined: int
    cached: int
    already_present: int
    skipped: int
    bytes_fetched: int


class LocalVerifiedMediaCache:
    """Bounded local copies published atomically only after exact digest verification."""

    kind = "LOCAL"
    available = True
    version = "local-v1"

    def __init__(self, root: os.PathLike | str, *, max_entry_bytes: int = _MAX_ENTRY_BYTES,
                 max_total_bytes: int = _MAX_TOTAL_BYTES):
        if type(max_entry_bytes) is not int or max_entry_bytes <= 0:
            raise ValueError("Local cache entry bound must be positive")
        if type(max_total_bytes) is not int or max_total_bytes < max_entry_bytes:
            raise ValueError("Local cache total bound must cover at least one entry")
        path = Path(root)
        if not path.is_absolute():
            raise ValueError("Local verified media cache requires an absolute root")
        current = Path(path.anchor)
        for part in path.parts[1:]:
            current /= part
            try:
                info = current.lstat()
            except FileNotFoundError:
                break
            if stat.S_ISLNK(info.st_mode):
                raise ValueError("Local verified media cache root must not traverse links")
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        resolved = path.resolve(strict=True)
        if resolved != path:
            raise ValueError("Local verified media cache root must not traverse links")
        if not resolved.is_dir() or resolved.is_symlink():
            raise ValueError("Local verified media cache root must be a real directory")
        os.chmod(resolved, 0o700)
        self.root = resolved
        self.max_entry_bytes = max_entry_bytes
        self.max_total_bytes = max_total_bytes
        self.hits = 0
        self.misses = 0
        self.corruptions = 0
        self.evictions = 0

    def diagnostic(self) -> str:
        return (f"Media cache LOCAL {self.version} root={self.root} max={self.max_entry_bytes} "
                f"total={self.max_total_bytes}")

    def _entry_dir(self, identity: ExactFileIdentity) -> Path:
        key = identity.cache_key
        return self.root / key[:2] / key

    @staticmethod
    def _is_real_dir(path: Path) -> bool:
        try:
            info = path.lstat()
        except OSError:
            return False
        return stat.S_ISDIR(info.st_mode)

    def _safe_entry_dir(self, identity: ExactFileIdentity) -> Path | None:
        directory = self._entry_dir(identity)
        if directory.parent.parent != self.root or not self._is_real_dir(directory.parent):
            return None
        return directory if self._is_real_dir(directory) else None

    def _prepare_entry_dir(self, identity: ExactFileIdentity) -> Path:
        directory = self._entry_dir(identity)
        prefix = directory.parent
        if prefix.parent != self.root:
            raise OSError("Local verified media cache path escapes its root")
        for component in (prefix, directory):
            if self._is_real_dir(component):
                continue
            try:
                info = component.lstat()
            except FileNotFoundError:
                pass
            else:
                if not stat.S_ISDIR(info.st_mode):
                    raise OSError("Local verified media cache path is not a real directory")
            try:
                component.mkdir(mode=0o700)
            except FileExistsError:
                pass
            if not self._is_real_dir(component):
                raise OSError("Local verified media cache path is not a real directory")
            os.chmod(component, 0o700)
        return directory

    @classmethod
    def _remove_entry(cls, directory: Path) -> None:
        prefix = directory.parent
        if not cls._is_real_dir(prefix):
            return
        try:
            info = directory.lstat()
        except OSError:
            return
        if not stat.S_ISDIR(info.st_mode):
            # Remove only the exact poisoned cache path (a symlink itself, never its target).
            try:
                directory.unlink()
            except OSError:
                pass
            return
        for path in list(directory.iterdir()):
            if (path.name in ("entry.bin", "entry.sha256")
                    or path.name.startswith("entry.bin.tmp-")
                    or path.name.startswith("entry.sha256.tmp-")):
                try:
                    path.unlink()
                except OSError:
                    pass

    @staticmethod
    def _read_regular(path: Path, limit: int) -> bytes | None:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(path, flags)
        except OSError:
            return None
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
                return None
            chunks = []
            remaining = limit
            while True:
                block = os.read(descriptor, min(_CHUNK, remaining + 1))
                if not block:
                    break
                chunks.append(block)
                remaining -= len(block)
                if remaining < 0:
                    return None
            return b"".join(chunks)
        finally:
            os.close(descriptor)

    def _load_entry(self, identity: ExactFileIdentity) -> bytes | None:
        directory = self._entry_dir(identity)
        if self._safe_entry_dir(identity) is None:
            try:
                exists = directory.lstat() is not None
            except OSError:
                exists = False
            if exists:
                self.corruptions += 1
                self._remove_entry(directory)
            return None
        data = self._read_regular(directory / "entry.bin", identity.length)
        sidecar = self._read_regular(directory / "entry.sha256", 65)
        if (data is None or sidecar is None or len(data) != identity.length
                or hashlib.sha256(data).hexdigest() != identity.sha256
                or sidecar != (identity.sha256 + "\n").encode("ascii")):
            self._remove_entry(directory)
            self.corruptions += 1
            return None
        return data

    def _write_atomic(self, target: Path, data: bytes) -> None:
        temporary = target.with_name(target.name + ".tmp-" + secrets.token_hex(8))
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(temporary, flags, 0o600)
        try:
            offset = 0
            while offset < len(data):
                offset += os.write(descriptor, data[offset:offset + _CHUNK])
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        try:
            os.replace(temporary, target)
        except BaseException:
            try:
                temporary.unlink()
            except OSError:
                pass
            raise

    def _entries(self) -> list[tuple[int, Path, int]]:
        entries = []
        try:
            prefixes = list(self.root.iterdir())
        except OSError:
            return entries
        for prefix in prefixes:
            if not self._is_real_dir(prefix):
                continue
            try:
                children = list(prefix.iterdir())
            except OSError:
                continue
            for entry in children:
                if not self._is_real_dir(entry):
                    continue
                data = entry / "entry.bin"
                try:
                    info = data.lstat()
                except OSError:
                    continue
                if not stat.S_ISREG(info.st_mode):
                    continue
                entries.append((info.st_mtime_ns, entry, info.st_size))
        return entries

    def _evict(self, keep: Path) -> None:
        entries = self._entries()
        total = sum(size for _, _, size in entries)
        if total <= self.max_total_bytes:
            return
        for _, entry, size in sorted(entries, key=lambda value: value[0]):
            if total <= self.max_total_bytes:
                break
            if entry == keep:
                continue
            self._remove_entry(entry)
            total -= size
            self.evictions += 1
            try:
                entry.rmdir()
                entry.parent.rmdir()
            except OSError:
                pass

    def _store(self, identity: ExactFileIdentity, data: bytes) -> None:
        if identity.length > self.max_entry_bytes:
            return
        directory = self._prepare_entry_dir(identity)
        # The sidecar is replaced only after verified bytes are durable; readers reject an old sidecar.
        sidecar = directory / "entry.sha256"
        try:
            sidecar.unlink()
        except FileNotFoundError:
            pass
        self._write_atomic(directory / "entry.bin", data)
        self._write_atomic(sidecar, (identity.sha256 + "\n").encode("ascii"))
        self._evict(directory)

    def reclaim(self, *, older_than_seconds: float | None = None) -> int:
        """Remove only this cache's own entries, optionally only those older than an age bound."""
        if older_than_seconds is not None and (
                type(older_than_seconds) not in (int, float) or not math.isfinite(older_than_seconds)
                or older_than_seconds < 0):
            raise ValueError("Reclaim age must be a nonnegative finite number")
        cutoff = None if older_than_seconds is None else time.time_ns() - int(older_than_seconds * 1_000_000_000)
        removed = 0
        for modified, entry, _ in self._entries():
            if cutoff is not None and modified >= cutoff:
                continue
            self._remove_entry(entry)
            removed += 1
            self.evictions += 1
            try:
                entry.rmdir()
                entry.parent.rmdir()
            except OSError:
                pass
        return removed

    def warmup(self, identities, loader: Loader, authorize: AuthorizationCheck, *,
               max_entries: int, max_bytes: int) -> WarmupResult:
        """Fill only the explicitly supplied frozen identities within entry and byte budgets."""
        if type(max_entries) is not int or max_entries < 0:
            raise ValueError("Warmup entry budget must be a nonnegative integer")
        if type(max_bytes) is not int or max_bytes < 0:
            raise ValueError("Warmup byte budget must be a nonnegative integer")
        if not callable(loader) or not callable(authorize):
            raise ValueError("Warmup requires its original loader and authorization check")
        seen = set()
        examined = cached = present = skipped = fetched = 0
        for identity in identities:
            if not isinstance(identity, ExactFileIdentity):
                raise ValueError("Warmup accepts only exact frozen file identities")
            if examined >= max_entries:
                break
            examined += 1
            if (identity.cache_key in seen or identity.length > max_bytes - fetched
                    or identity.length > self.max_entry_bytes):
                skipped += 1
                continue
            seen.add(identity.cache_key)
            before = self.hits
            self.read(identity, loader, authorize)
            if self.hits > before:
                present += 1
            else:
                cached += 1
                fetched += identity.length
        return WarmupResult(examined, cached, present, skipped, fetched)

    def read(self, identity: ExactFileIdentity, loader: Loader,
             authorize: AuthorizationCheck) -> VerifiedHandle:
        if not isinstance(identity, ExactFileIdentity):
            raise ValueError("A media cache read requires one exact file identity")
        if not callable(loader) or not callable(authorize):
            raise ValueError("A media cache read requires its original loader and authorization check")
        authorize(identity)
        cached = self._load_entry(identity)
        if cached is not None:
            authorize(identity)
            self.hits += 1
            return BoundedVerifiedHandle(identity, cached, authorize)
        self.misses += 1
        authorize(identity)
        expected = authorize_then(identity, authorize, lambda: loader(identity))
        try:
            self._store(identity, expected)
        except OSError:
            # A cache write failure never replaces the already verified authorized read.
            self._remove_entry(self._entry_dir(identity))
        authorize(identity)
        return BoundedVerifiedHandle(identity, expected, authorize)
