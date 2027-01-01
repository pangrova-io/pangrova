"""Explicit opt-in verified-media cache hooks over real SDK FILE/Blob HTTP paths."""
from __future__ import annotations

import os
import tempfile
import unittest
from base64 import b64encode
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path

from pangrova import Client, ProtocolError, RequestError
from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_blob import DatasetBlobCell, read_dataset_blob_window, read_dataset_blob_window_flight
from pangrova.dataset_external_media import (ExternalMediaMember, discover_external_media,
                                             read_external_media_window)
from pangrova.files import FileClient, FileLocation, VerifiedFileRangeRequest
from pangrova.integrations.cache import (BlobWindowExpectation, ExternalMediaWindowExpectation,
                                         MediaIdentityBinding, VerifiedMediaRead, blob_window_identity,
                                         create_cache, external_media_identity, file_range_identity,
                                         read_verified_media)
from test_client import CoordinatorFixture, coordinator
from test_files import FileFixture


class _LocalAuthority:
    def __init__(self, *, acl_generation: str = "acl-1", tenant: str = "tenant-a"):
        self.acl_generation = acl_generation
        self.tenant = tenant
        self.revoked = False
        self.calls = 0

    def __call__(self, identity):
        self.calls += 1
        if self.revoked:
            raise PermissionError("The original media authorization was revoked")
        if identity.tenant != self.tenant:
            raise PermissionError("The original tenant authorization changed")
        if identity.acl_generation != self.acl_generation:
            raise PermissionError("The cached ACL generation is obsolete")


def _binding(*, tenant: str = "tenant-a", acl: str = "acl-1",
             schema: str = "jpeg-v1") -> MediaIdentityBinding:
    return MediaIdentityBinding(
        tenant=tenant,
        store_incarnation="store-incarnation-1",
        schema_identity=schema,
        acl_generation=acl,
        retention_generation="retention-7",
    )


def _entry_path(root: Path, identity) -> Path:
    key = identity.cache_key
    return root / key[:2] / key / "entry.bin"


class _BlobFactory:
    manifest = "a" * 64
    source = "b" * 64

    def __init__(self, *, columns=("payload",)):
        self.columns = columns

    def snapshot(self):
        expires = datetime.now(timezone.utc) + timedelta(minutes=2)
        return SnapshotDatasetManifest(
            "lake", "training", "samples", 7, self.manifest, "c" * 64, self.columns,
            int(expires.timestamp() * 1000), (DatasetSourceVersion("lake.raw.samples", "LANCE", "3"),),
        )

    def response(self, data: bytes, *, size: int = 3, source: str | None = None):
        return {"manifestSha256": self.manifest, "sourceManifestSha256": source or self.source,
                "isNull": False, "sizeBytes": size, "dataBase64": b64encode(data).decode()}


class VerifiedMediaFileHookTest(unittest.TestCase):
    location = FileLocation("stages", "lake", "data", "incoming", "images/item.png")

    def test_file_hook_miss_hit_corruption_acl_and_revocation_recheck_real_authorization(self):
        size = 4096
        payload = b"x" * size
        fixture = FileFixture(size)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            grant = coord.override
            denied = False

            def reply(method, path, body):
                if denied:
                    return 403, {"error": "current FILE authorization revoked"}
                return grant(method, path, body)

            coord.override = reply
            with coordinator(coord) as url, Client(url, token="owner", allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                location = self.location
                version = files.stat(location)
                request = VerifiedFileRangeRequest("slice", version, 0, size, sha256(payload).hexdigest())
                self.assertEqual(next(files.iter_verified_ranges([request])).data, payload)
                self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 1)

                authority = _LocalAuthority()

                def authorize(identity):
                    authority(identity)
                    # Recheck current authorization on the real public SDK head path,
                    # never trusting locally retained bytes or an earlier grant.
                    entry = files.metadata(location)
                    if entry.require_version() != version:
                        raise PermissionError("The original FILE version changed")

                with tempfile.TemporaryDirectory() as temporary:
                    cache_root = Path(temporary).resolve() / "cache"
                    cache = create_cache("LOCAL", root=cache_root)
                    hook = VerifiedMediaRead(cache=cache, binding=_binding(), authorize=authorize)
                    first = next(files.iter_verified_ranges([request], media_cache=hook))
                    self.assertEqual(first.data, payload)
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 2)
                    calls_after_miss = authority.calls
                    identity = file_range_identity(hook.binding, request)
                    self.assertEqual(_entry_path(cache_root, identity).read_bytes(), payload)

                    second = next(files.iter_verified_ranges([request], media_cache=hook))
                    self.assertEqual(second.data, payload)
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 2)
                    self.assertGreater(authority.calls, calls_after_miss)

                    # Corrupt local bytes fall back to the original authorized FILE read.
                    _entry_path(cache_root, identity).write_bytes(b"X" * size)
                    third = next(files.iter_verified_ranges([request], media_cache=hook))
                    self.assertEqual(third.data, payload)
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 3)
                    self.assertEqual(_entry_path(cache_root, identity).read_bytes(), payload)
                    self.assertEqual(next(files.iter_verified_ranges([request], media_cache=hook)).data, payload)
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 3)

                    # A new ACL generation is never served from the obsolete entry.
                    authority.acl_generation = "acl-2"
                    with self.assertRaises(PermissionError):
                        next(files.iter_verified_ranges([request], media_cache=hook))
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 3)
                    new_hook = VerifiedMediaRead(cache=cache, binding=_binding(acl="acl-2"),
                                                 authorize=authorize)
                    self.assertEqual(next(files.iter_verified_ranges([request], media_cache=new_hook)).data,
                                     payload)
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 4)
                    new_identity = file_range_identity(new_hook.binding, request)
                    self.assertNotEqual(identity.cache_key, new_identity.cache_key)

                    # Per-read authorization and real Coordinator denial fail closed without loader.
                    authority.revoked = True
                    with self.assertRaises(PermissionError):
                        next(files.iter_verified_ranges([request], media_cache=new_hook))
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 4)
                    authority.revoked = False

                    denied = True
                    with self.assertRaises(RequestError):
                        next(files.iter_verified_ranges([request], media_cache=new_hook))
                    self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 4)
                    denied = False

                    # Default NONE and unavailable providers keep the original authorized loader.
                    for kind in (None, "JUICEFS", "ALLUXIO"):
                        provider = create_cache() if kind is None else create_cache(kind)
                        fallback = VerifiedMediaRead(cache=provider, binding=_binding(acl="acl-2"),
                                                     authorize=authorize)
                        before = sum(method == "GET" for method, *_ in fixture.requests)
                        for _ in range(2):
                            self.assertEqual(
                                next(files.iter_verified_ranges([request], media_cache=fallback)).data, payload)
                        self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), before + 2)

    def test_file_hook_rejects_wrong_hook_type_and_preserves_default_path(self):
        size = 32
        payload = b"x" * size
        fixture = FileFixture(size)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, token="owner", allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = files.stat(self.location)
                request = VerifiedFileRangeRequest("slice", version, 0, size, sha256(payload).hexdigest())
                with self.assertRaises(TypeError):
                    next(files.iter_verified_ranges([request], media_cache=object()))
                self.assertEqual(next(files.iter_verified_ranges([request])).data, payload)
                self.assertEqual(sum(method == "GET" for method, *_ in fixture.requests), 1)


class VerifiedMediaBlobHookTest(unittest.TestCase):
    def test_blob_rest_and_flight_hook_miss_hit_revocation_corruption_and_fallback(self):
        factory = _BlobFactory()
        snapshot = factory.snapshot()
        payload = bytes([11, 22])
        expectation = BlobWindowExpectation(factory.source, 3, sha256(payload).hexdigest())
        fixture = CoordinatorFixture()
        mode = "ok"
        response_source = factory.source

        def reply(method, path, body):
            if mode == "denied":
                return 403, {"error": "current Blob access revoked"}
            if mode == "wrong_bytes":
                wrong = bytes([99, 98])
                response = factory.response(wrong, source=response_source)
                return 200, response
            return 200, factory.response(payload, source=response_source)

        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            authority = _LocalAuthority()
            with tempfile.TemporaryDirectory() as temporary:
                cache_root = Path(temporary).resolve() / "cache"
                cache = create_cache("LOCAL", root=cache_root)
                hook = VerifiedMediaRead(cache=cache, binding=_binding(), authorize=authority)
                first = read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                                media_cache=hook, expectation=expectation)
                self.assertEqual(first, DatasetBlobCell(factory.source, 3, payload))
                posts = sum(method == "POST" for method, *_ in fixture.requests)
                self.assertEqual(posts, 1)
                identity = blob_window_identity(hook.binding, snapshot, "payload", 9, expectation,
                                                offset=1, length=2)
                self.assertEqual(_entry_path(cache_root, identity).read_bytes(), payload)

                second = read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                                 media_cache=hook, expectation=expectation)
                self.assertEqual(second, first)
                self.assertEqual(sum(method == "POST" for method, *_ in fixture.requests), 1)

                # The Flight hook shares the exact Blob identity and serves a cached window
                # without opening a Flight read or importing Arrow.
                flight = read_dataset_blob_window_flight(client, snapshot, "payload", 9, offset=1, length=2,
                                                         media_cache=hook, expectation=expectation)
                self.assertEqual(flight, first)
                self.assertEqual(sum(method == "POST" for method, *_ in fixture.requests), 1)

                authority.revoked = True
                for reader in (read_dataset_blob_window, read_dataset_blob_window_flight):
                    with self.assertRaises(PermissionError):
                        reader(client, snapshot, "payload", 9, offset=1, length=2,
                               media_cache=hook, expectation=expectation)
                self.assertEqual(sum(method == "POST" for method, *_ in fixture.requests), 1)
                authority.revoked = False

                _entry_path(cache_root, identity).write_bytes(b"X" * len(payload))
                third = read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                                media_cache=hook, expectation=expectation)
                self.assertEqual(third, first)
                self.assertEqual(sum(method == "POST" for method, *_ in fixture.requests), 2)
                self.assertEqual(_entry_path(cache_root, identity).read_bytes(), payload)

                authority.acl_generation = "acl-2"
                with self.assertRaises(PermissionError):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                             media_cache=hook, expectation=expectation)
                new_hook = VerifiedMediaRead(cache=cache, binding=_binding(acl="acl-2"), authorize=authority)
                fourth = read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                                 media_cache=new_hook, expectation=expectation)
                self.assertEqual(fourth, first)
                self.assertEqual(sum(method == "POST" for method, *_ in fixture.requests), 3)
                new_identity = blob_window_identity(new_hook.binding, snapshot, "payload", 9, expectation,
                                                    offset=1, length=2)
                self.assertNotEqual(identity.cache_key, new_identity.cache_key)

                # A changed response source/size/bytes is refused against the trusted expectation.
                response_source = "e" * 64
                uncached = VerifiedMediaRead(cache=create_cache(
                    "LOCAL", root=Path(temporary).resolve() / "cache-wrong"), binding=_binding(acl="acl-2"),
                    authorize=authority)
                with self.assertRaises(ProtocolError):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                             media_cache=uncached, expectation=expectation)
                response_source = factory.source
                with self.assertRaisesRegex(ValueError, "Expectation"):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                             media_cache=new_hook)
                with self.assertRaises(ValueError):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                             media_cache=new_hook, expectation=None)
                with self.assertRaises(ValueError):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=0, length=0,
                                             media_cache=new_hook,
                                             expectation=BlobWindowExpectation(factory.source, 3, "0" * 64))
                with self.assertRaises(TypeError):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                             media_cache=object(), expectation=expectation)
                with self.assertRaises(ValueError):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                             expectation=expectation)
                with self.assertRaises(ProtocolError):
                    read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                             media_cache=new_hook,
                                             expectation=BlobWindowExpectation(factory.source, 3, "0" * 64))

                for kind in ("JUICEFS", "ALLUXIO"):
                    fallback = VerifiedMediaRead(cache=create_cache(kind), binding=_binding(acl="acl-2"),
                                                 authorize=authority)
                    before = sum(method == "POST" for method, *_ in fixture.requests)
                    for _ in range(2):
                        self.assertEqual(
                            read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2,
                                                     media_cache=fallback, expectation=expectation), first)
                    self.assertEqual(sum(method == "POST" for method, *_ in fixture.requests), before + 2)

    def test_blob_identity_separates_rows_columns_and_sources(self):
        factory = _BlobFactory(columns=("payload", "other"))
        snapshot = factory.snapshot()
        payload = b"same-bytes"
        expectation = BlobWindowExpectation(factory.source, len(payload), sha256(payload).hexdigest())
        binding = _binding()
        base = blob_window_identity(binding, snapshot, "payload", 1, expectation,
                                    offset=0, length=len(payload))
        row = blob_window_identity(binding, snapshot, "payload", 2, expectation,
                                   offset=0, length=len(payload))
        column = blob_window_identity(binding, snapshot, "other", 1, expectation,
                                      offset=0, length=len(payload))
        source = blob_window_identity(binding, snapshot, "payload", 1,
                                      BlobWindowExpectation("d" * 64, len(payload), sha256(payload).hexdigest()),
                                      offset=0, length=len(payload))
        acl = blob_window_identity(_binding(acl="acl-2"), snapshot, "payload", 1, expectation,
                                   offset=0, length=len(payload))
        self.assertEqual(len({item.cache_key for item in (base, row, column, source, acl)}), 5)


class VerifiedMediaExternalHookTest(unittest.TestCase):
    manifest = "a" * 64
    root = "b" * 64

    def snapshot(self):
        expires = datetime.now(timezone.utc) + timedelta(minutes=2)
        return SnapshotDatasetManifest(
            "lake", "training", "samples", 7, self.manifest, "c" * 64, ("sample_id",),
            int(expires.timestamp() * 1000), (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "3"),),
        )

    def metadata(self):
        return {"manifestSha256": self.manifest, "mediaRootSha256": self.root,
                "page": 0, "nextPage": None,
                "members": [{"memberId": "cam-1", "offset": 55, "length": 10,
                             "objectSha256": "d" * 64}]}

    def test_external_media_hook_miss_hit_revocation_corruption_mismatch_and_fallback(self):
        payload = b"rgb"
        expectation = ExternalMediaWindowExpectation(sha256(payload).hexdigest())
        fixture = CoordinatorFixture()
        mode = "ok"

        def reply(method, path, body):
            if method == "GET":
                return 200, self.metadata()
            if mode == "denied":
                return 403, {"error": "current window revoked"}
            data = payload if mode == "ok" else b"bad"
            return 200, {"manifestSha256": self.manifest, "mediaRootSha256": self.root,
                         "memberId": "cam-1", "offset": 57, "data": b64encode(data).decode(),
                         "windowSha256": sha256(data).hexdigest()}

        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, self.snapshot())
            authority = _LocalAuthority()
            with tempfile.TemporaryDirectory() as temporary:
                cache_root = Path(temporary).resolve() / "cache"
                cache = create_cache("LOCAL", root=cache_root)
                hook = VerifiedMediaRead(cache=cache, binding=_binding(), authorize=authority)
                self.assertEqual(read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                                            media_cache=hook, expectation=expectation), payload)
                posts = lambda: sum(method == "POST" for method, *_ in fixture.requests)
                self.assertEqual(posts(), 1)
                member = retained.members[0]
                identity = external_media_identity(hook.binding, retained, member, expectation,
                                                   offset=57, length=3)
                self.assertEqual(_entry_path(cache_root, identity).read_bytes(), payload)

                self.assertEqual(read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                                            media_cache=hook, expectation=expectation), payload)
                self.assertEqual(posts(), 1)

                authority.revoked = True
                with self.assertRaises(PermissionError):
                    read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                               media_cache=hook, expectation=expectation)
                self.assertEqual(posts(), 1)
                authority.revoked = False

                _entry_path(cache_root, identity).write_bytes(b"XXX")
                self.assertEqual(read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                                            media_cache=hook, expectation=expectation), payload)
                self.assertEqual(posts(), 2)

                authority.acl_generation = "acl-2"
                with self.assertRaises(PermissionError):
                    read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                               media_cache=hook, expectation=expectation)
                new_hook = VerifiedMediaRead(cache=cache, binding=_binding(acl="acl-2"), authorize=authority)
                self.assertEqual(read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                                            media_cache=new_hook, expectation=expectation), payload)
                self.assertEqual(posts(), 3)

                # Response bytes differ from the independently expected window digest: fail closed.
                mode = "wrong"
                uncached = VerifiedMediaRead(cache=create_cache(
                    "LOCAL", root=Path(temporary).resolve() / "cache-wrong"), binding=_binding(acl="acl-2"),
                    authorize=authority)
                with self.assertRaises(ProtocolError):
                    read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                               media_cache=uncached, expectation=expectation)
                self.assertEqual(posts(), 4)
                mode = "ok"
                with self.assertRaisesRegex(ValueError, "member interval"):
                    read_external_media_window(client, retained, "cam-1", offset=54, length=3,
                                               media_cache=new_hook, expectation=expectation)
                self.assertEqual(posts(), 4)
                with self.assertRaises(ValueError):
                    read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                               media_cache=new_hook)
                with self.assertRaises(TypeError):
                    read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                               media_cache=object(), expectation=expectation)
                with self.assertRaises(ValueError):
                    read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                               expectation=expectation)

                for kind in ("JUICEFS", "ALLUXIO"):
                    fallback = VerifiedMediaRead(cache=create_cache(kind), binding=_binding(acl="acl-2"),
                                                 authorize=authority)
                    before = posts()
                    for _ in range(2):
                        self.assertEqual(
                            read_external_media_window(client, retained, "cam-1", offset=57, length=3,
                                                       media_cache=fallback, expectation=expectation), payload)
                    self.assertEqual(posts(), before + 2)

    def test_external_identity_rejects_member_outside_manifest_and_separates_ranges(self):
        snapshot = self.snapshot()
        # Build one manifest through the same validated types without network I/O.
        metadata = self.metadata()
        member = ExternalMediaMember("cam-1", 55, 10, "d" * 64)
        from pangrova.dataset_external_media import ExternalMediaManifest
        manifest = ExternalMediaManifest(snapshot, self.root, (member,))
        foreign = ExternalMediaMember("cam-2", 0, 1, "e" * 64)
        expectation = ExternalMediaWindowExpectation(sha256(b"rgb").hexdigest())
        first = external_media_identity(_binding(), manifest, member, expectation, offset=57, length=3)
        second = external_media_identity(_binding(), manifest, member, expectation, offset=58, length=2)
        self.assertNotEqual(first.cache_key, second.cache_key)
        self.assertEqual(first.schema_identity, "jpeg-v1")
        with self.assertRaises(ValueError):
            external_media_identity(_binding(), manifest, foreign, expectation, offset=0, length=1)
        with self.assertRaises(ValueError):
            external_media_identity(_binding(), manifest, member, expectation, offset=54, length=3)
        with self.assertRaises(ValueError):
            external_media_identity(_binding(), manifest, member, ExternalMediaWindowExpectation("0" * 63),
                                    offset=57, length=3)
        self.assertEqual(metadata["members"][0]["memberId"], "cam-1")


class CacheHookPublicSurfaceTest(unittest.TestCase):
    def test_public_exports_identity_guards_and_framework_free_import(self):
        import subprocess
        import sys

        from pangrova import integrations
        from pangrova.integrations import StageReceiptRoster, require_stage_output_authority
        from pangrova.integrations import cache as cache_module

        self.assertTrue(callable(require_stage_output_authority))
        self.assertTrue(hasattr(StageReceiptRoster, "from_intent"))
        names = cache_module.__all__
        self.assertEqual(len(names), len(set(names)))
        self.assertTrue(all(name.isidentifier() and not name.startswith("_") for name in names))
        self.assertTrue(all(hasattr(cache_module, name) for name in names))
        for required in ("VerifiedMediaRead", "MediaIdentityBinding", "JuiceFSReadOnlyReplicaCache",
                         "AlluxioReadOnlyReplicaCache", "MountQualification", "MountProbe"):
            self.assertIn(required, names)
        self.assertEqual(cache_module.create_cache().kind, "NONE")
        self.assertEqual(len(integrations.__all__), len(set(integrations.__all__)))
        script = (
            "import sys\n"
            "import pangrova\n"
            "import pangrova.integrations\n"
            "import pangrova.integrations.cache\n"
            "forbidden = {'torch', 'ray', 'daft', 'pyarrow', 'numpy'}\n"
            "assert not forbidden.intersection(sys.modules), sorted(forbidden.intersection(sys.modules))\n"
        )
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True,
                                check=False, env=os.environ.copy())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        # New cache modules use only public SDK/integration exports, never private imports.
        root = Path(__file__).resolve().parents[1]
        for relative in ("src/pangrova/integrations/cache/read.py",
                         "src/pangrova/integrations/cache/replica.py",
                         "src/pangrova/integrations/cache/juicefs.py",
                         "src/pangrova/integrations/cache/alluxio.py"):
            source = (root / relative).read_text()
            self.assertNotIn("pangrova.integrations._", source)
            self.assertNotIn("from ._stage_authority", source)
            self.assertNotIn("from ._receipt_roster", source)
        for relative in ("src/pangrova/files.py", "src/pangrova/dataset_blob.py",
                         "src/pangrova/dataset_external_media.py"):
            source = (root / relative).read_text()
            self.assertNotIn("integrations._", source)

    def test_identity_and_hook_guards_fail_closed(self):
        binding = _binding()
        payload = b"abc"
        fixture = FileFixture(3)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, token="owner", allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                location = FileLocation("stages", "lake", "data", "incoming", "images/item.png")
                version = files.stat(location)
                request = VerifiedFileRangeRequest("slice", version, 0, 3, sha256(payload).hexdigest())
                identity = file_range_identity(binding, request)
                self.assertEqual(identity.object_version, version.version)
                self.assertEqual(identity.offset, 0)
                self.assertEqual(identity.length, 3)
                self.assertEqual(identity.sha256, sha256(payload).hexdigest())

                with self.assertRaises(TypeError):
                    file_range_identity(binding, object())
                with self.assertRaises(TypeError):
                    file_range_identity(object(), request)
                with self.assertRaises(ValueError):
                    MediaIdentityBinding("", "store", "schema", "acl", "retention")
                with self.assertRaises(ValueError):
                    BlobWindowExpectation("a" * 63, 1, "b" * 64)
                with self.assertRaises(ValueError):
                    ExternalMediaWindowExpectation("A" * 64)
                with self.assertRaises(TypeError):
                    VerifiedMediaRead(cache=object(), binding=binding, authorize=lambda identity: None)
                with self.assertRaises(TypeError):
                    VerifiedMediaRead(cache=create_cache(), binding=binding, authorize=None)  # type: ignore[arg-type]
                with self.assertRaises(TypeError):
                    VerifiedMediaRead(cache=create_cache(), binding=object(), authorize=lambda identity: None)
                with self.assertRaises(ValueError):
                    read_verified_media(object(), loader=lambda _: payload, authorize=lambda identity: None)
                with self.assertRaises(ValueError):
                    read_verified_media(identity, loader=None, authorize=lambda identity: None)  # type: ignore[arg-type]
                self.assertEqual(
                    read_verified_media(identity, loader=lambda _: payload,
                                        authorize=lambda identity: None), payload)
                with self.assertRaises(ProtocolError):
                    read_verified_media(identity, loader=lambda _: b"abd",
                                        authorize=lambda identity: None)


if __name__ == "__main__":
    unittest.main()
