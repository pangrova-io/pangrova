"""Actual local Arrow Flight + conditional HTTP media + external TAR/SQLite checkpoint."""

from contextlib import ExitStack, contextmanager
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tarfile
import tempfile
from threading import Thread
from types import SimpleNamespace
import tracemalloc
import unittest

from pangrova import Client
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.files import FileClient, FileLocation, FileSpace
from test_client import CoordinatorFixture, coordinator
from test_dataset_client import FixtureRest
from test_rgbd_episode_example import DescriptorFlight
from test_seekable_file import SparseRangeFixture, media_corpus

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from multimodal_shard import COLUMNS, COPY_WINDOW, LAYOUT, _sample, export_shard, local_shard_publisher
finally:
    sys.path.remove(str(EXAMPLES))


def digest_reader(source):
    digest = hashlib.sha256()
    size = 0
    for chunk in iter(lambda: source.read(COPY_WINDOW), b""):
        digest.update(chunk)
        size += len(chunk)
    return size, digest.hexdigest()


class MultimodalShardTest(unittest.TestCase):
    def test_audio_and_video_members_preserve_declared_type_and_original_file_identity(self):
        space = FileSpace("volumes", "lake", "training", "media")
        manifest = SimpleNamespace(catalog="lake", schema="training", name="clips", version=1,
                                   manifest_sha256="f" * 64)
        for mime, suffix in (("video/mp4", "mp4"), ("audio/wav", "wav")):
            with self.subTest(mime=mime):
                row = ("clip", "frame", "original", "version-a", 1024, None, "a" * 64, mime)
                _, source, digest, extension, description = _sample(space, manifest, 3, row)
                self.assertEqual(extension, suffix)
                media = json.loads(description)["media"]
                self.assertEqual((source.version, media["version"], media["path"]),
                                 ("version-a", "version-a", "original"))
                self.assertEqual((media["mime_type"], media["size"], media["sha256"]), (mime, 1024, digest))

    def test_real_document_and_image_shards_resume_exact_confirmed_interval_in_bounded_memory(self):
        space = FileSpace("volumes", "lake", "training", "media")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            image = root / "pixel.png"
            image.write_bytes(media_corpus()["images/pixel.png"])
            document = root / "document.txt"
            # Actual multi-MiB synthetic UTF-8 text, not one whole-file Python allocation.
            paragraph = "Synthetic training example. 示例数据。\n".encode("utf-8")
            with document.open("wb") as output:
                for _ in range(96 * 1024):
                    output.write(paragraph)
            stores = {}
            digests = {}
            for path, relative, version in ((image, "images/pixel.png", "image-v1"),
                                            (document, "docs/document.txt", "doc-v1")):
                store = SparseRangeFixture(path, FileLocation(space.kind, space.catalog, space.schema,
                                                              space.space, relative))
                store.version = version
                store.etag = f'"{version}"'
                stores[relative] = store
                with path.open("rb") as source:
                    digests[relative] = digest_reader(source)
            self.assertGreater(digests["docs/document.txt"][0], 4 * 1024 * 1024)

            sources = ["images/pixel.png", "images/pixel.png", "docs/document.txt", "images/pixel.png"]
            captions = ["not assigned", "Red pixel", "Synthetic text annotation", "Same original image"]
            rows = []
            for ordinal, relative in enumerate(sources):
                store = stores[relative]
                mime = "image/png" if relative.endswith(".png") else "text/plain"
                rows.append(dict(zip(COLUMNS, (f"sample-{ordinal}", captions[ordinal], relative,
                                                store.version, store.size, store.etag,
                                                digests[relative][1], mime))))
            flight = DescriptorFlight(rows)
            thread = Thread(target=flight.serve)
            thread.start()
            self.addCleanup(thread.join)
            self.addCleanup(flight.shutdown)
            rest = FixtureRest(flight)
            self.addCleanup(rest.close)
            rest.manifest["columns"] = list(COLUMNS)
            rest.manifest["splitRowCounts"] = {"all": len(rows)}
            rest.segments = [(0, 3, 48 << 20), (3, 4, 48 << 20)]
            with rest.client() as client:
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
            request = DatasetRangeRequest(manifest, 1, 4, COLUMNS)
            checkpoint = DatasetRangeCheckpoint.begin(request)
            output = root / "shards"
            output.mkdir()
            database_path = root / "application.db"
            identity = {"layout": LAYOUT, "file_space": [space.kind, space.catalog, space.schema, space.space],
                        "request": checkpoint.to_dict(), "max_samples": 2, "max_shard_bytes": 8 << 20}
            identity_json = json.dumps(identity, sort_keys=True)

            @contextmanager
            def database():
                connection = sqlite3.connect(database_path)
                try:
                    with connection:
                        yield connection
                finally:
                    connection.close()

            with database() as connection:
                connection.executescript("""
                    CREATE TABLE state (identity TEXT NOT NULL, checkpoint TEXT NOT NULL);
                    CREATE TABLE shards (start INTEGER PRIMARY KEY, stop INTEGER NOT NULL,
                        path TEXT NOT NULL, bytes INTEGER NOT NULL, sha256 TEXT NOT NULL);
                """)
                connection.execute("INSERT INTO state VALUES (?, ?)", (identity_json, json.dumps(checkpoint.to_dict())))

            def load():
                with database() as connection:
                    saved_identity, saved = connection.execute("SELECT * FROM state").fetchone()
                    self.assertEqual(saved_identity, identity_json)
                    return DatasetRangeCheckpoint.from_dict(json.loads(saved))

            def publish(before, after, artifact):
                receipts = []
                install = local_shard_publisher(output, identity, receipts)
                install(before, after, artifact)
                # Normal reinstallation of the exact same immutable artifact
                # reuses bytes rather than overwriting or adding an extra shard.
                install(before, after, artifact)
                self.assertEqual(receipts[0], receipts[1])
                receipt = receipts[0]
                with database() as connection:
                    connection.execute("INSERT INTO shards VALUES (?, ?, ?, ?, ?)",
                                       (receipt["start"], receipt["stop"], receipt["path"],
                                        receipt["bytes"], receipt["sha256"]))
                    self.assertEqual(connection.execute(
                        "UPDATE state SET checkpoint = ? WHERE identity = ? AND checkpoint = ?",
                        (json.dumps(after.to_dict()), identity_json,
                         json.dumps(before.to_dict()))).rowcount, 1)

            with ExitStack() as stack:
                origins = {relative: stack.enter_context(store.worker())
                           for relative, store in stores.items()}
                grants = {name: stores[name].coordinator(origin).override for name, origin in origins.items()}
                coord = CoordinatorFixture()
                coord.override = lambda method, path, body: grants[body["path"]](method, path, body)
                url = stack.enter_context(coordinator(coord))
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=list(origins.values()),
                                       allow_insecure=True, chunk_bytes=COPY_WINDOW)
                    tracemalloc.start()
                    try:
                        first = export_shard(rest.client, files, space, load(), request, output, publish,
                                             max_samples=2, max_shard_bytes=8 << 20)
                        _, peak = tracemalloc.get_traced_memory()
                    finally:
                        tracemalloc.stop()
                    self.assertLess(peak, digests["docs/document.txt"][0])
                    self.assertEqual(first.next_position, 3)
                    self.assertEqual(first, load())
                    self.assertEqual(flight.calls, [(1, 3)])
                    self.assertEqual(stores["docs/document.txt"].ranges, [(0, document.stat().st_size)])
                    self.assertEqual(stores["images/pixel.png"].ranges, [(0, image.stat().st_size)])
                # Replace the application process-local clients, not its durable
                # assignment. Resume from actual app transaction state.
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=list(origins.values()),
                                       allow_insecure=True, chunk_bytes=COPY_WINDOW)
                    final = export_shard(rest.client, files, space, load(), request, output, publish,
                                         max_samples=2, max_shard_bytes=8 << 20)
                    self.assertTrue(final.complete)
                    self.assertEqual(final, load())
                    self.assertEqual(flight.calls, [(1, 3), (3, 4)])
                    self.assertEqual(stores["docs/document.txt"].ranges, [(0, document.stat().st_size)])
                    self.assertEqual(stores["images/pixel.png"].ranges, [(0, image.stat().st_size)] * 2)
                    self.assertEqual(export_shard(rest.client, files, space, final, request, output, publish,
                                                  max_samples=2, max_shard_bytes=8 << 20), final)
                    self.assertEqual(flight.calls, [(1, 3), (3, 4)])

            with database() as connection:
                receipts = connection.execute("SELECT * FROM shards ORDER BY start").fetchall()
            self.assertEqual([(start, stop) for start, stop, *_ in receipts], [(1, 3), (3, 4)])
            self.assertEqual(len(list(output.glob("*.tar"))), 2)
            self.assertFalse(list(output.glob(".multimodal-shard-*")))
            for start, stop, filename, size, digest in receipts:
                path = output / filename
                with path.open("rb") as original:
                    self.assertEqual(digest_reader(original), (size, digest))
                self.assertLessEqual(size, 8 << 20)
                # Standard-library TAR reader independently consumes each sample
                # group and all actual media bytes. No framework shim is used.
                with tarfile.open(path, "r:") as archive:
                    expected_names = []
                    for ordinal in range(start, stop):
                        stem = f"{ordinal:020d}"
                        relative = sources[ordinal]
                        ext = "png" if relative.endswith(".png") else "document.txt"
                        expected_names += [stem + ".txt", stem + "." + ext, stem + ".json"]
                        with archive.extractfile(stem + ".txt") as caption:
                            self.assertEqual(caption.read(), captions[ordinal].encode("utf-8"))
                        with archive.extractfile(stem + "." + ext) as media:
                            self.assertEqual(digest_reader(media), digests[relative])
                        with archive.extractfile(stem + ".json") as metadata:
                            fact = json.load(metadata)
                            self.assertEqual((fact["ordinal"], fact["sample_id"], fact["layout"]),
                                             (ordinal, f"sample-{ordinal}", LAYOUT))
                            self.assertEqual(fact["dataset"]["manifest_sha256"], manifest.manifest_sha256)
                            self.assertEqual(fact["media"]["version"], stores[relative].version)
                            self.assertEqual(fact["media"]["sha256"], digests[relative][1])
                    self.assertEqual(archive.getnames(), expected_names)
            print(f"External TAR shard proof: streamed document={document.stat().st_size} bytes, "
                  f"Python peak={peak}, media requests=3, committed ranges=[1,3),[3,4)")


if __name__ == "__main__":
    unittest.main()
