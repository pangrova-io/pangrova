"""Offline, opt-in qualification of a pinned real SO-101 two-episode sample.

The source files must already exist. The only socket opened by this script is its
local test coordinator; the installed Pangrova client connects to it over TLS.
Do not run with python -O: the explicit checks below must remain enabled.
"""

import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
import sys

REPOSITORY = "legalaspro/so101_pickplace_auto_v1"
REVISION = "5f6a8322afe3a65ac82388bbdae08f3924e68339"
FRAME_IDS = (620, 621, 0, 1237, 619, 622)
CAMERAS = ("observation.images.top", "observation.images.wrist")
FILE_DIGESTS = {
    "data/chunk-000/file-000.parquet":
        "b47a2973908e409b27210c17c0719d23579fe4382d271eec32bde9bacc35839a",
    "meta/episodes/chunk-000/file-000.parquet":
        "848d80f9cf74ed03451aa1a11bc4f3c64bd616dce87133c9a289264d66125969",
    "meta/info.json":
        "fd3ee665287ed831a81ea2888f45558cebc08f028d5e2822138aa0b866f8e969",
    "meta/stats.json":
        "63241f2d8c965571416f54be02e773c13d0c19582965f6bc5f20b2579155394f",
    "meta/tasks.parquet":
        "5e6452ecef3f19716d02256990fbe23119133f3101ace6ffa5fd3046d78f6c7d",
    "videos/observation.images.top/chunk-000/file-000.mp4":
        "9d64cba0c49b10f9a31ccd230189c3512bcba6fff66b1ad1dff4a79ae325d146",
    "videos/observation.images.wrist/chunk-000/file-000.mp4":
        "8e7345d3d19e4fc675b2396d3dca6ac8d74ae6985c60e848d6da04e7f0d9ec93",
}


def verify_files(root):
    observed = {}
    for relative, digest in FILE_DIGESTS.items():
        path = root / relative
        if not path.is_file() or path.resolve() != path:
            raise ValueError(f"Missing pinned regular file: {relative}")
        actual = sha256()
        with path.open("rb") as source:
            while block := source.read(1 << 20):
                actual.update(block)
        observed[relative] = actual.hexdigest()
        if observed[relative] != digest:
            raise ValueError(f"Pinned SO-101 bytes differ: {relative}")
    return observed


def verify_decoders(root):
    import av
    import numpy as np
    import pyarrow.parquet as pq
    from lerobot.datasets.lerobot_dataset import LeRobotDataset

    dataset = LeRobotDataset(REPOSITORY, root=root, episodes=[0, 1], revision=REVISION,
                             download_videos=False, video_backend="pyav", return_uint8=True)
    assert (dataset.num_episodes, len(dataset)) == (2, 1238)
    rows = pq.read_table(root / "data/chunk-000/file-000.parquet").slice(0, 1238)
    actual = {}
    for index in FRAME_IDS:
        row = dataset[index]
        gold = rows.slice(index, 1).to_pylist()[0]
        assert int(row["index"]) == gold["index"] == index
        assert int(row["episode_index"]) == gold["episode_index"] == int(index >= 621)
        assert int(row["frame_index"]) == gold["frame_index"] == (index if index < 621 else index - 621)
        np.testing.assert_array_equal(row["action"].numpy(), np.asarray(gold["action"], dtype=np.float32))
        np.testing.assert_array_equal(row["observation.state"].numpy(), np.asarray(gold["observation.state"], dtype=np.float32))
        for camera in CAMERAS:
            pixels = row[camera].permute(1, 2, 0).numpy()
            if pixels.dtype != np.uint8:
                pixels = np.asarray(np.rint(pixels * 255), dtype=np.uint8)
            actual[index, camera] = sha256(pixels.tobytes(order="C")).hexdigest()
    for camera in CAMERAS:
        mp4 = root / "videos" / camera / "chunk-000" / "file-000.mp4"
        pending = set(FRAME_IDS)
        with av.open(mp4) as container:
            for index, frame in enumerate(container.decode(video=0)):
                if index in pending:
                    expected = sha256(frame.to_ndarray(format="rgb24").tobytes(order="C")).hexdigest()
                    assert actual[index, camera] == expected, (index, camera, actual[index, camera], expected)
                    pending.remove(index)
                if not pending:
                    break
        assert not pending
    assert len(set(actual.values())) >= len(CAMERAS)

    return {"telemetry_rows": len(FRAME_IDS), "decoded_rgb_hashes": len(actual)}


def verify_client(root, hashes):
    import av
    import pangrova
    from pangrova import Client, ProtocolError
    from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
    from pangrova.dataset_external_media import (
        ExternalMediaWindowRequest, discover_external_media, read_external_media_members,
    )

    repo = Path(__file__).resolve().parents[3]
    sdk_source = repo / "pangrova-client/pangrova-client-python/src"
    if Path(pangrova.__file__).resolve().is_relative_to(sdk_source):
        raise ValueError("Install the candidate Pangrova wheel; do not import a source checkout")
    sys.path.insert(0, str(repo / "pangrova-client/pangrova-client-python/tests"))
    from test_client import CoordinatorFixture, coordinator
    tls_root = repo / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
    tls = (str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem"))
    paths = {}
    wanted = {}
    for camera in CAMERAS:
        file = root / "videos" / camera / "chunk-000/file-000.mp4"
        paths[camera] = file
        with av.open(file) as container:
            stream = container.streams.video[0]
            marks = {}
            # Read physical packet positions from the pinned container, not a frame-to-byte guess.
            for packet in container.demux(stream):
                if packet.pts is None or packet.pos is None or packet.size < 32:
                    continue
                frame = round(packet.pts * stream.time_base * 50)
                if frame in (620, 621):
                    marks[frame] = (packet.pos, min(packet.size, 32_768))
                if len(marks) == 2:
                    break
            assert set(marks) == {620, 621}
            wanted[camera] = marks

    fixture = CoordinatorFixture()
    expires = datetime.now(timezone.utc) + timedelta(minutes=2)
    # Local qualifier identities only; production must use its real published manifest and media root.
    manifest_digest = sha256(REVISION.encode("ascii")).hexdigest()
    manifest = SnapshotDatasetManifest(
        "lake", "training", "samples", 1, manifest_digest, hashes["meta/info.json"], ("sample_id",),
        int(expires.timestamp() * 1000), (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),),
    )
    members = [{"memberId": camera, "offset": 0, "length": file.stat().st_size,
                "objectSha256": hashes[file.relative_to(root).as_posix()]}
               for camera, file in paths.items()]
    root_digest = sha256("".join(member["objectSha256"] for member in members).encode("ascii")).hexdigest()
    identity = {"manifestSha256": manifest_digest, "mediaRootSha256": root_digest}
    fixture.binary_content_type = "application/vnd.pangrova.dataset-media-windows"

    def read_packet_window(camera, offset, length):
        with paths[camera].open("rb") as video:
            video.seek(offset)
            data = video.read(length)
        assert len(data) == length
        return data

    def respond(method, _path, body):
        if method == "GET":
            return 200, {**identity, "page": 0, "nextPage": None, "members": members}
        assert body["manifestSha256"] == manifest_digest and body["mediaRootSha256"] == root_digest
        payload = []
        evidence = []
        for window in body["windows"]:
            data = read_packet_window(window["memberId"], window["offset"], window["length"])
            payload.append(data)
            evidence.append({**window, "status": "complete", "windowSha256": sha256(data).hexdigest()})
        header = json.dumps({**identity, "mediaRootSha256": "0" * 64 if changed_root else root_digest,
                             "windows": evidence}).encode("utf-8")
        return 200, b"PGMW0001" + len(header).to_bytes(4, "big") + header + b"".join(payload)

    fixture.override = respond
    roster = tuple((camera, ExternalMediaWindowRequest(f"{frame}-{camera.rsplit('.', 1)[-1]}",
                                                       *wanted[camera][frame]))
                   for frame in (621, 620) for camera in reversed(CAMERAS))
    changed_root = False
    with coordinator(fixture, tls) as url, Client(url, token="fixture", ca_file=tls[0]) as client:
        retained = discover_external_media(client, manifest)
        output = read_external_media_members(client, retained, roster[:2])
        assert output == tuple(read_packet_window(camera, window.offset, window.length)
                               for camera, window in roster[:2])
    with coordinator(fixture, tls) as url, Client(url, token="fixture", ca_file=tls[0]) as client:
        reopened = discover_external_media(client, manifest)
        assert retained.media_root_sha256 == reopened.media_root_sha256 == root_digest
        tail = read_external_media_members(client, reopened, roster[2:])
        assert tail == tuple(read_packet_window(camera, window.offset, window.length)
                             for camera, window in roster[2:])
        changed_root = True
        try:
            read_external_media_members(client, reopened, roster)
        except ProtocolError:
            pass
        else:
            raise AssertionError("accepted a changed media root")
    assert len(output + tail) == 4

    return {"ordered_packet_windows": len(output + tail), "changed_root_rejected": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset_root", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Python optimized mode removes validation assertions")
    os.environ["HF_HUB_OFFLINE"] = "1"
    os.environ["HF_DATASETS_OFFLINE"] = "1"
    if version("lerobot") != "0.7.1":
        parser.error("Install the qualified LeRobot version 0.7.1")
    root = args.dataset_root.resolve(strict=True)
    hashes = verify_files(root)
    result = {"source": REPOSITORY, "revision": REVISION, "license": "Apache-2.0",
              "episodes": [0, 1], "episode_lengths": [621, 617], "frame_ids": FRAME_IDS,
              "transport": "installed Pangrova SDK + local TLS fixture"}
    result.update(verify_decoders(root))
    result.update(verify_client(root, hashes))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
