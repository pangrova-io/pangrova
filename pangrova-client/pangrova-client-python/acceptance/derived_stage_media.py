"""Installed SDK witness for original retained Stage bytes and ordinary protected snapshot Flight."""
import os
import sys
from hashlib import sha256
from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import (
    discover_external_media, read_external_media_window, read_external_media_windows,
    ExternalMediaWindowRequest, ExternalMediaManifest, ExternalMediaMember,
)
from pangrova.errors import RequestError

mode, raw_digest, raw_root, derived_digest, derived_root = sys.argv[1:]
with Client(os.environ["PANGROVA_URL"], allow_insecure=True,
            username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
            flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
            flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
            flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
    for name, digest, root, expected in (
        ("raw_media", raw_digest, raw_root, b"raw-labels"),
        ("derived_media", derived_digest, derived_root, b"corrected-labels"),
    ):
        if (mode == "deny" and name != "derived_media") or (mode == "raw" and name != "raw_media"):
            continue
        dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", name, 1)
        assert dataset.manifest_sha256 == digest
        if mode == "deny" and name == "derived_media":
            stale = ExternalMediaManifest(dataset, root, (
                ExternalMediaMember("corrected", 0, len(expected), sha256(expected).hexdigest()),
            ))
            for read in (
                lambda: discover_external_media(client, dataset),
                lambda: read_external_media_window(client, stale, "corrected", offset=0, length=1),
                lambda: read_external_media_windows(client, stale, "corrected",
                    (ExternalMediaWindowRequest("old", 0, 1),)),
            ):
                try:
                    read()
                except RequestError as denied:
                    assert denied.status == 403
                else:
                    raise AssertionError("withdrawn media access succeeded")
            try:
                with open_snapshot_dataset(client, dataset) as stream:
                    for _ in stream:
                        raise AssertionError("withdrawn snapshot returned rows")
                raise AssertionError("withdrawn snapshot opened")
            except RequestError as denied:
                assert denied.status == 403
            continue
        media = discover_external_media(client, dataset)
        assert media.media_root_sha256 == root
        (member,) = media.members
        assert read_external_media_window(client, media, member.member_id,
                                          offset=member.offset, length=member.length) == expected
        assert read_external_media_windows(client, media, member.member_id, (
            ExternalMediaWindowRequest("tail", member.offset + 4, member.length - 4),
            ExternalMediaWindowRequest("head", member.offset, 4),
        )) == (expected[4:], expected[:4])
        rows = []
        with open_snapshot_dataset(client, dataset) as stream:
            for batch in stream:
                rows.extend(batch.column(0).to_pylist())
        assert rows == [7], rows
print("Stage derived SQL/Flight and media mode=" + mode)
