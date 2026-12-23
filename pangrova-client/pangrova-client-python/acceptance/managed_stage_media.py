"""Installed client witness for the actual winning Native Stage import's managed bytes and Flight rows."""
import os
import sys
from hashlib import sha256
from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import (
    discover_external_media, read_external_media_windows, read_external_media_window,
    ExternalMediaWindowRequest, ExternalMediaManifest, ExternalMediaMember,
)
from pangrova.errors import RequestError

mode, name, digest, root = sys.argv[1:]
original = bytearray((i * 73 + 4) & 255 for i in range(128 * 1024 + 5))
if mode in ("derived", "deny"):
    original[0] ^= 1
original = bytes(original)
with Client(os.environ["PANGROVA_URL"], allow_insecure=True,
            username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
            flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
            flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
            flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
    dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", name, 1)
    assert dataset.manifest_sha256 == digest
    if mode == "deny":
        stale = ExternalMediaManifest(dataset, root, (
            ExternalMediaMember("derived-output", 0, len(original), sha256(original).hexdigest()),
        ))
        for read in (
            lambda: discover_external_media(client, dataset),
            lambda: read_external_media_window(client, stale, "derived-output", offset=0, length=1),
            lambda: read_external_media_windows(client, stale, "derived-output",
                                               (ExternalMediaWindowRequest("old", 0, 1),)),
        ):
            try:
                read()
            except RequestError as denied:
                assert denied.status == 403
            else:
                raise AssertionError("withdrawn managed-derived media access succeeded")
        try:
            with open_snapshot_dataset(client, dataset):
                raise AssertionError("withdrawn managed-derived Flight opened")
        except RequestError as denied:
            assert denied.status == 403
    else:
        media = discover_external_media(client, dataset)
        assert media.media_root_sha256 == root
        (member,) = media.members
        assert member.object_sha256 == sha256(original).hexdigest()
        assert member.length == len(original)
        windows = (ExternalMediaWindowRequest("cross", 65530, 28),
                   ExternalMediaWindowRequest("tail", len(original) - 5, 5),
                   ExternalMediaWindowRequest("head", 0, 8))
        assert read_external_media_windows(client, media, member.member_id, windows) == (
            original[65530:65558], original[-5:], original[:8],
        )
        rows = []
        with open_snapshot_dataset(client, dataset) as stream:
            for batch in stream:
                rows.extend(batch.column(0).to_pylist())
        assert rows == [1], rows
print("Managed Stage Dataset media=" + digest + " root=" + root + " mode=" + mode)
