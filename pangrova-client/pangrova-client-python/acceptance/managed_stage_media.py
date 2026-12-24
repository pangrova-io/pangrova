"""Installed client witness for the actual winning Native Stage import's managed bytes and Flight rows."""
import json
import os
import sys
from hashlib import sha256
from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import (
    discover_external_media, read_external_media_windows, read_external_media_window,
    ExternalMediaWindowRequest, ExternalMediaManifest, ExternalMediaMember, iter_external_media_selections,
)
from pangrova.errors import RequestError
from pangrova.dataset_media_declaration import append_media_declaration, build_media_declaration, publish_paged_media

mode, name, digest, root = sys.argv[1:]
original = bytearray((i * 73 + 4) & 255 for i in range(128 * 1024 + 5))
if mode in ("derived", "deny", "paged_derived", "paged_deny", "recursive_paged_read", "recursive_paged_deny"):
    original[0] ^= 1
if mode.startswith("recursive_"):
    original[1] ^= 1
original = bytes(original)
with Client(os.environ["PANGROVA_URL"], allow_insecure=True,
            username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
            flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
            flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
            flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
    if mode in ("paged_publish", "paged_append_v2"):
        version = 2 if mode == "paged_append_v2" else 1
        header = json.loads(digest)
        declarations = json.loads(root)
        with build_media_declaration(declarations) as original_pages:
            assert original_pages.header == header and header["memberCount"] == 1
            for ordinal, declaration, siblings in original_pages.pages():
                assert append_media_declaration(client, "spec_catalog", "default", name, version,
                                                header, ordinal, declaration, siblings) == header
        if mode == "paged_publish":
            progress = publish_paged_media(client, "spec_catalog", "default", name, version, header)
            assert progress["state"] == "PUBLISHED"
            assert progress["verifiedPages"] == 1 and progress["authorityCheckedPages"] == 1
        print("Managed Stage Dataset media=" + digest + " root=" + root + " mode=" + mode)
        sys.exit(0)
    dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", name, 1)
    assert dataset.manifest_sha256 == digest
    if mode in ("deny", "paged_deny", "recursive_paged_deny"):
        member_id = "recursive-derived-output" if mode.startswith("recursive_") else "derived-output"
        members = (ExternalMediaMember(member_id, 0, len(original), sha256(original).hexdigest()),)
        stale = (ExternalMediaManifest(dataset, root, members, "dataset-proof-external-s3-v2", 1)
                 if mode != "deny" else ExternalMediaManifest(dataset, root, members))
        for read in (
            lambda: discover_external_media(client, dataset),
            lambda: read_external_media_window(client, stale, member_id, offset=0, length=1),
            lambda: read_external_media_windows(client, stale, member_id,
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
        if mode.startswith(("paged_", "recursive_")):
            (media,) = iter_external_media_selections(client, dataset)
            assert media.member_count == 1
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
        assert rows == ([3] if mode == "recursive_paged_read" else [1]), rows
print("Managed Stage Dataset media=" + digest + " root=" + root + " mode=" + mode)
