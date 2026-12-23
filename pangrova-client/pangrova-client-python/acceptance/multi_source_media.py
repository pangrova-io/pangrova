"""Installed SDK witness using the original signed mixed-vector fixture and Stage retention owner."""
import json
import os
import sys

from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import discover_external_media, read_external_media_window

manifest, root, expected_rows = sys.argv[1:]
with Client(os.environ["PANGROVA_URL"], allow_insecure=True,
            username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
            flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
            flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
            flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
    dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", "multi_external_media", 1)
    assert dataset.manifest_sha256 == manifest
    sources = sorted(source.source_id for source in dataset.source_versions)
    assert len(sources) == 3
    media = discover_external_media(client, dataset)
    assert media.media_root_sha256 == root
    assert {member.member_id: member.source_id for member in media.members} == {
        "camera": sources[0], "labels": sources[1]}
    payloads = {"camera": b"original-camera", "labels": b"original-labels"}
    for member in media.members:
        assert read_external_media_window(client, media, member.member_id,
                                          offset=member.offset, length=member.length) == payloads[member.member_id]
    rows = []
    with open_snapshot_dataset(client, dataset) as stream:
        for batch in stream:
            rows.extend(batch.column(0).to_pylist())
    assert sorted(rows) == sorted(json.loads(expected_rows)), rows
print("Original multi-source media SQL/Flight manifest=" + manifest)
