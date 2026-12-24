"""Installed SDK witness of original Stage/model-row/derived-vector output bytes."""
import hashlib
import json
import os
import struct
import sys

import pyarrow.types as types

from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import discover_external_media, read_external_media_window

def verify_rows(stream, witness, outputs):
    """Verify all actual returned Arrow rows before delivering a qualification receipt."""
    expected = {row["memberId"]: row for row in witness["rows"]}
    dimension = witness["dimension"]
    outputs = dict(outputs)
    seen = set()
    field = stream.schema.field("embedding")
    assert types.is_list(field.type) or types.is_fixed_size_list(field.type)
    assert types.is_float32(field.type.value_type)
    assert field.metadata[b"ARROW:extension:name"] == b"pangrova.vector"
    assert field.metadata[b"ARROW:extension:metadata"] == str(dimension).encode()
    for batch in stream:
        for row in batch.to_pylist():
            member = row["member_id"]
            assert member not in seen and member in expected
            record = expected[member]
            assert row["id"] == record["id"]
            assert row["source_manifest"] == witness["sourceManifest"]
            assert row["source_root"] == witness["sourceRoot"]
            assert row["slice_sha"] == record["sliceSha256"]
            assert row["model_sha"] == witness["modelSha256"]
            assert len(row["embedding"]) == dimension
            payload = struct.pack("<" + "f" * dimension, *row["embedding"])
            assert payload == outputs.pop(record["outputMemberId"])
            assert hashlib.sha256(payload).hexdigest() == record["outputSha256"]
            seen.add(member)
    assert seen == set(expected) and not outputs


def main():
    manifest, root, body = sys.argv[1:]
    witness = json.loads(body)
    expected = {row["memberId"]: row for row in witness["rows"]}
    dimension = witness["dimension"]
    assert len(expected) == 2 and dimension == 384
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
        source = get_snapshot_dataset_manifest(client, "spec_catalog", "default", "model_raw", 1)
        assert source.manifest_sha256 == witness["sourceManifest"]
        raw = discover_external_media(client, source)
        assert raw.media_root_sha256 == witness["sourceRoot"]
        assert {member.member_id for member in raw.members} == set(expected)
        for member in raw.members:
            data = read_external_media_window(client, raw, member.member_id,
                                              offset=member.offset, length=member.length)
            assert hashlib.sha256(data).hexdigest() == expected[member.member_id]["sliceSha256"]
        dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", "model_vectors", 1)
        assert dataset.manifest_sha256 == manifest
        media = discover_external_media(client, dataset)
        assert media.media_root_sha256 == root
        outputs = {}
        for member in media.members:
            data = read_external_media_window(client, media, member.member_id,
                                              offset=member.offset, length=member.length)
            assert len(data) == 4 * dimension
            outputs[member.member_id] = data
        with open_snapshot_dataset(client, dataset) as stream:
            verify_rows(stream, witness, outputs)
    print("Stage model VECTOR manifest=" + manifest + " rows=2")


if __name__ == "__main__":
    main()
