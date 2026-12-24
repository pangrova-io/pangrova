"""Actual installed SDK source-bound paged declaration, replay, retained bytes and SQL/Flight."""
import json
import os
import sys

from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import iter_external_media_selections, read_external_media_window
from pangrova.dataset_media_declaration import append_media_declaration, build_media_declaration, publish_paged_media

mode, first, second, rows = sys.argv[1:]
name = "paged_multi_external_media"
with Client(os.environ["PANGROVA_URL"], allow_insecure=True,
            username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
            flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
            flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
            flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
    if mode == "publish":
        header = json.loads(first)
        pages = json.loads(second)
        with build_media_declaration(pages) as original:
            assert original.header == header
            for ordinal, declaration, siblings in original.pages():
                assert append_media_declaration(client, "spec_catalog", "default", name, 1,
                                                header, ordinal, declaration, siblings) == header
                assert append_media_declaration(client, "spec_catalog", "default", name, 1,
                                                header, ordinal, declaration, siblings) == header
        result = publish_paged_media(client, "spec_catalog", "default", name, 1, header)
        assert result["state"] == "PUBLISHED"
        assert result["verifiedPages"] == 2 and result["authorityCheckedPages"] == 2
    elif mode == "read":
        dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", name, 1)
        assert dataset.manifest_sha256 == first
        sources = sorted(source.source_id for source in dataset.source_versions)
        assert len(sources) == 3
        members = []
        for selection in iter_external_media_selections(client, dataset):
            assert selection.media_root_sha256 == second and selection.member_count == 9
            for member in selection.members:
                i = int(member.member_id.removeprefix("clip-"))
                assert member.source_id == sources[0 if i < 8 else 1]
                assert read_external_media_window(client, selection, member.member_id,
                                                  offset=member.offset, length=member.length) == (
                    "original-" + member.member_id).encode()
                members.append(member.member_id)
        assert members == [f"clip-{i:02d}" for i in range(9)]
        result = []
        with open_snapshot_dataset(client, dataset) as stream:
            for batch in stream:
                result.extend(batch.column(0).to_pylist())
        assert sorted(result) == sorted(json.loads(rows)), result
    else:
        raise AssertionError("unexpected qualification mode")
print("Original paged multi-source media mode=" + mode)
