"""Installed SDK witness for original retained Stage bytes and ordinary protected snapshot Flight."""
import json
import os
import sys
from hashlib import sha256
from pangrova import Client
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import (
    discover_external_media, iter_external_media_selections, read_external_media_window, read_external_media_windows,
    ExternalMediaWindowRequest, ExternalMediaManifest, ExternalMediaMember,
)
from pangrova.dataset_media_declaration import append_media_declaration, build_media_declaration, publish_paged_media
from pangrova.errors import RequestError

mode, raw_digest, raw_root, derived_digest, derived_root = sys.argv[1:]
paged = mode.startswith("paged_")
operation = mode.removeprefix("paged_")
with Client(os.environ["PANGROVA_URL"], allow_insecure=True,
            username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
            flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
            flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
            flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"]) as client:
    if mode in ("paged_publish", "multi_paged_publish", "recursive_paged_publish", "supersedes_paged_publish", "singleton_paged_publish", "audit_chain_paged_publish",
                "singleton_audit_paged_publish", "singleton_recursive_paged_publish"):
        published_name = {"paged_publish": "raw_media", "multi_paged_publish": "paged_derived_multi_media",
                          "recursive_paged_publish": "paged_recursive_media",
                          "supersedes_paged_publish": "paged_derived_multi_media",
                          "singleton_paged_publish": "paged_singleton_derived_media",
                          "audit_chain_paged_publish": "paged_derived_multi_media",
                          "singleton_audit_paged_publish": "paged_singleton_derived_media",
                          "singleton_recursive_paged_publish": "paged_recursive_singleton_media"}[mode]
        version = 3 if mode.startswith("audit_chain_") else (2 if mode.startswith(("supersedes_", "singleton_audit_")) else 1)
        header = json.loads(raw_digest)
        declarations = json.loads(raw_root)
        with build_media_declaration(declarations) as original:
            assert original.header == header
            for ordinal, declaration, siblings in original.pages():
                assert append_media_declaration(client, "spec_catalog", "default", published_name, version,
                                                header, ordinal, declaration, siblings) == header
        progress = publish_paged_media(client, "spec_catalog", "default", published_name, version, header)
        assert progress["state"] == "PUBLISHED"
        assert progress["verifiedPages"] == 2 and progress["authorityCheckedPages"] == 2
        print("Stage derived SQL/Flight and media mode=" + mode)
        sys.exit(0)

    if mode in ("multi_paged_read", "multi_paged_deny", "recursive_paged_read", "recursive_paged_deny",
                "supersedes_paged_read", "supersedes_paged_deny", "singleton_paged_read", "singleton_paged_deny",
                "audit_chain_paged_read", "audit_chain_paged_deny", "singleton_audit_paged_read", "singleton_audit_paged_deny",
                "singleton_recursive_paged_read", "singleton_recursive_paged_deny"):
        from pangrova.dataset import DatasetSourceVersion
        recursive = mode.startswith("recursive_")
        supersedes = mode.startswith("supersedes_")
        singleton = mode.startswith("singleton_")
        audit_chain = mode.startswith("audit_chain_")
        singleton_audit = mode.startswith("singleton_audit_")
        singleton_recursive = mode.startswith("singleton_recursive_")
        name = ("paged_recursive_singleton_media" if singleton_recursive else
                ("paged_singleton_derived_media" if singleton else
                 ("paged_recursive_media" if recursive else "paged_derived_multi_media")))
        member_prefix = ("singleton_recursive" if singleton_recursive else
                         ("singleton_audit" if singleton_audit else
                          ("singleton" if singleton else ("audit_chain" if audit_chain else
                           ("recursive" if recursive else ("supersedes" if supersedes else "derived"))))))
        table = member_prefix + "_labels"
        version = 3 if audit_chain else (2 if supersedes or singleton_audit else 1)
        dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", name, version)
        assert dataset.manifest_sha256 == derived_digest
        assert dataset.source_versions == (DatasetSourceVersion(
            "spec_catalog.default." + table, "ICEBERG", raw_digest),)
        expected_ids = [f"{member_prefix}-{i:02d}" for i in range(9)]
        if mode.endswith("_deny"):
            expected = ("transformed-" + expected_ids[0]).encode()
            stale = ExternalMediaManifest(dataset, derived_root, (
                ExternalMediaMember(expected_ids[0], 0, len(expected), sha256(expected).hexdigest()),
            ), "dataset-proof-external-s3-v2", 9)
            for action in (
                lambda: discover_external_media(client, dataset),
                lambda: read_external_media_window(client, stale, expected_ids[0], offset=0, length=1),
                lambda: open_snapshot_dataset(client, dataset),
            ):
                try:
                    action()
                except RequestError as denied:
                    assert denied.status == 403
                else:
                    raise AssertionError("withdrawn paged-derived access succeeded")
        else:
            seen = []
            for page in iter_external_media_selections(client, dataset):
                assert page.media_root_sha256 == derived_root and page.member_count == 9
                for member in page.members:
                    assert member.source_id is None
                    expected = ("transformed-" + member.member_id).encode()
                    assert read_external_media_window(client, page, member.member_id,
                                                      offset=member.offset, length=member.length) == expected
                    seen.append(member.member_id)
            assert seen == expected_ids
            rows = []
            with open_snapshot_dataset(client, dataset) as stream:
                for batch in stream:
                    rows.extend(batch.column(0).to_pylist())
            expected_row = {"singleton_recursive": 57, "singleton_audit": 56, "singleton": 55, "audit_chain": 45,
                            "recursive": 43, "supersedes": 44, "derived": 42}[member_prefix]
            assert rows == [expected_row], rows
        print("Stage derived SQL/Flight and media mode=" + mode)
        sys.exit(0)

    for name, digest, root, expected in (
        ("raw_media", raw_digest, raw_root, b"raw-labels"),
        ("derived_media", derived_digest, derived_root, b"corrected-labels"),
    ):
        if (operation == "deny" and name != "derived_media") or (operation == "raw" and name != "raw_media"):
            continue
        dataset = get_snapshot_dataset_manifest(client, "spec_catalog", "default", name, 1)
        assert dataset.manifest_sha256 == digest
        if operation == "deny" and name == "derived_media":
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
        if paged and name == "raw_media":
            seen = []
            assert len(dataset.source_versions) == 1
            for page in iter_external_media_selections(client, dataset):
                assert page.media_root_sha256 == root and page.member_count == 9
                for member in page.members:
                    assert member.source_id is None
                    value = expected if member.member_id == "raw" else ("original-" + member.member_id).encode()
                    assert read_external_media_window(client, page, member.member_id,
                                                      offset=member.offset, length=member.length) == value
                    assert read_external_media_windows(client, page, member.member_id, (
                        ExternalMediaWindowRequest("tail", member.offset + 4, member.length - 4),
                        ExternalMediaWindowRequest("head", member.offset, 4),
                    )) == (value[4:], value[:4])
                    seen.append(member.member_id)
            assert seen == [f"clip-{i:02d}" for i in range(8)] + ["raw"]
        else:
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
