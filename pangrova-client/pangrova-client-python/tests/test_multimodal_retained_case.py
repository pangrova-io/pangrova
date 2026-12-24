"""Contract regression for the retained industry-case example, not a cloud qualification."""
from base64 import b64encode
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_media_declaration import build_media_declaration
from pangrova.files import FileSpace

_examples = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_examples))
try:
    import multimodal_corpus as corpus
    import multimodal_retained_case as driver
finally:
    sys.path.remove(str(_examples))


class RetainedCaseTest(TestCase):
    table = "lake.media.case_index"
    dataset = "lake.media.case_dataset"
    retention = 4_000_000_000_000
    root = "b" * 64
    manifest_digest = "c" * 64

    def setUp(self):
        self.scratch = TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        base = Path(self.scratch.name)
        self.report, self.declarations = base / "report.json", base / "declarations.json"
        self.space = FileSpace("stages", "lake", "media", "landing")
        self.originals = {f"sample-{i}": (b"z" * (65536 + 3) if i == 0 else bytes([i]) * i)
                          for i in range(9)}
        self.report_members = [{"path": f"case/{sample}", "providerVersion": f"v-{sample}",
                                "immutableVersionId": f"v-{sample}", "size": len(data), "etag": None,
                                "mimeType": "application/octet-stream", "sha256": sha256(data).hexdigest(),
                                "inspection": {}} for sample, data in self.originals.items()]
        self.members = [{"memberId": sample, "stageId": "58970be2-1392-412c-86a1-3d6d3d961a24",
                         "stageRevision": "2031-01-01T00:00:00Z", "profileName": "media",
                         "profileIncarnation": "9b4efa82-b028-4acc-872a-2f7a4ad35e8c", "profileRevision": 7,
                         "path": f"case/{sample}",
                         "object": {"provider": "S3", "scopeSha256": "a" * 64, "objectKey": "prefix/case/" + sample,
                                    "versionId": f"v-{sample}", "sizeBytes": len(data)},
                         "objectSha256": sha256(data).hexdigest(), "offset": 0, "length": len(data)}
                        for sample, data in self.originals.items()]
        self.write_report()
        self.write_declarations()
        self.expected, self.pages = self.prepare()
        self.manifest = SnapshotDatasetManifest("lake", "media", "case_dataset", 1, self.manifest_digest,
                                               "d"*64, tuple(driver._SCHEMA), self.retention,
                                               (DatasetSourceVersion(self.table, "ICEBERG", "42"),))

    def write_report(self):
        self.report.write_text(json.dumps({"qualification": corpus.CURRENT_FILE_QUALIFICATION,
                                         "stage": {"catalog": "lake", "schema": "media", "space": "landing"},
                                         "prefix": "case", "objects": self.report_members}))

    def write_declarations(self):
        self.declarations.write_text(json.dumps(self.members))

    def prepare(self, **kwargs):
        return driver.prepare_pages(self.report, self.space, "case", self.declarations, **kwargs)

    def test_binds_two_pages_and_strictly_rejects_missing_version_byte_budget_and_changed_extent(self):
        self.assertEqual([len(page["members"]) for page in self.pages], [8, 1])
        self.assertEqual(list(self.expected), list(self.originals))
        with self.assertRaisesRegex(ValueError, "media byte budget"):
            self.prepare(max_media_bytes=2)
        self.report_members[0]["immutableVersionId"] = None
        self.write_report()
        with self.assertRaisesRegex(ValueError, "immutable Stage version"):
            self.prepare()
        self.report_members[0]["immutableVersionId"] = self.report_members[0]["providerVersion"]
        self.write_report()
        self.members[0]["object"]["versionId"] = "latest"
        self.write_declarations()
        with self.assertRaisesRegex(ValueError, "immutable FILE observation"):
            self.prepare()
        self.members[0]["object"]["versionId"] = self.report_members[0]["providerVersion"]
        self.members[0]["length"] -= 1
        self.write_declarations()
        with self.assertRaisesRegex(ValueError, "immutable FILE observation"):
            self.prepare()

    def test_duplicate_or_missing_member_and_different_stage_fail_before_service_actions(self):
        self.members = self.members[:-1]
        self.write_declarations()
        with self.assertRaisesRegex(ValueError, "exactly once"):
            self.prepare()
        self.members.append(self.members[0])
        self.write_declarations()
        with self.assertRaisesRegex(ValueError, "exactly once"):
            self.prepare()

    def fixture(self, header, *, tamper=False, flight_missing=False, declared=0, verified=0):
        originals, manifest, expected = self.originals, self.manifest, self.expected
        root, manifest_digest = self.root, self.manifest_digest
        progress = self.fixture_progress
        state = {"puts": [], "updates": [], "windows": [], "sessions": [], "sql": [],
                 "declared": set(range(declared)), "verified": verified}

        class Client:
            def _request_json(self, method, path, **kwargs):
                request = kwargs.get("body")
                url = urlsplit(path)
                if method == "PUT" and "/external-media/declaration/" in url.path:
                    ordinal = int(url.path.rsplit("/", 1)[1])
                    state["puts"].append((ordinal, request))
                    state["declared"].add(ordinal)
                    return 200, header
                if method == "GET" and url.path.endswith("/external-media/declaration"):
                    count = state["verified"]
                    return progress(header, count, len(state["declared"]))
                if method == "GET" and url.path.endswith("/external-media"):
                    page = int(parse_qs(url.query)["page"][0])
                    selection = list(originals)[page*8:page*8+8]
                    return 200, {"manifestSha256": manifest_digest, "mediaRootSha256": root, "page": page,
                                 "nextPage": page+1 if page == 0 else None, "proofFormat": driver._PROOF_FORMAT,
                                 "memberCount": len(originals),
                                 "members": [{"memberId": k, "offset": 0, "length": len(originals[k]),
                                              "objectSha256": sha256(originals[k]).hexdigest()} for k in selection]}
                if method == "POST" and url.path.endswith("/external-media/window"):
                    name, offset, count = request["memberId"], request["offset"], request["length"]
                    self_data = originals[name][offset:offset + count]
                    if tamper and offset == 65536:
                        # Deliberate malicious/incorrect bytes with a self-consistent window receipt:
                        # only the original complete source digest detects this mutation.
                        self_data = b"x" * len(self_data)
                    state["windows"].append((name, offset, count))
                    return 200, {"manifestSha256": manifest_digest, "mediaRootSha256": root, "memberId": name,
                                 "offset": offset, "data": b64encode(self_data).decode("ascii"),
                                 "windowSha256": sha256(self_data).hexdigest()}
                raise AssertionError((method, path))

            def execute_update(self, sql, **kwargs):
                state["updates"].append(sql)
                state["verified"] += 1

        @contextmanager
        def factory():
            client = Client()
            state["sessions"].append(client)
            yield client

        def sql(client, statement, parameters=()):
            state["sql"].append(statement)
            if statement.startswith("SELECT"):
                return [dict(zip(driver._SCHEMA, row)) for row in expected.values()]
            return []

        @contextmanager
        def open_snapshot(client, selected):
            self.assertEqual(selected, manifest)
            rows = list(reversed([dict(zip(driver._SCHEMA, row)) for row in expected.values()]))
            if flight_missing:
                rows.pop()
            class Stream(list):
                terminal_status = SimpleNamespace(state="FINISHED")
            yield Stream([SimpleNamespace(num_rows=len(rows), to_pylist=lambda: rows)])

        return factory, state, sql, open_snapshot

    @staticmethod
    def fixture_progress(header, count, declared):
        return 200, {"header": header, "declaredPages": declared, "verifiedPages": count,
                     "state": "PUBLISHED" if count == 2 else "PUBLISHING" if count else "DEFINED",
                     "authorityGeneration": int(bool(count)), "authorityCheckedPages": count,
                     "qualityProofPages": 0, "qualityRequired": False, "qualityScannedMembers": 0,
                     "derivedAuthority": {"generation": 0, "inputPages": 0, "predecessorPages": 0,
                                          "inputCheckedPages": 0, "predecessorCheckedPages": 0}}

    def test_publication_and_independent_replay_use_original_paged_sdk_and_complete_byte_digests(self):
        with build_media_declaration(self.pages) as prepared:
            factory, state, sql, flight = self.fixture(prepared.header)
            args = (factory, self.table, "42", self.dataset, "1", self.retention, self.expected)
            with (patch.object(driver, "_sql", side_effect=sql), patch.object(driver, "verify_snapshot",
                  side_effect=lambda client, table, snap, expected: driver._read_expected_rows(
                      sql(client, f"SELECT * FROM {table} FOR VERSION AS OF {snap}"), expected)),
                  patch.object(driver, "get_snapshot_dataset_manifest", return_value=self.manifest),
                  patch.object(driver, "open_snapshot_dataset", side_effect=flight)):
                receipt = driver.publish_retained_case(*args, prepared)
                self.assertEqual(receipt["row_count"], 9)
                self.assertEqual(receipt["media_bytes"], sum(map(len, self.originals.values())))
                self.assertEqual([ordinal for ordinal, _ in state["puts"]], [0, 1])
                self.assertEqual(len(state["updates"]), 2)
                self.assertEqual(state["windows"][:2], [("sample-0", 0, 65536), ("sample-0", 65536, 3)])
                self.assertEqual(len(state["sessions"]), 4)
                self.assertEqual(driver.read_retained_case(*args, prepared.header, receipt), receipt)
                self.assertEqual(len(state["sessions"]), 7)
                self.assertEqual(len(state["updates"]), 2)
                # Recover a successful publication whose original response/receipt was lost.
                status = SimpleNamespace(read_strategy="SNAPSHOT", columns=tuple(driver._SCHEMA),
                                         source_versions=self.manifest.source_versions,
                                         retention_until_epoch_ms=self.retention, state="PUBLISHED")
                with patch.object(driver, "get_dataset_version_status", return_value=status):
                    self.assertEqual(driver.publish_retained_case(*args, prepared, resume=True), receipt)
                self.assertEqual(len(state["puts"]), 2)
                self.assertEqual(len(state["updates"]), 2)
                self.assertEqual(sum(sql.startswith("CREATE") for sql in state["sql"]), 1)
                with patch.object(driver, "get_dataset_version_status", return_value=SimpleNamespace(
                        **(vars(status) | {"retention_until_epoch_ms": self.retention + 1}))):
                    with self.assertRaisesRegex(ValueError, "different or terminal"):
                        driver.publish_retained_case(*args, prepared, resume=True)
                self.assertEqual(len(state["updates"]), 2)

    def test_resume_a_partial_original_declaration_or_verified_publication(self):
        with build_media_declaration(self.pages) as prepared:
            for prior_state, declared, verified, retries, advances in (
                    ("DEFINED", 1, 0, [0, 1], 2),
                    ("PUBLISHING", 2, 1, [], 1)):
                with self.subTest(state=prior_state):
                    factory, state, sql, flight = self.fixture(
                        prepared.header, declared=declared, verified=verified)
                    status = SimpleNamespace(read_strategy="SNAPSHOT", columns=tuple(driver._SCHEMA),
                                             source_versions=self.manifest.source_versions,
                                             retention_until_epoch_ms=self.retention, state=prior_state)
                    args = (factory, self.table, "42", self.dataset, "1", self.retention, self.expected)
                    with (patch.object(driver, "_sql", side_effect=sql),
                          patch.object(driver, "verify_snapshot"),
                          patch.object(driver, "get_dataset_version_status", return_value=status),
                          patch.object(driver, "get_snapshot_dataset_manifest", return_value=self.manifest),
                          patch.object(driver, "open_snapshot_dataset", side_effect=flight)):
                        receipt = driver.publish_retained_case(*args, prepared, resume=True)
                        self.assertEqual(receipt["declaration_root_sha256"], prepared.header["rootSha256"])
                        self.assertEqual(receipt["media_bytes"], sum(map(len, self.originals.values())))
                        self.assertEqual(receipt["row_count"], len(self.originals))
                    self.assertEqual([ordinal for ordinal, _ in state["puts"]], retries)
                    self.assertEqual(len(state["updates"]), advances)
                    self.assertEqual(state["declared"], {0, 1})
                    self.assertEqual(state["verified"], 2)
                    self.assertEqual(state["sql"], [])  # No mutation through a new SQL CREATE.
                    self.assertEqual({name for name, _, _ in state["windows"]}, set(self.originals))

    def test_original_digest_rejects_self_consistent_wrong_window_and_flight_omissions(self):
        with build_media_declaration(self.pages) as prepared:
            for tamper, missing in ((True, False), (False, True)):
                factory, state, sql, flight = self.fixture(prepared.header, tamper=tamper, flight_missing=missing)
                with (patch.object(driver, "verify_snapshot"),
                      patch.object(driver, "get_snapshot_dataset_manifest", return_value=self.manifest),
                      patch.object(driver, "open_snapshot_dataset", side_effect=flight)):
                    with self.assertRaises(ValueError):
                        driver.read_retained_case(factory, self.table, "42", self.dataset, "1", self.retention,
                                                  self.expected, prepared.header)
                    if missing:
                        self.assertEqual(state["windows"], [])
