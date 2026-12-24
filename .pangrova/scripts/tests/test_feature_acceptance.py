import importlib.util
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET


SCRIPT = Path(__file__).resolve().parents[1] / "record-feature-acceptance.py"
spec = importlib.util.spec_from_file_location("feature_acceptance", SCRIPT)
capture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(capture)


class FeatureAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.manifest = self.root / "runtime.sha256"
        self.manifest.write_text("0" * 64 + "  lib/iceberg-core-1.10.1.jar\n")
        self.native = self.root / "libpangrova_native.so"
        self.native.write_bytes(b"library")
        self.manifest_sha, self.native_sha = map(capture.digest, [self.manifest, self.native])
        _, _, self.suite, self.method, _ = capture.FEATURES[0]
        self.name = capture.PACKAGE + self.suite
        self.path = self.root / f"TEST-{self.name}.xml"
        self.args = SimpleNamespace(origin="local", reports=self.root, manifest=self.manifest,
                                    native_library=self.native, provenance=None, linked_artifact=None,
                                    image_phase=None)
        self.roles = sorted(capture.ROLES)

    def write(self, outcome=None, roles=None, attempt="41-1-image-reactor", runtime=None, duration="1.25"):
        root = ET.Element("testsuite", name=self.name, tests="1", failures=str(int(outcome == "failure")),
                          errors="0", skipped=str(int(outcome == "skipped")))
        props = ET.SubElement(root, "properties")
        ET.SubElement(props, "property", name="pangrova.acceptance.run", value=attempt)
        case = ET.SubElement(root, "testcase", classname=self.name, name=self.method, time=duration)
        if outcome:
            ET.SubElement(case, outcome)
        lines = ["raw-environment-marker"]
        for pid, role in enumerate(self.roles if roles is None else roles, 1):
            lines.append("12:00:00.012 [main] INFO  o.p.t.i.e.s.IndependentLocalProcesses -- "
                         f"event=local_process_spawn role={role} pid={pid} manifest=/private/stage "
                         f"manifestSha256={runtime or self.manifest_sha} nativeSha256={self.native_sha}")
        ET.SubElement(case, "system-out").text = "\n".join(lines)
        ET.ElementTree(root).write(self.path)

    def historical(self, source=None, include_upgrade=True, reuse_current=False):
        """Independent recorder fixture only; actual role logs must be emitted by the real prior process."""
        root = ET.parse(self.path)
        case = root.getroot().find("testcase")
        output = case.find("system-out")
        source = source or capture.HISTORICAL_BLOB_SOURCE
        manifest, native = "a" * 64, "b" * 64
        lines = [output.text]
        for pid, role in enumerate(self.roles, 1 if reuse_current else 100):
            lines.append("12:00:00.012 [main] INFO  o.p.t.i.e.s.IndependentLocalProcesses -- "
                         f"event=historical_process_spawn sourceCommit={source} role={role} pid={pid} "
                         f"manifest=/prior/stage manifestSha256={manifest} nativeSha256={native}")
        if include_upgrade:
            lines.append("12:00:00.013 [main] INFO  o.p.t.i.e.s.IndependentLocalProcesses -- "
                         f"event=historical_blob_runtime_upgraded sourceCommit={source} "
                         f"priorManifestSha256={manifest} priorNativeSha256={native} "
                         f"currentManifestSha256={self.manifest_sha} currentNativeSha256={self.native_sha}")
        output.text = "\n".join(lines)
        root.write(self.path)

    def row(self):
        return capture.matrix(self.args)["features"][0]

    def test_local_observations_and_omissions(self):
        self.assertEqual(self.row()["status"], "not-run")
        self.write()
        result = capture.matrix(self.args)
        self.assertEqual(result["features"][0]["status"], "observed-local")
        self.assertEqual(result["features"][-1]["status"], "no-mapped-client-test")
        self.assertEqual(result["methods"][0]["testOutcome"], "passed")
        self.assertNotIn("raw-environment-marker", json.dumps(result))
        self.assertNotIn("/private/stage", json.dumps(result))
        self.write(roles=self.roles[:-1])
        self.assertEqual(self.row()["status"], "unverified-topology")
        self.write(outcome="skipped", roles=[])
        self.assertEqual(self.row()["status"], "skipped")
        self.write(outcome="failure", roles=[])
        self.assertEqual(self.row()["status"], "failed-before-topology")
        self.write(outcome="failure", runtime="2" * 64)
        self.assertEqual(self.row()["status"], "different-runtime")

    def test_extent_first_conversion_requires_its_own_two_worker_case(self):
        feature = "Lance managed Blob extent migration on S3"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "managedBlobSqlPreservesNullAndEmptyAcrossAppend"
        self.write()
        self.assertEqual(status(), "not-run")
        self.method = method
        self.write(roles=self.roles[:-1])
        self.assertEqual(status(), "unverified-topology")
        self.write(outcome="failure")
        self.assertEqual(status(), "failed")
        self.write()
        self.assertEqual(status(), "unverified-assertion")
        self.historical(include_upgrade=False)
        self.assertEqual(status(), "unverified-assertion")
        self.write()
        self.historical(source="f" * 40)
        self.assertEqual(status(), "unverified-assertion")
        self.write()
        self.historical(reuse_current=True)
        self.assertEqual(status(), "unverified-assertion")
        self.write()
        self.historical()
        self.assertEqual(status(), "observed-local")

    def test_direct_extent_create_requires_its_own_two_worker_case(self):
        feature = "Lance managed Blob direct typed CREATE and successor on S3"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "ordinaryBlobExtentMigrationPreservesExactVersionAndHistoricalRows"
        self.write()
        self.assertEqual(status(), "not-run")
        self.method = method
        self.write(roles=self.roles[:-1])
        self.assertEqual(status(), "unverified-topology")
        self.write(outcome="failure")
        self.assertEqual(status(), "failed")
        self.write()
        self.assertEqual(status(), "observed-local")

    def test_extent_successor_requires_its_own_two_worker_case(self):
        feature = "Lance managed Blob extent successive append beyond dense capacity on S3"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "ordinaryBlobExtentMigrationPreservesExactVersionAndHistoricalRows"
        self.write()
        self.assertEqual(status(), "not-run")
        self.method = method
        self.write(roles=self.roles[:-1])
        self.assertEqual(status(), "unverified-topology")
        self.write(outcome="failure")
        self.assertEqual(status(), "failed")
        self.write()
        self.assertEqual(status(), "observed-local")

    def test_typed_extent_dataset_requires_its_own_two_worker_case(self):
        feature = "Retained typed Lance Blob Dataset REST and Native Flight on S3"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "ordinaryBlobExtentMigrationPreservesExactVersionAndHistoricalRows"
        self.write()
        self.assertEqual(status(), "not-run")
        self.method = method
        self.write(roles=self.roles[:-1])
        self.assertEqual(status(), "unverified-topology")
        self.write(outcome="failure")
        self.assertEqual(status(), "failed")
        self.write()
        self.assertEqual(status(), "observed-local")

    def test_oss_extent_requires_its_own_two_worker_case(self):
        feature = "Lance managed Blob extent migration and successor on OSS"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "privateOriginalOssAppendActualNativeProducerObserverAndRetainedHistory"
        self.write()
        self.assertEqual(status(), "not-run")
        self.method = method
        self.write(roles=self.roles[:-1])
        self.assertEqual(status(), "unverified-topology")
        self.write(outcome="failure")
        self.assertEqual(status(), "failed")
        self.write()
        self.assertEqual(status(), "unverified-assertion")
        self.historical()
        self.assertEqual(status(), "observed-local")

    def test_stored_vector_shuffle_requires_its_exact_public_case(self):
        feature = "Retained stored VECTOR typed HASH materialization on S3"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + "IndependentMixedPhysicalDatasetE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "threeFormatGroupedMaterializationUsesRetainedShuffleProducers"
        self.write()
        self.assertEqual(status(), "not-run")
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = method
        self.write(roles=self.roles[:-1])
        self.assertEqual(status(), "unverified-topology")
        self.write(outcome="failure")
        self.assertEqual(status(), "failed")
        self.write()
        self.assertEqual(status(), "observed-local")

    def test_ann_evidence_requires_exact_case_and_its_independent_runtime_topology(self):
        rows = [row for row in capture.FEATURES if (row[2], row[3]) in capture.ANN_METHODS]
        self.assertEqual(len(rows), 5)
        for feature, _, suite, method, _ in rows:
            self.name = capture.ANN_PACKAGE + suite
            self.path = self.root / f"TEST-{self.name}.xml"
            def status():
                return next(row["status"] for row in capture.matrix(self.args)["features"]
                            if row["feature"] == feature)
            self.method = method
            self.write(roles=sorted(capture.ANN_ROLES))
            self.assertEqual(status(), "observed-local")
            self.write(roles=["coordinator", "cli"])
            self.assertEqual(status(), "unverified-topology")
            self.write(roles=sorted(capture.ANN_ROLES), runtime="2" * 64)
            self.assertEqual(status(), "different-runtime")
            self.write(roles=sorted(capture.ANN_ROLES), outcome="failure")
            self.assertEqual(status(), "failed")
            self.method = "differentMethod"
            self.write(roles=sorted(capture.ANN_ROLES))
            self.assertEqual(status(), "not-run")
            self.path.unlink()

    def test_typed_singleton_requires_its_own_exact_independent_worker(self):
        feature = "Typed materialized Dataset on S3"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = method

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"] if row["feature"] == feature)

        self.write(roles=["coordinator", "cli"])
        self.assertEqual(status(), "unverified-topology")
        self.write(roles=sorted(capture.ANN_ROLES))
        self.assertEqual(status(), "observed-local")
        self.write(roles=sorted(capture.ANN_ROLES), outcome="failure")
        self.assertEqual(status(), "failed")
        self.method = "anotherTypedCase"
        self.write(roles=sorted(capture.ANN_ROLES))
        self.assertEqual(status(), "not-run")

    def test_independent_target_typed_role_has_distinct_result(self):
        feature = "Typed Dataset on independent S3 destination"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = method
        status = lambda: {row["feature"]: row["status"] for row in capture.matrix(self.args)["features"]}
        self.write(roles=["coordinator", "cli"])
        self.assertEqual(status()[feature], "unverified-topology")
        self.write(roles=sorted(capture.ANN_ROLES))
        self.assertEqual(status()[feature], "observed-local")
        self.assertEqual(status()["Typed materialized Dataset on S3"], "not-run")
        oss = "Typed Dataset on independent OSS destination"
        self.assertEqual(status()[oss], "not-run")
        self.write(roles=sorted(capture.ANN_ROLES), outcome="failure")
        self.assertEqual(status()[feature], "failed")
        self.method = next(row[3] for row in capture.FEATURES if row[0] == oss)
        self.write(roles=["coordinator", "cli"])
        self.assertEqual(status()[oss], "unverified-topology")
        self.write(roles=sorted(capture.ANN_ROLES))
        self.assertEqual(status()[oss], "observed-local")
        self.assertEqual(status()[feature], "not-run")

    def test_managed_oss_generated_source_requires_its_own_linked_case(self):
        feature = "Typed Dataset from generated Iceberg OSS source to independent S3 destination"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = method

        def status():
            return {row["feature"]: row["status"] for row in capture.matrix(self.args)["features"]}

        self.write(roles=sorted(capture.ANN_ROLES))
        self.assertEqual(status()[feature], "unverified-topology")
        self.write(roles=sorted(capture.ROLES))
        self.assertEqual(status()[feature], "observed-local")
        self.assertEqual(status()["Typed Dataset on independent OSS destination"], "not-run")
        self.write(roles=sorted(capture.ROLES), outcome="failure")
        self.assertEqual(status()[feature], "failed")
        self.method = "signedCreateAndAppendsRetainOriginalOssGenerations"
        self.write(roles=sorted(capture.ROLES))
        self.assertEqual(status()[feature], "not-run")

    def test_private_typed_oss_input_never_substitutes_for_public_typed_s3(self):
        private = "Private typed S3 Dataset with OSS generated input"
        public = "Typed materialized Dataset on S3"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == private)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = method

        def statuses():
            return {row["feature"]: row["status"] for row in capture.matrix(self.args)["features"]}

        self.write(roles=["coordinator", "cli"])
        self.assertEqual(statuses()[private], "unverified-topology")
        self.write(roles=sorted(capture.ANN_ROLES))
        self.assertEqual(statuses()[private], "observed-local")
        self.assertEqual(statuses()[public], "not-run")
        self.write(roles=sorted(capture.ANN_ROLES), outcome="failure")
        self.assertEqual(statuses()[private], "failed")
        self.assertEqual(statuses()[public], "not-run")

    def test_qualified_oss_features_require_their_own_exact_client_case(self):
        for feature in ("Registered Iceberg on OSS", "Registered Paimon on OSS",
                        "Managed Iceberg scalar SQL on OSS", "Managed Paimon scalar SQL on OSS",
                        "Lance original BTree publication on OSS"):
            _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
            self.name = capture.PACKAGE + suite
            self.path = self.root / f"TEST-{self.name}.xml"

            def status():
                return next(row["status"] for row in capture.matrix(self.args)["features"]
                            if row["feature"] == feature)

            self.method = "differentReadCase"
            self.write()
            self.assertEqual(status(), "not-run")
            self.method = method
            self.write(outcome="skipped")
            self.assertEqual(status(), "skipped")
            self.write(outcome="failure")
            self.assertEqual(status(), "failed")
            self.write()
            self.assertEqual(status(), "observed-local")

    def test_four_mixed_dataset_methods_have_independent_evidence(self):
        self.suite = "IndependentMixedPhysicalDatasetE2ETest"
        self.name = capture.PACKAGE + self.suite
        self.path = self.root / f"TEST-{self.name}.xml"
        expected = {
            "Iceberg and Lance on S3": "exactIcebergAndLanceMembersReopenAcrossIndependentNativeProcesses",
            "Paimon on S3": "exactPaimonAppendAndLanceMembersReopenAcrossIndependentNativeProcesses",
            "Three-format snapshot Dataset on S3": "threeFormatSnapshotRetainsEqualValuesFromSeparateCatalogs",
            "Three-format materialized Dataset on S3": "threeFormatMaterializationRetainsTheOriginalSelections",
        }

        def statuses():
            return {row["feature"]: row["status"] for row in capture.matrix(self.args)["features"]
                    if row["feature"] in expected}

        self.assertEqual(statuses(), dict.fromkeys(expected, "not-run"))
        for feature, method in expected.items():
            with self.subTest(feature=feature):
                self.method = method
                self.write()
                wanted = dict.fromkeys(expected, "not-run")
                wanted[feature] = "observed-local"
                self.assertEqual(statuses(), wanted)
                self.write(outcome="skipped")
                wanted[feature] = "skipped"
                self.assertEqual(statuses(), wanted)

        # Same report must preserve every selected method, including a red case.
        combined = ET.Element("testsuite", name=self.name, tests="4", failures="1", errors="0", skipped="0")
        for index, method in enumerate(expected.values()):
            self.method = method
            self.write(outcome="failure" if index == 3 else None)
            combined.append(ET.parse(self.path).getroot().find("testcase"))
        ET.ElementTree(combined).write(self.path)
        wanted = dict.fromkeys(expected, "observed-local")
        wanted["Three-format materialized Dataset on S3"] = "failed"
        self.assertEqual(statuses(), wanted)

    def test_installed_owner_branch_evidence_requires_exact_case_marker_and_phase(self):
        self.name = capture.PACKAGE + "IndependentMixedPhysicalDatasetE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"
        cases = (
            ("Ordinary paged multi-source derived Dataset on S3",
             "threeFormatSnapshotRetainsEqualValuesFromSeparateCatalogs",
             "IndependentMultiSourceMediaAssertion",
             "event=ordinary_paged_derived_installed_verified sourceCount=3 targetCount=1 pageCount=2",
             "threeFormatDerivedInstalled"),
            ("Three-format grouped materialized Dataset through installed SDK on S3",
             "threeFormatGroupedMaterializationUsesRetainedShuffleProducers",
             "IndependentMixedPhysicalDatasetE2ETest",
             "event=three_format_grouped_materialized_installed_verified",
             "groupedMaterializedInstalled"),
        )
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        image = "sha256:" + "3" * 64
        self.args.origin = "image"
        self.args.image_phase = "owner"
        self.args.provenance = self.root / "image.properties"
        self.args.provenance.write_text(
            f"image.id={image}\nsource.commit={head}\nclassifier=linux-x86_64\n"
            f"bundle.sha256={'4' * 64}\nmanifest.sha256={self.manifest_sha}\nnative.sha256={self.native_sha}\n")

        def rows(*markers, outcome=None, phase="owner", attempt=None):
            self.args.image_phase = phase
            self.write(outcome=outcome, attempt=attempt or f"41-1-image-{phase}")
            tree = ET.parse(self.path)
            output = tree.getroot().find("testcase/system-out")
            output.text += "\n" + "\n".join(markers)
            tree.write(self.path)
            return {row["feature"]: row for row in capture.matrix(self.args)["features"]}

        with patch.dict(os.environ, GITHUB_RUN_ID="41", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA=head,
                        GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="example/project",
                        PANGROVA_E2E_IMAGE_ID=image):
            for feature, method, logger, event, field in cases:
                with self.subTest(feature=feature):
                    self.method = method
                    marker = f"12:00:00.012 [main] INFO  o.p.t.i.e.s.{logger} -- {event}"
                    good = rows(marker)
                    self.assertEqual(good[feature]["status"], "passed-image")
                    self.assertIs(good[feature][field], True)
                    generic = good["Three-format snapshot Dataset on S3"]
                    if method == cases[0][1]:
                        self.assertEqual(generic["status"], "passed-image")
                        self.assertNotIn(field, generic)
                        self.assertNotIn("derivation", generic["assertion"])
                    for markers, phase, expected in (
                            ((), "owner", "unverified-assertion"),
                            ((marker, marker), "owner", "unverified-assertion"),
                            ((marker + " unexpected",), "owner", "unverified-assertion"),
                            ((marker, marker + " unexpected"), "owner", "unverified-assertion"),
                            ((marker,), "reactor", "unverified-assertion")):
                        observation = rows(*markers, phase=phase)[feature]
                        self.assertEqual(observation["status"], expected)
                        self.assertNotIn(field, observation)
                    self.assertEqual(rows(marker, outcome="failure")[feature]["status"], "failed")
                    self.assertEqual(rows(marker, outcome="skipped")[feature]["status"], "skipped")
                    self.assertEqual(rows(marker, attempt="41-1-image-reactor")[feature]["status"], "unverified-run")
                    self.method = "anotherMethod"
                    self.assertEqual(rows(marker)[feature]["status"], "not-run")
                    self.method = method

    def test_s3_tensor_cases_require_each_actual_original_method_and_roles(self):
        names = ("Iceberg retained Tensor Dataset on S3", "Paimon APPEND retained Tensor Dataset on S3",
                 "Lance retained Tensor Dataset on S3")
        rows = [next(row for row in capture.FEATURES if row[0] == name) for name in names]
        self.name = capture.PACKAGE + "IndependentDatasetSnapshotE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"
        self.assertTrue(all(row[2] == "IndependentDatasetSnapshotE2ETest" for row in rows))

        def statuses():
            return [next(row["status"] for row in capture.matrix(self.args)["features"]
                         if row["feature"] == name) for name in names]

        for index, row in enumerate(rows):
            self.method = row[3]
            self.write()
            expected = ["not-run"] * 3
            expected[index] = "observed-local"
            self.assertEqual(statuses(), expected)
            self.write(outcome="failure")
            expected[index] = "failed"
            self.assertEqual(statuses(), expected)
            self.write(outcome="skipped")
            expected[index] = "skipped"
            self.assertEqual(statuses(), expected)
            self.write(roles=["coordinator", "local-worker-1", "cli"])
            expected[index] = "unverified-topology"
            self.assertEqual(statuses(), expected)
            self.write(runtime="2" * 64)
            expected[index] = "different-runtime"
            self.assertEqual(statuses(), expected)
        self.method = "icebergRetainedTensorValuesReachTheInstalledPythonWheel"
        self.write()
        self.assertEqual(statuses(), ["not-run"] * 3)

    def test_oss_tensor_cases_cannot_inherit_other_format_or_source_evidence(self):
        names = ("Iceberg retained Tensor Dataset on OSS", "Paimon APPEND retained Tensor Dataset on OSS")
        rows = [next(row for row in capture.FEATURES if row[0] == name) for name in names]
        self.name = capture.PACKAGE + rows[0][2]
        self.path = self.root / f"TEST-{self.name}.xml"
        self.assertEqual(rows[0][2], rows[1][2])

        def statuses():
            return [next(row["status"] for row in capture.matrix(self.args)["features"]
                         if row["feature"] == name) for name in names]

        self.method = rows[0][3]
        self.write()
        self.assertEqual(statuses(), ["observed-local", "not-run"])
        self.method = rows[1][3]
        self.write(outcome="failure")
        self.assertEqual(statuses(), ["not-run", "failed"])
        self.write()
        self.assertEqual(statuses(), ["not-run", "observed-local"])

    def test_exact_stage_replay_has_its_own_evidence_row(self):
        feature = "Exact Stage FILE publication and replay"
        self.suite = "IndependentStageStoragePilotE2ETest"
        self.name = capture.PACKAGE + self.suite
        self.path = self.root / f"TEST-{self.name}.xml"
        replay_method = "originalPrivateNativeWorkerPublishesAndReplaysTheSameFileSnapshot"

        def replay_status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "jdbcImportsAnExactWorkerVersionAndVerifiesTheManagedObject"
        self.write()
        self.assertEqual(replay_status(), "not-run")
        self.method = replay_method + "(Path)"
        self.write(outcome="skipped")
        self.assertEqual(replay_status(), "skipped")
        self.write()
        self.assertEqual(replay_status(), "observed-local")

    def test_typed_stage_file_requires_its_own_two_worker_case(self):
        feature = "Exact retained Stage FILE append to accepted typed Lance extent"
        _, _, suite, method, _ = next(row for row in capture.FEATURES if row[0] == feature)
        self.name = capture.PACKAGE + suite
        self.path = self.root / f"TEST-{self.name}.xml"

        def status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == feature)

        self.method = "originalPrivateNativeWorkerPublishesAndReplaysTheSameFileSnapshot"
        self.write()
        self.assertEqual(status(), "not-run")
        self.method = method
        self.write(roles=self.roles[:-1])
        self.assertEqual(status(), "unverified-topology")
        self.write(outcome="failure")
        self.assertEqual(status(), "failed")
        self.write()
        self.assertEqual(status(), "observed-local")

    def test_remote_original_result_requires_its_own_native_case(self):
        self.name = capture.PACKAGE + "OriginalRemoteResultRecoveryE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"

        def replay():
            return next(row for row in capture.matrix(self.args)["features"]
                        if row["feature"] == "Remote SQL original result recovery")

        self.method = "ordinaryRemoteQueryCompleted"
        self.write()
        self.assertEqual(replay()["status"], "not-run")
        self.method = "sameAuthenticatedRetryRunsOnlyTheUntouchedNativeResultAfterCoordinatorExit"
        self.write(outcome="skipped")
        self.assertEqual(replay()["status"], "skipped")
        self.write()
        self.assertEqual(replay()["status"], "observed-local")
        self.assertIn("fixture-signed", replay()["storage"])

    def test_adaptive_join_result_cannot_inherit_a_simple_recovery_pass(self):
        self.name = capture.PACKAGE + "OriginalRemoteResultRecoveryE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"

        def adaptive_status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == "Remote SQL recovery after an issued adaptive join")

        self.method = "sameAuthenticatedRetryRunsOnlyTheUntouchedNativeResultAfterCoordinatorExit"
        self.write()
        self.assertEqual(adaptive_status(), "not-run")
        self.method = "sameAuthenticatedRetryKeepsAlreadyIssuedAdaptiveJoinTasks"
        self.write(outcome="skipped")
        self.assertEqual(adaptive_status(), "skipped")
        self.write()
        self.assertEqual(adaptive_status(), "observed-local")

    def test_untouched_adaptive_compute_requires_its_own_native_case(self):
        self.name = capture.PACKAGE + "OriginalRemoteResultRecoveryE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"

        def compute_status():
            return next(row["status"] for row in capture.matrix(self.args)["features"]
                        if row["feature"] == "Remote SQL recovery of untouched adaptive compute")

        self.method = "sameAuthenticatedRetryKeepsAlreadyIssuedAdaptiveJoinTasks"
        self.write()
        self.assertEqual(compute_status(), "not-run")
        self.method = "sameAuthenticatedRetryStartsOnlyTheUntouchedAdaptiveComputeAndResult"
        self.write(outcome="skipped")
        self.assertEqual(compute_status(), "skipped")
        self.write()
        self.assertEqual(compute_status(), "observed-local")

    def test_each_temporal_v2_qualification_requires_its_own_native_case_and_runtime(self):
        expected = {
            "Temporal V2 original two-worker completion and hot group": (
                "RemoteShuffleSqlCoalescingE2ETest",
                "temporalV2RequiresEveryOriginalMatchProducerAndSupportsAHotGroupBeyondV1"),
            "Temporal V2 time halo splits one hot group": (
                "RemoteShuffleSqlCoalescingE2ETest",
                "temporalV2TimeHaloSplitsOneHotGroupWithoutDuplicatingOrMissingReferences"),
            "Temporal V2 incomplete publication failure": (
                "RemoteShuffleSqlCoalescingE2ETest",
                "temporalV2CoordinatorLossCannotPublishAnUncommittedMatchCohort"),
            "Temporal V2 untouched compute recovery": (
                "OriginalRemoteResultRecoveryE2ETest",
                "sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2BucketsUnderSuccessorFence"),
            "Temporal V2 untouched time-halo compute recovery": (
                "OriginalRemoteResultRecoveryE2ETest",
                "sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2HaloUnderSuccessorFence"),
        }
        mapped = {feature: (suite, method) for feature, _, suite, method, _ in capture.FEATURES
                  if feature in expected}
        self.assertEqual(mapped, expected)

        def statuses():
            return {row["feature"]: row["status"] for row in capture.matrix(self.args)["features"]
                    if row["feature"] in expected}

        for feature, (suite, method) in expected.items():
            with self.subTest(feature=feature):
                self.name = capture.PACKAGE + suite
                self.path = self.root / f"TEST-{self.name}.xml"
                self.method = method
                self.write()
                self.assertEqual(statuses(), {name: "observed-local" if name == feature else "not-run"
                                              for name in expected})
                self.write(outcome="skipped")
                self.assertEqual(statuses()[feature], "skipped")
                self.write(roles=["coordinator", "local-worker-1", "cli"])
                self.assertEqual(statuses()[feature], "unverified-topology")
                self.write(runtime="f" * 64)
                self.assertEqual(statuses()[feature], "different-runtime")
                self.path.unlink()

    def test_lance_btree_publication_requires_its_own_native_case(self):
        self.name = capture.PACKAGE + "IndependentLancePartitionDatasetE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"

        def publication():
            return next(row for row in capture.matrix(self.args)["features"]
                        if row["feature"] == "Lance BTree publication and SQL")

        self.method = "formatBtreeSurvivesIndependentNativeCompactionAndServesSql(Path)"
        self.write()
        self.assertEqual(publication()["status"], "not-run")
        self.method = "formatBtreePublishesOnlyAfterIndependentWorkerObservation(Path)"
        for outcome, status in (("skipped", "skipped"), ("failure", "failed")):
            self.write(outcome=outcome)
            self.assertEqual(publication()["status"], status)
        self.write()
        self.assertEqual(publication()["status"], "observed-local")
        self.assertIn("fixture-signed", publication()["storage"])

    def test_lance_btree_compact_requires_its_own_native_case(self):
        self.name = capture.PACKAGE + "IndependentLancePartitionDatasetE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"

        def remap():
            return next(row for row in capture.matrix(self.args)["features"]
                        if row["feature"] == "Lance BTree COMPACT remap and SQL")

        self.method = "formatBtreePublishesOnlyAfterIndependentWorkerObservation(Path)"
        self.write()
        self.assertEqual(remap()["status"], "not-run")
        self.method = "formatBtreeSurvivesIndependentNativeCompactionAndServesSql(Path)"
        self.write(outcome="failure")
        self.assertEqual(remap()["status"], "failed")
        self.write()
        self.assertEqual(remap()["status"], "observed-local")
        self.assertIn("fixture-signed", remap()["storage"])

    def test_blob_rest_evidence_requires_distinct_completed_window_assertion(self):
        feature = capture.DATASET_BLOB_REST_FEATURE
        self.suite = "IndependentManagedBlobPublicationE2ETest"
        self.name = capture.PACKAGE + self.suite
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = "actualOriginalArrowProducerAndOfficialSdkPublishAndReopenRetainedMediaVersions(Path)"

        def observations():
            return {row["feature"]: row for row in capture.matrix(self.args)["features"]}

        event = ("12:00:01.012 [main] INFO  o.p.t.i.e.s.IndependentManagedBlobPublicationE2ETest -- "
                 "event=retained_dataset_blob_rest_observed sourceVersion=1 offset=11 bytes=32 "
                 f"datasetManifestSha256={'a' * 64} sourceManifestSha256={'b' * 64} windowSha256={'c' * 64}")

        def add_event(value):
            tree = ET.parse(self.path)
            output = tree.find("testcase/system-out")
            output.text += "\n" + value
            tree.write(self.path)

        self.write()
        self.assertEqual(observations()["Lance managed Blob on S3"]["status"], "observed-local")
        self.assertEqual(observations()[feature]["status"], "unverified-assertion")
        add_event(event)
        self.assertEqual(observations()[feature]["status"], "observed-local")
        self.assertEqual(observations()[feature]["datasetBlobRest"]["windowSha256"], "c" * 64)
        self.assertNotIn("datasetBlobRest", observations()["Lance managed Blob on S3"])
        add_event(event)
        self.assertEqual(observations()[feature]["status"], "unverified-assertion")
        self.write(outcome="failure")
        add_event(event)
        self.assertEqual(observations()[feature]["status"], "failed")

    def test_blob_flight_evidence_requires_one_marker_in_the_passing_same_runtime_case(self):
        flight_feature = "Retained Dataset Blob Native Flight on S3"
        self.name = capture.PACKAGE + "IndependentManagedBlobPublicationE2ETest"
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = "actualOriginalArrowProducerAndOfficialSdkPublishAndReopenRetainedMediaVersions(Path)"
        rest = ("12:00:01.012 [main] INFO  o.p.t.i.e.s.IndependentManagedBlobPublicationE2ETest -- "
                "event=retained_dataset_blob_rest_observed sourceVersion=1 offset=11 bytes=32 "
                f"datasetManifestSha256={'a' * 64} sourceManifestSha256={'b' * 64} windowSha256={'c' * 64}")
        flight = ("12:00:02.012 [main] INFO  o.p.t.i.e.s.IndependentManagedBlobPublicationE2ETest -- "
                  "event=retained_dataset_blob_native_flight_observed sourceVersion=1 "
                  f"datasetManifestSha256={'a' * 64} sourceManifestSha256={'b' * 64} bytes=32")

        def rows(markers, **kwargs):
            self.write(**kwargs)
            tree = ET.parse(self.path)
            output = tree.find("testcase/system-out")
            output.text += "\n" + "\n".join(markers)
            tree.write(self.path)
            return {row["feature"]: row for row in capture.matrix(self.args)["features"]}

        rest_only = rows([rest])
        self.assertEqual(rest_only[capture.DATASET_BLOB_REST_FEATURE]["status"], "observed-local")
        self.assertEqual(rest_only[flight_feature]["status"], "unverified-assertion")
        flight_only = rows([flight])
        actual = flight_only[flight_feature]
        self.assertEqual(actual["status"], "observed-local")
        self.assertEqual(actual["datasetBlobFlight"]["sourceManifestSha256"], "b" * 64)
        self.assertIn("fixture-signed", actual["storage"])
        self.assertNotIn("datasetBlobFlight", flight_only["Lance managed Blob on S3"])
        self.assertEqual(flight_only[capture.DATASET_BLOB_REST_FEATURE]["status"], "unverified-assertion")

        duplicate = rows([rest, flight, flight])
        self.assertEqual(duplicate[flight_feature]["status"], "unverified-assertion")
        for options, expected in (({"outcome": "failure"}, "failed"), ({"runtime": "9" * 64}, "different-runtime"),
                                  ({"roles": self.roles[:-1]}, "unverified-topology")):
            invalid = rows([rest, flight], **options)
            for feature in (capture.DATASET_BLOB_REST_FEATURE, flight_feature):
                self.assertEqual(invalid[feature]["status"], expected)
                self.assertNotIn("datasetBlobRest", invalid[feature])
                self.assertNotIn("datasetBlobFlight", invalid[feature])

    def test_public_oss_blob_witnesses_are_bound_to_exact_case_transport_and_version(self):
        self.name = capture.PACKAGE + capture.OSS_BLOB_SUITE
        self.path = self.root / f"TEST-{self.name}.xml"
        self.method = capture.OSS_BLOB_CASE + "(Path)"
        marker = f"12:00:01.012 [main] INFO  o.p.t.i.e.s.{capture.OSS_BLOB_SUITE} -- "
        digests = f"datasetManifestSha256={'a' * 64} sourceManifestSha256={'b' * 64}"
        rest = (marker + "event=retained_dataset_oss_blob_rest_observed sourceVersion=2 offset=11 bytes=32 "
                + digests + f" windowSha256={'c' * 64}")
        flight = (marker + "event=retained_dataset_oss_blob_native_flight_observed sourceVersion=2 "
                  + digests + " bytes=32")

        def rows(*events, historical=True, **options):
            self.write(**options)
            if historical and self.method == capture.OSS_BLOB_CASE + "(Path)":
                self.historical()
            tree = ET.parse(self.path)
            tree.find("testcase/system-out").text += "\n" + "\n".join(events)
            tree.write(self.path)
            return {row["feature"]: row for row in capture.matrix(self.args)["features"]}

        rest_feature, flight_feature = capture.OSS_BLOB_REST_FEATURE, capture.OSS_BLOB_FLIGHT_FEATURE
        no_prior = rows(rest, flight, historical=False)
        self.assertEqual(no_prior[rest_feature]["status"], "unverified-assertion")
        self.assertEqual(no_prior[flight_feature]["status"], "unverified-assertion")
        actual = rows(rest, flight)
        self.assertEqual(actual[rest_feature]["status"], "observed-local")
        self.assertEqual(actual[flight_feature]["status"], "observed-local")
        self.assertEqual(actual["Lance managed Blob on OSS"]["status"], "not-run")
        self.assertEqual(actual[rest_feature]["datasetOssBlobRest"]["windowSha256"], "c" * 64)
        self.assertEqual(actual[flight_feature]["datasetOssBlobFlight"]["sourceManifestSha256"], "b" * 64)
        for events in ((rest,), (rest, flight.replace("sourceVersion=2", "sourceVersion=1")),
                       (rest, flight.replace("IndependentOss", "Independent")), (rest, flight, flight)):
            self.assertEqual(rows(*events)[flight_feature]["status"], "unverified-assertion")
        self.assertEqual(rows(flight)[rest_feature]["status"], "unverified-assertion")
        for outcome, state in (("failure", "failed"), ("skipped", "skipped")):
            not_passing = rows(rest, flight, outcome=outcome)
            self.assertEqual(not_passing[rest_feature]["status"], state)
            self.assertEqual(not_passing[flight_feature]["status"], state)

        self.method = "privateOriginalOssHeldMediaUsesOriginalReadOwnerAndPublishesThirdGeneration(Path)"
        private = rows(rest, flight)
        self.assertEqual(private["Lance managed Blob on OSS"]["status"], "observed-local")
        self.assertEqual(private[rest_feature]["status"], "not-run")
        self.assertEqual(private[flight_feature]["status"], "not-run")

    def test_reports_must_be_internally_consistent(self):
        self.write(duration="NaN")
        with self.assertRaisesRegex(ValueError, "duration"):
            self.row()
        self.write()
        root = ET.parse(self.path).getroot()
        root.set("tests", "2")
        ET.ElementTree(root).write(self.path)
        with self.assertRaisesRegex(ValueError, "counts"):
            self.row()
        root.append(root.find("testcase"))
        ET.ElementTree(root).write(self.path)
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            self.row()

    def test_owner_image_does_not_reuse_reactor_evidence_from_the_same_run_and_runtime(self):
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        image = "sha256:" + "3" * 64
        self.args.origin = "image"
        self.args.image_phase = "owner"
        self.args.provenance = self.root / "image.properties"
        self.args.provenance.write_text(
            f"image.id={image}\nsource.commit={head}\nclassifier=linux-x86_64\n"
            f"bundle.sha256={'4' * 64}\nmanifest.sha256={self.manifest_sha}\nnative.sha256={self.native_sha}\n")
        with patch.dict(os.environ, GITHUB_RUN_ID="41", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA=head,
                        GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="example/project",
                        PANGROVA_E2E_IMAGE_ID=image):
            # A suite left by the reactor used exactly this token before image phases were distinguished.
            self.write(attempt="41-1-image")
            self.assertEqual(self.row()["status"], "unverified-run")
            self.write(attempt="41-1-image-reactor")
            self.assertEqual(self.row()["status"], "unverified-run")
            self.assertEqual(capture.matrix(self.args)["methods"], [])
            self.write(attempt="41-1-image-owner")
            result = capture.matrix(self.args)
            self.assertEqual(result["imagePhase"], "owner")
            self.assertEqual(result["features"][0]["status"], "passed-image")

    def test_ci_attempt_image_and_linked_identity(self):
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        image = "sha256:" + "3" * 64
        self.args.origin = "image"
        self.args.image_phase = "reactor"
        self.args.provenance = self.root / "image.properties"

        def provenance(manifest, native):
            self.args.provenance.write_text(f"image.id={image}\nsource.commit={head}\nclassifier=linux-x86_64\n"
                                            f"bundle.sha256={'4' * 64}\nmanifest.sha256={manifest}\nnative.sha256={native}\n")

        with patch.dict(os.environ, GITHUB_RUN_ID="41", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA=head,
                        GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="example/project",
                        PANGROVA_E2E_IMAGE_ID=image):
            provenance(self.manifest_sha, self.native_sha)
            self.write(attempt="40-1")
            self.assertEqual(self.row()["status"], "unverified-run")
            self.write()
            self.assertEqual(self.row()["status"], "passed-image")
            self.args.origin = "linked"
            self.args.image_phase = None
            self.args.linked_artifact = self.root
            with self.assertRaisesRegex(ValueError, "cohorts"):
                self.row()
            provenance("5" * 64, "6" * 64)
            (self.root / "source.commit").write_text(head)
            self.write(attempt="41-1-linked")
            self.assertEqual(self.row()["status"], "observed-linked")
            (self.root / "source.commit").write_text("7" * 40)
            with self.assertRaisesRegex(ValueError, "Linked artifact"):
                self.row()
