"""Independent verification of exact, transitive incremental derivation plans."""

from pathlib import Path
import hashlib
import json
import sqlite3
from dataclasses import replace
import subprocess
import sys
import tempfile
import unittest


_examples = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_examples))
try:
    from multimodal_derivation_plan import (
        RetainedMediaDerivationSource, RetainedMediaInputs, execute, plan, publish_verified_outputs,
        publish_stage_verified_outputs, publish_stage_verified_outputs_and_confirm, verify_against_full,
    )
finally:
    sys.path.remove(str(_examples))


def source(label, digest):
    return {"snapshot": "revision-17", "calibration": "camera-c1", "label": label,
            "grant_policy": "training-use-v1", "bytes_sha256": digest * 64}


def recipe(inputs):
    return {"producer_version": "fixture-1", "recipe_sha256": "a" * 64,
            "output_schema_sha256": "b" * 64, "inputs": inputs}


def cached(row, output="f", verified=True):
    return {"transcript_sha256": row["transcript_sha256"], "output_sha256": output * 64, "verified": verified}


class DerivationPlanTest(unittest.TestCase):
    sources = {"camera": source("approved-l1", "c"), "audio": source("approved-l2", "d")}
    jobs = {"embedding": recipe({"image": "camera"}), "alignment": recipe({"feature": "embedding", "audio": "audio"}),
            "unrelated": recipe({"sample": "audio"})}

    def prior(self):
        before = {row["id"]: row for row in plan(self.sources, self.jobs, {})["derivations"]}
        receipts = {name: cached(before[name]) for name in ("embedding", "unrelated")}
        aligned = plan(self.sources, self.jobs, receipts)["derivations"][1]
        self.assertEqual(aligned["id"], "alignment")
        return receipts | {"alignment": cached(aligned, "e")}

    def test_stable_plan_and_original_verified_result_can_be_reused(self):
        prior = self.prior()
        original = plan(self.sources, self.jobs, prior)
        reverse = dict(reversed(tuple(self.jobs.items())))
        self.assertEqual(original, plan(self.sources, reverse, prior))
        self.assertEqual([row["action"] for row in original["derivations"]], ["REUSE"] * 3)

    def test_changed_label_calibration_and_grant_invalidate_only_affected_chain(self):
        prior = self.prior()
        for change in ({"label": "approved-correction"}, {"calibration": "camera-c2"},
                       {"grant_policy": "new-use-only"}, {"snapshot": "revision-19"}):
            revised = self.sources | {"camera": self.sources["camera"] | change}
            computed = plan(revised, self.jobs, prior)["derivations"]
            self.assertEqual([row["action"] for row in computed], ["RECOMPUTE", "RECOMPUTE", "REUSE"])
            self.assertEqual(computed[1]["wait_for"], ["embedding"])
            self.assertIsNone(computed[1]["transcript_sha256"])

    def test_exact_recipe_change_and_unverified_output_do_not_reuse(self):
        prior = self.prior()
        after = self.jobs | {"unrelated": self.jobs["unrelated"] | {"recipe_sha256": "8" * 64}}
        validated = plan(self.sources, after, prior)["derivations"]
        self.assertEqual([row["action"] for row in validated], ["REUSE", "REUSE", "RECOMPUTE"])
        prior["embedding"]["verified"] = False
        planned = plan(self.sources, self.jobs, prior)
        self.assertEqual([row["action"] for row in planned["derivations"]], ["RECOMPUTE", "RECOMPUTE", "REUSE"])

    def test_cycles_missing_inputs_and_source_name_collision_refuse_plan(self):
        for jobs in ({"a": recipe({"cyclic": "a"})}, {"a": recipe({"missing": "b"})},
                     {"camera": recipe({"shadowed": "audio"})}):
            with self.assertRaises(ValueError):
                plan(self.sources, jobs, {})

    def test_cli_reports_excess_outputs_without_deleting_them(self):
        script = _examples / "multimodal_derivation_plan.py"
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            files = [work / name for name in ("sources.json", "jobs.json", "outputs.json")]
            prior = self.prior()
            prior["old-unused"] = prior["unrelated"]
            for path, payload in zip(files, (self.sources, self.jobs, prior), strict=True):
                path.write_text(json.dumps(payload), encoding="utf-8")
            run = subprocess.run([sys.executable, str(script), "--sources", str(files[0]), "--jobs", str(files[1]),
                                  "--verified-outputs", str(files[2])], capture_output=True, check=True, timeout=20)
            self.assertEqual(json.loads(run.stdout)["removed_outputs"], ["old-unused"])
            self.assertIn("old-unused", json.loads(files[2].read_text()))

class DerivationExecutionTest(unittest.TestCase):
    raw = {"camera": b"3", "audio": b"11"}
    jobs = DerivationPlanTest.jobs

    def source_versions(self, **changes):
        return {name: source("label-1", "c") | {
            "bytes_sha256": hashlib.sha256(raw).hexdigest(),
            **changes.get(name, {})
        } for name, raw in self.raw.items()}

    def compute(self, versions, *, full=False, prior_outputs=(), authorize=lambda _name, _identity: None,
                corrupt=None, budget=65536):
        called = []
        previous = {row.job: {"transcript_sha256": row.transcript_sha256,
                              "output_sha256": row.output_sha256, "verified": True} for row in prior_outputs}
        old = {row.job: row.payload for row in prior_outputs}

        def inputs(name, _identity, _remaining):
            return self.raw[name]

        def reuse(name, _receipt, _remaining):
            return b"corrupted output" if name == corrupt else old[name]

        def operation(name, _recipe, values, _unused):
            called.append(name)
            numeric = {role: int(value) for role, value in values.items()}
            # Exercise parameterized SQL for incremental computation; full is an independent expression.
            if name == "embedding":
                image = numeric["image"]
                calibration = int(versions["camera"]["calibration"].rsplit("c", 1)[-1])
                label = int(versions["camera"]["label"].rsplit("-", 1)[-1])
                sql, bindings = "SELECT CAST(? * ? + ? AS TEXT)", (image, calibration, label)
                independently_computed = image * calibration + label
            elif name == "alignment":
                feature, audio = numeric["feature"], numeric["audio"]
                sql, bindings = "SELECT CAST(? - ? AS TEXT)", (feature, audio)
                independently_computed = feature - audio
            else:
                sample = numeric["sample"]
                sql, bindings = "SELECT CAST(? + 1 AS TEXT)", (sample,)
                independently_computed = sample + 1
            if full:
                return str(independently_computed).encode("ascii")
            with sqlite3.connect(":memory:") as connection:
                return connection.execute(sql, bindings).fetchone()[0].encode("ascii")

        return execute(versions, self.jobs, previous, authorize=authorize, read_source=inputs, read_prior=reuse,
                       compute=operation, max_bytes=budget), called

    def test_real_recompute_after_separate_calibration_and_label_changes(self):
        original, done = self.compute(self.source_versions())
        self.assertEqual(done, ["embedding", "alignment", "unrelated"])
        for change, changed in (({"calibration": "camera-c2"}, b"7"), ({"label": "label-5"}, b"8")):
            versions = self.source_versions(camera=change)
            incremental, after = self.compute(versions, prior_outputs=original.receipts)
            independently_full, _ = self.compute(versions, full=True)
            self.assertIs(verify_against_full(incremental, independently_full), incremental)
            self.assertEqual(after, ["embedding", "alignment"])
            self.assertEqual([row.action for row in incremental.receipts], ["RECOMPUTE", "RECOMPUTE", "REUSE"])
            self.assertEqual([row.payload for row in incremental.receipts], [changed, str(int(changed) - 11).encode("ascii"), b"12"])
            replay, no_jobs = self.compute(versions, prior_outputs=incremental.receipts)
            self.assertEqual(no_jobs, [])
            self.assertEqual([item.output_sha256 for item in replay.receipts],
                             [item.output_sha256 for item in incremental.receipts])

    def test_exact_authority_and_bytes_are_required_even_for_reusable_outputs(self):
        original, _ = self.compute(self.source_versions())
        with self.assertRaisesRegex(ValueError, "differs from its proof"):
            self.compute(self.source_versions(), prior_outputs=original.receipts, corrupt="embedding")
        bad_source = self.source_versions(camera={"bytes_sha256": "0" * 64})
        with self.assertRaisesRegex(ValueError, "differs from its proof"):
            self.compute(bad_source)
        with self.assertRaisesRegex(ValueError, "exhausted the byte budget"):
            self.compute(self.source_versions(), budget=1)
        checked = []

        def authorize(name, _frozen):
            checked.append(name)
            if checked == ["audio", "camera", "audio", "camera"]:
                raise PermissionError("purpose withdrawn before returning output")

        with self.assertRaisesRegex(PermissionError, "purpose withdrawn"):
            self.compute(self.source_versions(), prior_outputs=original.receipts, authorize=authorize)
        incremental, _ = self.compute(self.source_versions(), prior_outputs=original.receipts)
        with self.assertRaisesRegex(ValueError, "must recompute"):
            verify_against_full(original, incremental)
        corrupted = replace(original, receipts=(replace(original.receipts[0], payload=b"wrong"), *original.receipts[1:]))
        with self.assertRaisesRegex(ValueError, "diverges"):
            verify_against_full(original, corrupted)

    def test_retained_source_uses_public_http_and_rechecks_authority_at_completion(self):
        from base64 import b64encode
        from datetime import datetime, timedelta, timezone
        from pangrova import Client, PangrovaError
        from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
        from pangrova.dataset_external_media import discover_external_media
        from test_client import CoordinatorFixture, coordinator

        snapshot_hash, root, sample = "a" * 64, "b" * 64, b"3"
        digest = hashlib.sha256(sample).hexdigest()
        snapshot = SnapshotDatasetManifest("lake", "training", "samples", 7, snapshot_hash, "c" * 64,
                                           ("sample_id",), int((datetime.now(timezone.utc)
                                                               + timedelta(minutes=1)).timestamp() * 1000),
                                           (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "3"),))
        fixture = CoordinatorFixture()
        denied = False

        def reply(method, _path, body):
            if method == "GET" and denied:
                return 403, {"error": "retained source no longer permitted"}
            if method == "GET":
                return 200, {"manifestSha256": snapshot_hash, "mediaRootSha256": root, "page": 0, "nextPage": None,
                             "members": [{"memberId": "sample", "offset": 55, "length": 1, "objectSha256": digest}]}
            self.assertEqual(body, {"manifestSha256": snapshot_hash, "mediaRootSha256": root,
                                    "memberId": "sample", "offset": 55, "length": 1})
            return 200, {"manifestSha256": snapshot_hash, "mediaRootSha256": root, "memberId": "sample",
                         "offset": 55, "data": b64encode(sample).decode("ascii"), "windowSha256": digest}

        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            authorized = discover_external_media(client, snapshot)
            policy_checks = []
            inputs = RetainedMediaInputs(client, {"camera": RetainedMediaDerivationSource(authorized, "sample", 55, 1)},
                                         lambda _name, version: policy_checks.append(version["grant_policy"]))
            src = {"camera": self.source_versions(camera={"snapshot": snapshot_hash})["camera"]}
            jobs = {"embedding": self.jobs["embedding"]}

            def run(compute):
                return execute(src, jobs, {}, authorize=inputs.authorize, read_source=inputs.read_source,
                               read_prior=None, compute=compute, max_bytes=64)

            achieved = run(lambda _name, _recipe, values, _remaining: values["image"] + b"1")
            self.assertEqual(achieved.receipts[0].payload, b"31")
            self.assertEqual(policy_checks, ["training-use-v1", "training-use-v1"])

            def withdraw(_name, _recipe, values, _remaining):
                nonlocal denied
                denied = True
                return values["image"]

            with self.assertRaises(PangrovaError):
                run(withdraw)
        self.assertEqual([request[0] for request in fixture.requests], ["GET", "GET", "POST", "GET", "GET", "POST", "GET"])

    def test_publish_sends_exact_qualified_roster_to_original_sql_only(self):
        from pangrova import Client
        from test_client import CoordinatorFixture, coordinator

        versions = self.source_versions(camera={"snapshot": "1" * 64}, audio={"snapshot": "2" * 64})
        versions["unused"] = source("label-1", "c") | {"snapshot": "3" * 64}
        original, _ = self.compute(versions)
        current = versions | {"camera": versions["camera"] | {"calibration": "camera-c2"}}
        incremental, _ = self.compute(current, prior_outputs=original.receipts)
        full, _ = self.compute(current, full=True)
        self.assertEqual(incremental.input_manifests, {"1" * 64, "2" * 64})
        roster = {row.job: row.output_sha256 for row in incremental.receipts}
        staged = {"external_media": {"members": [
            {"memberId": row.job, "objectSha256": row.output_sha256,
             "object": {"sizeBytes": len(row.payload)}, "offset": 0, "length": len(row.payload)}
            for row in incremental.receipts]},
                  "external_media_derivation": {"original": {"catalog": "lake", "schema": "training",
                                                             "dataset": "raw_frames", "version": 1,
                                                             "manifestSha256": "1" * 64, "mediaRootSha256": "6" * 64},
                                                "outputMembers": roster, "programSha256": "7" * 64,
                                                "parametersSha256": incremental.candidate_sha256, "outputSchemaSha256": "9" * 64,
                                                "programVersion": "proof ' v1"}}
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True, query_timeout=2) as client:
            with self.assertRaisesRegex(ValueError, "qualified destination"):
                publish_verified_outputs(client, "lake.training.samples; DELETE", 3, staged, incremental, full)
            for manifest in ("3" * 64, "4" * 64, None):
                with self.subTest(manifest=manifest):
                    unrelated = json.loads(json.dumps(staged))
                    unrelated["external_media_derivation"]["original"]["manifestSha256"] = manifest
                    with self.assertRaisesRegex(ValueError, "was not an input"):
                        publish_verified_outputs(client, "lake.training.samples", 3, unrelated, incremental, full)
            forged_receipt = replace(full, input_manifests=frozenset({"3" * 64}))
            with self.assertRaisesRegex(ValueError, "same entire frozen candidate"):
                publish_verified_outputs(client, "lake.training.samples", 3, staged, incremental, forged_receipt)
            corrupted = json.loads(json.dumps(staged))
            corrupted["external_media"]["members"][0]["objectSha256"] = "0" * 64
            with self.assertRaisesRegex(ValueError, "staged output roster"):
                publish_verified_outputs(client, "lake.training.samples", 3, corrupted, incremental, full)
            for change in ("offset", "partial", "wrong-size", "boolean-offset"):
                with self.subTest(change=change):
                    clipped = json.loads(json.dumps(staged))
                    member = clipped["external_media"]["members"][0]
                    self.assertGreater(member["length"], 0)
                    if change == "offset":
                        member["offset"] = 1
                        member["length"] -= 1
                    elif change == "partial":
                        member["length"] -= 1
                    elif change == "wrong-size":
                        member["object"]["sizeBytes"] += 1
                    else:
                        member["offset"] = False
                    with self.assertRaisesRegex(ValueError, "complete qualified output bytes"):
                        publish_verified_outputs(client, "lake.training.samples", 3, clipped, incremental, full)
            stale = json.loads(json.dumps(staged))
            stale["external_media_derivation"]["parametersSha256"] = "0" * 64
            with self.assertRaisesRegex(ValueError, "DAG parameters"):
                publish_verified_outputs(client, "lake.training.samples", 3, stale, incremental, full)
            self.assertEqual(len(fixture.requests), 0)
            for _ in range(2):
                publish_verified_outputs(client, "lake.training.samples", 3, staged, incremental, full)
        writes = [request for request in fixture.requests if request[0] == "POST"]
        sql = [request[3]["query"] for request in writes]
        self.assertEqual(sql[:2], sql[2:])
        keys = [request[2]["Idempotency-Key"] for request in writes]
        self.assertEqual(keys[:2], keys[2:])
        self.assertNotEqual(keys[0], keys[1])
        self.assertTrue(sql[0].startswith("CREATE TRAINING DATASET lake.training.samples VERSION 3 AS '"))
        self.assertIn("proof '' v1", sql[0])
        self.assertEqual(sql[1], "PUBLISH TRAINING DATASET lake.training.samples VERSION 3")

    def test_positive_ordinary_stage_receipts_join_exact_original_derivation_only(self):
        from base64 import b64encode
        from collections import Counter
        from urllib.parse import parse_qs, urlsplit
        from pangrova import Client, RequestError
        from pangrova.dataset import DatasetPhysicalRead, DatasetReadError, DatasetSourceVersion, SnapshotDatasetManifest
        from pangrova.dataset_external_media import ExternalMediaManifest, ExternalMediaMember
        from pangrova.dataset_physical import PhysicalDatasetCheckpoint
        from pangrova.files import FileSpace
        from pangrova.integrations import (ApplicationCheckpoint, InputSelection, LocalCheckpointStore,
                                           PhysicalInputShard, ReadBudget)
        from pangrova.integrations._output import StageOutputIntent, VerifiedStageArtifact
        from pangrova.stage import StageSource
        from test_client import CoordinatorFixture, coordinator

        versions = self.source_versions(camera={"snapshot": "1"*64}, audio={"snapshot": "1"*64})
        # Ordinary (non-Merkle) media still has paginated discovery. Exercise
        # two pages of independently computed outputs, not only a one-page mock.
        self.jobs = self.jobs | {f"output-{i:02}": recipe({"sample": "audio"}) for i in range(6)}
        incremental, _ = self.compute(versions)
        full, _ = self.compute(versions, full=True)
        physical = DatasetPhysicalRead("source-occurrence-locator-v1", "5"*64, 8)
        original = SnapshotDatasetManifest("lake", "training", "raw_frames", 1, "1"*64, "2"*64,
                                           ("sample_id",), 4102444800000,
                                           (DatasetSourceVersion("lake.raw.frames", "ICEBERG", "3"),),
                                           physical)
        root = ExternalMediaManifest(original, "6"*64, tuple(
            ExternalMediaMember(f"original-sample-{i:02}", 55 + i, 1, "a"*64) for i in range(9)))
        selected = InputSelection(original, "PHYSICAL", original.columns, ReadBudget(8, 4096, 4, 1, 10))
        shard = PhysicalInputShard(selected, PhysicalDatasetCheckpoint("5"*64, "d"*64))
        initial = ApplicationCheckpoint.begin(shard, "original-owner")
        accepted = initial.next(replace(shard.start, confirmed_position=7, exhausted=True))
        stage_id = "11111111-1111-1111-1111-111111111111"
        target = "22222222-2222-2222-2222-222222222222"
        space = FileSpace("stages", "lake", "data", "out")
        raw = {row.job: row.payload for row in incremental.receipts}
        artifacts = tuple(VerifiedStageArtifact(space, StageSource("outputs/" + row.job, "v-" + row.job,
                                                                  len(row.payload)),
                                                row.output_sha256, "application/octet-stream")
                          for row in incremental.receipts)
        intent = StageOutputIntent(accepted, incremental.candidate_sha256, stage_id, target, artifacts)
        members = [
            {"memberId": row.job, "stageId": stage_id, "stageRevision": "2026-01-01T00:00:00Z",
             "profileName": "owned", "profileIncarnation": "33333333-3333-3333-3333-333333333333",
             "profileRevision": 1, "path": "outputs/" + row.job,
             "object": {"provider": "S3", "scopeSha256": "4"*64, "objectKey": "owned/" + row.job,
                        "versionId": "v-" + row.job, "sizeBytes": len(row.payload)},
             "objectSha256": row.output_sha256, "offset": 0, "length": len(row.payload)}
            for row in incremental.receipts]
        # A complete ordinary Coordinator definition, with a destination
        # source table distinct from the read input and an explicit snapshot.
        destination_source = DatasetSourceVersion("lake.raw.derived_labels", "ICEBERG", "6")
        definition = {"read_strategy": "SNAPSHOT",
                      "source_snapshots": {destination_source.source_id: destination_source.snapshot},
                      "source_query": "SELECT sample_id FROM lake.raw.derived_labels",
                      "schema": {"sample_id": "BIGINT"},
                      "lineage": [destination_source.source_id],
                      "retention_until_epoch_ms": original.retention_until_epoch_ms,
                      "external_media": {"members": members},
                      "external_media_derivation": {
                          "original": {"catalog": original.catalog, "schema": original.schema,
                                       "dataset": original.name, "version": original.version,
                                       "manifestSha256": original.manifest_sha256,
                                       "mediaRootSha256": root.media_root_sha256},
                          "supersedes": None, "programVersion": "fixture-1", "modelSha256": None,
                          "outputMembers": {row.job: row.output_sha256 for row in incremental.receipts},
                          "programSha256": "7"*64, "parametersSha256": incremental.candidate_sha256,
                          "outputSchemaSha256": "9"*64}}
        destination = SnapshotDatasetManifest("lake", "training", "labels", 3, "e"*64, "9"*64,
                                              ("sample_id",), original.retention_until_epoch_ms,
                                              (destination_source,))
        output_root = "f"*64
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        state = {"deny_original": False, "bad_stage": False, "bad_output_bytes": False,
                 "unknown_sql": False, "wrong_output_source": False, "wrong_output_retention": False,
                 "wrong_output_columns": False}
        stage_status = dict(importId=intent.request.import_id, state="PUBLISHED", requestedSources=len(artifacts),
                            discoveredSources=len(artifacts), manifestSha256="b"*64,
                            requestSha256=intent.request.request_sha256())

        def manifest_wire(value):
            body = dict(catalog=value.catalog, schema=value.schema, name=value.name, version=value.version,
                        state="PUBLISHED", readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL",
                        manifestSha256=value.manifest_sha256, schemaSha256=value.schema_sha256,
                        columns=list(value.columns), retentionUntilEpochMs=value.retention_until_epoch_ms,
                        sourceVersions=[{"sourceId": item.source_id, "format": item.format,
                                         "snapshot": item.snapshot} for item in value.source_versions])
            if value.physical_read is not None:
                body["physicalRead"] = {"contractVersion": physical.contract_version,
                                        "planSha256": physical.plan_sha256, "maxPageRows": physical.max_page_rows}
            return body

        def media_page(dataset, media_root, roster, query):
            page = int(query["page"][0])
            self.assertEqual(query["manifestSha256"], [dataset.manifest_sha256])
            if page:
                self.assertEqual(query["mediaRootSha256"], [media_root])
            return dict(manifestSha256=dataset.manifest_sha256, mediaRootSha256=media_root, page=page,
                        nextPage=page + 1 if (page + 1) * 8 < len(roster) else None,
                        members=roster[page * 8:(page + 1) * 8])

        def respond(method, path, body):
            parsed = urlsplit(path)
            path, query = parsed.path, parse_qs(parsed.query)
            orig = "/v1/training-datasets/lake/training/raw_frames/versions/1"
            out = "/v1/training-datasets/lake/training/labels/versions/3"
            stage = "/v1/stage-imports/" + intent.request.import_id
            if path == orig:
                return 200, manifest_wire(original)
            if path == orig + "/external-media":
                if state["deny_original"]:
                    return 403, {"message": "Original retained input denied"}
                return 200, media_page(original, root.media_root_sha256, [
                    {"memberId": member.member_id, "offset": member.offset, "length": member.length,
                     "objectSha256": member.object_sha256} for member in root.members], query)
            if path == stage:
                return 200, stage_status
            if path == stage + "/sources":
                rows = [dict(ordinal=index, phase="PUBLISHED", relativePath=item.source.relative_path,
                             sourceSha256="c"*64, sizeBytes=item.source.size_bytes,
                             contentSha256=item.content_sha256, mimeType=item.mime_type, discoveryFailureCode=None)
                        for index, item in enumerate(intent.artifacts)]
                if state["bad_stage"]:
                    rows[0]["contentSha256"] = "0"*64
                return 200, dict(status=stage_status, offset=0, nextOffset=None, sources=rows)
            if path == "/v1/query/submit":
                if state["unknown_sql"]:
                    return 503, {"message": "Ambiguous SQL outcome"}
                return 200, fixture.receipt(body)
            if path.endswith("/state"):
                return 200, fixture.status()
            if path == out:
                observed = destination
                if state["wrong_output_source"]:
                    observed = replace(observed, source_versions=(replace(destination_source, snapshot="7"),))
                if state["wrong_output_retention"]:
                    observed = replace(observed, retention_until_epoch_ms=destination.retention_until_epoch_ms - 1000)
                if state["wrong_output_columns"]:
                    observed = replace(observed, columns=("other_col",))
                return 200, manifest_wire(observed)
            if path == out + "/external-media":
                roster = [{key: item[key] for key in ("memberId", "offset", "length", "objectSha256")}
                          for item in sorted(members, key=lambda item: item["memberId"].encode("utf-8"))]
                return 200, media_page(destination, output_root, roster, query)
            if path == out + "/external-media/window":
                data = raw[body["memberId"]][body["offset"]:body["offset"] + body["length"]]
                if state["bad_output_bytes"]:
                    data = bytes([data[0] ^ 1]) + data[1:]
                return 200, dict(manifestSha256=destination.manifest_sha256, mediaRootSha256=output_root,
                                 memberId=body["memberId"], offset=body["offset"],
                                 data=b64encode(data).decode("ascii"), windowSha256=hashlib.sha256(data).hexdigest())
            return 404, {"message": "Unexpected fixture route"}

        fixture.override = respond
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True, query_timeout=2) as client:
            def call(decl=definition, current_intent=intent, current_root=root):
                return publish_stage_verified_outputs(client, "lake.training.labels", 3, decl, incremental, full,
                                                      source_shard=shard, original_media=current_root,
                                                      stage_intent=current_intent)
            with self.assertRaisesRegex(ValueError, "transform differs"):
                call(current_intent=replace(intent, transform_sha256="0"*64))
            with self.assertRaisesRegex(ValueError, "non-paged"):
                call(current_root=replace(root, proof_format="dataset-proof-external-s3-v2",
                                          member_count=len(root.members)))
            for key in ("path", "stageId", "versionId"):
                mutated = json.loads(json.dumps(definition))
                member = mutated["external_media"]["members"][0]
                if key == "versionId":
                    member["object"][key] = "other-version"
                elif key == "stageId":
                    member[key] = "44444444-4444-4444-4444-444444444444"
                else:
                    member[key] = "outputs/other"
                with self.assertRaisesRegex(ValueError, "differs from the exact original Stage receipt"):
                    call(mutated)
            different_scope = json.loads(json.dumps(definition))
            different_scope["external_media"]["members"][0]["object"]["scopeSha256"] = "0"*64
            with self.assertRaisesRegex(ValueError, "one exact original Stage/profile scope"):
                call(different_scope)
            self.assertEqual(fixture.requests, [])
            state["deny_original"] = True
            with self.assertRaises(RequestError):
                call()
            state["deny_original"] = False
            state["bad_stage"] = True
            with self.assertRaisesRegex(Exception, "publication content differs"):
                call()
            state["bad_stage"] = False
            self.assertFalse(any(path == "/v1/query/submit" for _, path, *_ in fixture.requests))
            result, retained = call()
            self.assertEqual(result, incremental)
            self.assertEqual(retained.dataset, destination)
            self.assertEqual(retained.media_root_sha256, output_root)
            self.assertEqual(len(retained.members), 9)
            normal_pages = [urlsplit(path) for method, path, *_ in fixture.requests
                            if method == "GET" and urlsplit(path).path.endswith("/external-media")]
            self.assertTrue(any(parse_qs(page.query).get("page") == ["1"] for page in normal_pages))
            requests = Counter((method, urlsplit(path).path) for method, path, *_ in fixture.requests)
            self.assertEqual(requests["POST", "/v1/query/submit"], 2)
            self.assertEqual(requests["POST", "/v1/training-datasets/lake/training/labels/versions/3/external-media/window"],
                             len(artifacts))
            # Even an internally consistent transport digest cannot substitute
            # different protected output bytes for the independently computed result.
            state["bad_output_bytes"] = True
            with self.assertRaisesRegex(ValueError, "Protected derived bytes differ"):
                call()

            # The same original application owner is used for the known-success
            # bridge. Ambiguous SQL, bad output, callback failure, or stale CAS
            # must not advance its cursor or leave a partially persisted receipt.
            state["bad_output_bytes"] = False
            for mode in ("unknown_sql", "bad_output_bytes", "wrong_output_source",
                         "wrong_output_retention", "wrong_output_columns", "callback_failure", "fenced", "positive"):
                with tempfile.TemporaryDirectory() as directory:
                    db = Path(directory) / "app.db"
                    store = LocalCheckpointStore(db)
                    store.enroll(initial)
                    with sqlite3.connect(db) as con:
                        con.execute("CREATE TABLE receipts (key TEXT PRIMARY KEY, stage TEXT, manifest TEXT, root TEXT)")
                    self.assertTrue(store.reserve_stage_output(initial, intent))
                    state["unknown_sql"] = mode == "unknown_sql"
                    state["bad_output_bytes"] = mode == "bad_output_bytes"
                    for wrong in ("wrong_output_source", "wrong_output_retention", "wrong_output_columns"):
                        state[wrong] = mode == wrong
                    called = []

                    def write(con, key, status, media):
                        called.append((key, status.manifest_sha256, media.dataset.manifest_sha256, media.media_root_sha256))
                        con.execute("INSERT INTO receipts VALUES (?,?,?,?)", called[-1])
                        if mode == "callback_failure":
                            raise IOError("application receipt persistence failed")

                    if mode == "fenced":
                        previous = store.handoff(initial, "replacement")
                    else:
                        previous = initial

                    def publish():
                        return publish_stage_verified_outputs_and_confirm(
                            client, "lake.training.labels", 3, definition, incremental, full,
                            source_shard=shard, original_media=root, stage_intent=intent,
                            checkpoint_store=store, previous=initial, write=write)

                    before = sum(method == "POST" and path == "/v1/query/submit"
                                 for method, path, *_ in fixture.requests)
                    before_windows = sum(method == "POST" and path.endswith("/external-media/window")
                                         for method, path, *_ in fixture.requests)
                    if mode == "positive":
                        derived, media, confirmed = publish()
                        self.assertEqual(derived, incremental)
                        self.assertEqual(media.dataset, destination)
                        self.assertEqual(confirmed, accepted)
                        self.assertEqual(store.read(initial), confirmed)
                        self.assertIsNone(store.pending_stage_output(confirmed))
                        self.assertEqual(called, [(accepted.output_key, "b"*64,
                                                   destination.manifest_sha256, output_root)])
                    else:
                        error = {"unknown_sql": RequestError, "bad_output_bytes": ValueError,
                                 "wrong_output_source": ValueError, "wrong_output_retention": ValueError,
                                 "wrong_output_columns": ValueError, "callback_failure": IOError,
                                 "fenced": DatasetReadError}[mode]
                        with self.assertRaises(error, msg=mode):
                            publish()
                        self.assertEqual(store.read(initial), previous)
                        self.assertEqual(store.pending_stage_output(previous), intent)
                        if mode != "callback_failure":
                            self.assertEqual(called, [])
                    delta = sum(method == "POST" and path == "/v1/query/submit"
                                for method, path, *_ in fixture.requests) - before
                    self.assertEqual(delta, 0 if mode == "fenced" else 1 if mode == "unknown_sql" else 2)
                    if mode.startswith("wrong_output_"):
                        self.assertEqual(sum(method == "POST" and path.endswith("/external-media/window")
                                             for method, path, *_ in fixture.requests), before_windows)
                    with sqlite3.connect(db) as con:
                        self.assertEqual(con.execute("SELECT count(*) FROM receipts").fetchone()[0],
                                         int(mode == "positive"))
                    state["unknown_sql"] = False
                    state["bad_output_bytes"] = False
                    for wrong in ("wrong_output_source", "wrong_output_retention", "wrong_output_columns"):
                        state[wrong] = False
