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
        RetainedMediaDerivationSource, RetainedMediaInputs, execute, plan, publish_verified_outputs, verify_against_full,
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
