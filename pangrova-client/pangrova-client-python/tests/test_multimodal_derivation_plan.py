"""Independent verification of exact, transitive incremental derivation plans."""

from pathlib import Path
import json
import subprocess
import sys
import tempfile
import unittest


_examples = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_examples))
try:
    from multimodal_derivation_plan import plan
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
