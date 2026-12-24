"""Differential tests for the bounded temporal qualification application."""

import json
from pathlib import Path
from random import Random
import subprocess
import sys
import tempfile
import unittest


_acceptance = Path(__file__).resolve().parents[1] / "acceptance"
sys.path.insert(0, str(_acceptance))
try:
    from multimodal_temporal_oracle import align
finally:
    sys.path.remove(str(_acceptance))


def event(name, time, *, episode="A", group="one", calibration="c1", clock="utc", sequence=0):
    return {"sample_id": name, "episode_id": episode, "group_id": group, "clock_domain": clock,
            "calibration_version": calibration, "time_ns": time, "sequence": sequence}


class TemporalQualificationTest(unittest.TestCase):
    def test_minimal_plan_fixture_separates_past_nearest_missing_and_other_episode(self):
        reference = [event("ref", 100)]
        observed = [event("future", 104), event("other-episode", 99, episode="B"), event("past", 90),
                    event("other-calibration", 100, calibration="c2"), event("other-clock", 100, clock="device")]
        self.assertEqual(align(reference, observed, 10), [
            {"reference_id": "ref", "candidate_id": "past", "delta_ns": -10, "missing": False}])
        self.assertEqual(align(reference, observed, 10, mode="nearest"), [
            {"reference_id": "ref", "candidate_id": "future", "delta_ns": 4, "missing": False}])
        for mode in ("past", "nearest"):
            self.assertEqual(align(reference, observed, 3, mode=mode), [
                {"reference_id": "ref", "candidate_id": None, "delta_ns": None, "missing": True}])

    def test_exact_timestamp_and_ties_use_stable_sequence_then_id(self):
        candidates = [event("future", 105, sequence=0), event("earlier-id-z", 95, sequence=2),
                      event("first-id-b", 95, sequence=1), event("first-id-a", 95, sequence=1)]
        self.assertEqual(align([event("ref", 100)], candidates, 5, mode="nearest")[0]["candidate_id"], "first-id-a")
        self.assertEqual(align([event("ref", 95)], candidates, 0)[0]["delta_ns"], 0)

    def test_random_partition_order_against_independent_exhaustive_oracle(self):
        rng = Random(715)
        candidates = [event(f"c{i}", rng.randrange(30), episode=rng.choice("ABC"), sequence=rng.randrange(4))
                      for i in range(200)]
        reference = [event(f"r{i}", rng.randrange(33), episode=rng.choice("ABC")) for i in range(100)]
        for mode in ("past", "nearest"):
            for tolerance in (0, 1, 4, 15):
                result = align(reference, candidates, tolerance, mode=mode)
                for row in result:
                    ref = next(item for item in reference if item["sample_id"] == row["reference_id"])
                    valid = [item for item in candidates if item["episode_id"] == ref["episode_id"]
                             and abs(item["time_ns"] - ref["time_ns"]) <= tolerance
                             and (mode == "nearest" or item["time_ns"] <= ref["time_ns"])]
                    want = min(valid, key=lambda item: (abs(item["time_ns"]-ref["time_ns"]), item["time_ns"],
                                                        item["sequence"], item["sample_id"]), default=None)
                    self.assertEqual(row["candidate_id"], want["sample_id"] if want else None)
                rng.shuffle(candidates)
                rng.shuffle(reference)
                self.assertEqual(result, align(reference, candidates, tolerance, mode=mode))

    def test_comparator_detects_wrong_timestamp_and_boolean_alias(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            ref, candidates, observed = [base / f"{part}.json" for part in ("ref", "candidate", "observed")]
            ref.write_text(json.dumps([event("r", 105)]))
            candidates.write_text(json.dumps([event("c", 104)]))
            args = [sys.executable, str(_acceptance / "multimodal_temporal_oracle.py"), "--reference", str(ref),
                    "--candidate", str(candidates), "--tolerance-ns", "1", "--observed", str(observed)]
            valid = align([event("r", 105)], [event("c", 104)], 1)
            observed.write_text(json.dumps(valid))
            self.assertEqual(subprocess.run(args, capture_output=True, timeout=10).returncode, 0)
            for changed in (valid[0] | {"delta_ns": 1}, valid[0] | {"missing": 0}):
                observed.write_text(json.dumps([changed]))
                self.assertNotEqual(subprocess.run(args, capture_output=True, timeout=10).returncode, 0)
