"""Original exact JMH cohort invariants across independent host monotonic clocks."""
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch
import test_jmh_paired as serial_fixture
p = serial_fixture.p


class Shards(unittest.TestCase):
    SHARD_COUNT = 6

    def setUp(self):
        # Reuse the existing original 144-fork fixture, not synthetic subset scores.
        self.serial = serial_fixture.PairedCampaign()
        self.serial.setUp()
        self.addCleanup(self.serial.doCleanups)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.shard_count = self.SHARD_COUNT
        src = self.serial.directory
        for name in ("harness-sha256.txt", "base.cases.txt", "candidate.cases.txt"):
            shutil.copyfile(src / name, self.root / name)
        self.identity = {"schema": 1, "run_id": "17", "run_attempt": "1",
           "base_sha": "1"*40, "candidate_sha": "2"*40, "event_head_sha": "3"*40,
           "event_base_sha": "1"*40, "shards": self.shard_count, "jars": self.serial.hashes,
           "jdk": {key: "9"*64 for key in ("release", "bin/java", "lib/server/libjvm.so", "lib/modules")},
           "cases": self.serial.cases}
        p.write_json(self.root / "campaign.json", self.identity)
        self.campaign = p.campaign_identity(self.root)
        for index in range(self.shard_count):
            path = self.shard(index)
            (path / "forks").mkdir(parents=True)
            for name in ("harness-sha256.txt", "base.cases.txt", "candidate.cases.txt"):
                shutil.copyfile(src / name, path / name)
            entries = p.partition(self.serial.entries, self.shard_count, index)
            p.write_json(path / "paired-schedule.json", {"schema": 2, "campaign_sha256": self.campaign[1],
              "shard": index, "shards": self.shard_count, "cpu": self.serial.cpu,
              "jars": self.serial.hashes, "cases": self.serial.cases, "schedule": entries})
            rows = []
            for slot, entry in enumerate(entries):
                # Each independent runner clock starts at identical local time.
                # Aggregator must not impose global chronology between runners.
                original = self.serial.events[4*entry["case"]+int(entry["id"][-1])-1]
                source_row, source_res = self.serial.paths(entry)
                row = path / "forks" / source_row.name
                res = path / "forks" / source_res.name
                shutil.copyfile(source_row, row)
                evidence = p.read_lines(source_res)
                begin, end = (slot+1)*100, (slot+1)*100 + 80
                evidence[1]["sample"]["time_ns"] = begin+1
                evidence[2]["sample"]["time_ns"] = end-1
                self.serial.write_lines(res, evidence)
                rows.append(dict(original, begin_ns=begin, end_ns=end, receipt_sha256=p.digest(res)))
            self.serial.write_lines(path / "paired-executions.jsonl", rows)
            p.write_json(path / "shard-receipt.json", p.shard_receipt(path, self.campaign, index, f"{index+1:064x}"))

    def shard(self, index):
        return self.root / "shards" / f"shard-{index}"

    def validate(self):
        return p.reconstruct_campaign(self.root)

    def test_all_36_cases_and_144_receipts_restore_original_arrays(self):
        hashes, grouped = self.validate()
        self.assertEqual(hashes, self.serial.hashes)
        for phase, rows in grouped.items():
            self.assertEqual(rows, p.read_json(self.serial.directory / (phase + ".json")))
        p.aggregate(self.root)
        self.assertEqual(p.validate(self.root, self.root/"base.json", self.root/"candidate.json"),
                         self.serial.validate())
        self.assertEqual(p.read_json(self.root/"base.json"), p.read_json(self.serial.base))
        self.assertEqual(p.read_json(self.root/"candidate.json"), p.read_json(self.serial.candidate))

    def test_missing_or_extra_shard(self):
        first = self.shard(0)
        elsewhere = self.root / "saved"
        first.rename(elsewhere)
        with self.assertRaisesRegex(ValueError, "shard"):
            self.validate()
        elsewhere.rename(first)
        (self.root / "shards" / "unexpected").mkdir()
        with self.assertRaisesRegex(ValueError, "shard"):
            self.validate()

    def test_wrong_campaign_and_stale_receipt(self):
        f = self.shard(0) / "paired-schedule.json"
        value = p.read_json(f)
        value["campaign_sha256"] = "0"*64
        f.write_text(json.dumps(value))
        with self.assertRaisesRegex(ValueError, "receipt differs"):
            self.validate()

    def test_mixed_or_duplicate_case_cannot_cross_runner(self):
        f = self.shard(0) / "paired-schedule.json"
        value = p.read_json(f)
        value["schedule"][0] = p.read_json(self.shard(1)/"paired-schedule.json")["schedule"][0]
        f.write_text(json.dumps(value))
        with self.assertRaises(ValueError):
            self.validate()

    def test_internal_chronology_still_strict(self):
        f = self.shard(0) / "paired-executions.jsonl"
        rows = p.read_lines(f)
        rows[1]["begin_ns"] = rows[0]["begin_ns"]
        self.serial.write_lines(f, rows)
        receipt = self.shard(0) / "shard-receipt.json"
        receipt.unlink()
        p.write_json(receipt, p.shard_receipt(self.shard(0), self.campaign, 0, f"{1:064x}"))
        with self.assertRaisesRegex(ValueError, "wrong, duplicate"):
            self.validate()

    def test_partial_fork_is_not_complete(self):
        f = self.shard(0) / "paired-executions.jsonl"
        self.serial.write_lines(f, p.read_lines(f)[:-1])
        receipt = self.shard(0) / "shard-receipt.json"
        receipt.unlink()
        p.write_json(receipt, p.shard_receipt(self.shard(0), self.campaign, 0, f"{1:064x}"))
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.validate()

    def test_diagnostic_shard_pools_exact_local_rows_not_global_default(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("qualification_shard_test", p.SCRIPT / "jmh-fork-qualification.py")
        qualification = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(qualification)
        directory = self.shard(0)
        _, phases = p.reconstruct(directory, campaign=self.campaign, shard=0)
        for phase, rows in phases.items():
            p.write_json(directory / (phase + ".json"), rows)
        base, candidate = directory / "base.json", directory / "candidate.json"
        with patch.dict(os.environ, {"RUNNER_NAME": "fixture", "RUNNER_OS": "Linux", "RUNNER_ARCH": "X64"}):
            # A valid archived shard from another guest cannot authorize
            # a local diagnostic. Use the real current guest identity for
            # this isolated fixture only, then preserve the original pool.
            with self.assertRaisesRegex(ValueError, "runner differs"):
                qualification.diagnostic_shard_report(directory, self.root, 0, base, candidate)
            receipt = directory / "shard-receipt.json"
            receipt.unlink()
            p.write_json(receipt, p.shard_receipt(directory, self.campaign, 0, p.runner_identity()))
            report = qualification.diagnostic_shard_report(directory, self.root, 0, base, candidate)
        self.assertEqual(report["campaign_sha256"], self.campaign[1])
        self.assertEqual(report["shard"], 0)
        self.assertEqual(report["schedule_sha256"], p.digest(directory / "paired-schedule.json"))
        self.assertEqual(report["jdk_file_sha256"], self.identity["jdk"])
        count = 36 // self.shard_count
        self.assertEqual(report["compared"], count)
        self.assertEqual(report["purpose"], "diagnostic_only")
        self.assertEqual(len(p.read_json(base)), count)
        self.assertEqual(len(p.read_json(candidate)), count)

        # Recompute from the sealed original artifact on a different guest;
        # identical report, never rewrite missing/tampered original pools.
        with patch.dict(os.environ, {"RUNNER_NAME": "another-guest", "RUNNER_OS": "Linux", "RUNNER_ARCH": "X64"}):
            with self.assertRaisesRegex(ValueError, "runner differs"):
                qualification.diagnostic_shard_report(directory, self.root, 0, base, candidate)
            archived = qualification.diagnostic_shard_report(directory, self.root, 0, base, candidate, archived=True)
            self.assertEqual(archived, report)
            saved = base.read_bytes()
            base.unlink()
            with self.assertRaisesRegex(ValueError, "archived original"):
                qualification.diagnostic_shard_report(directory, self.root, 0, base, candidate, archived=True)
            self.assertFalse(base.exists())
            base.write_bytes(b"[]")
            with self.assertRaisesRegex(ValueError, "scores differ"):
                qualification.diagnostic_shard_report(directory, self.root, 0, base, candidate, archived=True)
            base.write_bytes(saved)

    def test_changed_jdk_and_duplicate_guest_runner_rejected(self):
        receipt = self.shard(1) / "shard-receipt.json"
        original = p.read_json(receipt)
        bad = dict(original, jdk_after={k: "f"*64 for k in self.identity["jdk"]})
        receipt.write_text(json.dumps(bad))
        with self.assertRaisesRegex(ValueError, "receipt differs"):
            self.validate()
        receipt.write_text(json.dumps(p.shard_receipt(self.shard(1), self.campaign, 1, f"{1:064x}")))
        with self.assertRaisesRegex(ValueError, "same observed guest runner"):
            self.validate()

    def test_live_gate_does_not_fall_back_to_old_serial_when_campaign_absent(self):
        with self.assertRaisesRegex(ValueError, "mandatory"):
            p.validate(self.serial.directory, self.serial.base, self.serial.candidate, require_campaign=True)

    def test_partition_rejects_bad_number_and_all_four_stay_together(self):
        for count in (0, 5, 37, True):
            with self.assertRaises(ValueError):
                p.partition(self.serial.entries, count, 0)
        for n in range(self.shard_count):
            entries = p.partition(self.serial.entries, self.shard_count, n)
            self.assertEqual(len(entries), 144 // self.shard_count)
            for i in range(0, len(entries), 4):
                self.assertEqual(len({x["case"] for x in entries[i:i+4]}), 1)

class TwelveShards(Shards):
    SHARD_COUNT = 12


if __name__ == "__main__":
    unittest.main()
