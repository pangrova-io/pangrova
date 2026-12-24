"""Qualification requires all original 144 ordered fork receipts, not selected samples."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("paired", ROOT /
    "pangrova-testing/pangrova-testing-benchmark/scripts/run-jmh-paired.py")
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)


class PairedCampaign(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.hashes = {"base.jar": "a" * 64, "candidate.jar": "b" * 64}
        self.cpu = 0
        listing = 'Benchmarks: \nfixture.Test.work\n  param "size" = {' + ", ".join(map(str, range(1, 37))) + "}\n"
        self.cases = p.parse_listing(listing)
        self.entries = p.schedule(self.cases)
        for role in ("base", "candidate"):
            (self.directory / f"{role}.cases.txt").write_text(listing)
        (self.directory / "harness-sha256.txt").write_text(
            "".join(f"{value}  {name}\n" for name, value in self.hashes.items()))
        self.schedule_file = self.directory / "paired-schedule.json"
        self.manifest = {"schema": 1, "cpu": self.cpu, "jars": self.hashes, "cases": self.cases,
                         "schedule": self.entries}
        p.write_json(self.schedule_file, self.manifest)
        self.forks = self.directory / "forks"
        self.forks.mkdir()
        self.journal = self.directory / "paired-executions.jsonl"
        self.events = []
        groups = {phase: [] for phase in p.PHASES}
        for i, entry in enumerate(self.entries):
            row = dict(self.cases[entry["case"]], jdkVersion="17", jmhVersion="1.37", vmName="fixture",
                       vmVersion="fixture", warmupTime="2 s", measurementTime="3 s", threads=1,
                       forks=1, warmupIterations=2, warmupBatchSize=1, measurementIterations=3,
                       measurementBatchSize=1,
                       jvmArgs=["--add-opens=java.base/java.nio=ALL-UNNAMED", "-Xms512m", "-Xmx512m"],
                       primaryMetric={"score": 100, "scoreUnit": "ops/us", "rawData": [[100] * 3]})
            groups[entry["phase"]].append(row)
            result, resource = self.paths(entry)
            p.write_json(result, [row])
            begin, end = 100 * (i+1), 100 * (i+1)+80
            metadata = {"schema": 2, "phase": entry["phase"], "case_id": entry["id"], "expected_cpu": self.cpu,
                        "launcher_allowed_affinity": [0, 1, 2, 3], "measurement_thread_siblings": [0, 1],
                        "collector_affinity": [2], "jar_sha256": self.hashes[entry["phase"].split("-",1)[1]+".jar"]}
            summary = {"status": 0, "sample_count": 2,
                       "available_samples": {"cpu_ticks": 2, "throttled_usec": 2}}
            self.write_lines(resource, [{"metadata": metadata},
                                        {"sample": {"time_ns": begin+1, "cpu_ticks": [1]*8, "throttled_usec": 0}},
                                        {"sample": {"time_ns": end-1, "cpu_ticks": [2]*8, "throttled_usec": 0}},
                                        {"summary": summary}])
            self.events.append({"id": entry["id"], "status": 0, "begin_ns": begin, "end_ns": end,
                                "result_sha256": p.digest(result), "receipt_sha256": p.digest(resource)})
        self.write_lines(self.journal, self.events)
        for phase, rows in groups.items():
            p.write_json(self.directory / (phase + ".json"), rows)
        self.base = self.directory / "base.json"
        self.candidate = self.directory / "candidate.json"
        p.write_json(self.base, p.POOL.pool(self.directory / "phase1-base.json", self.directory / "phase4-base.json"))
        p.write_json(self.candidate, p.POOL.pool(self.directory / "phase2-candidate.json", self.directory / "phase3-candidate.json"))

    @staticmethod
    def write_lines(path, rows):
        path.write_text("".join(json.dumps(row)+"\n" for row in rows))

    def paths(self, entry):
        return self.forks / (entry["id"] + ".json"), self.forks / (entry["id"] + ".resources.jsonl")

    def validate(self):
        return p.validate(self.directory, self.base, self.candidate)

    def test_all_144_exact_forks_and_original_pooled_results(self):
        self.assertEqual(len(self.entries), 144)
        self.assertEqual([e["phase"] for e in self.entries[:4]], list(p.PHASES))
        self.assertEqual([e["phase"] for e in self.entries[4:8]],
                         [p.PHASES[1], p.PHASES[0], p.PHASES[3], p.PHASES[2]])
        self.assertEqual(self.validate(), ("a"*64, "b"*64))
        pooled = p.read_json(self.base)
        pooled[2]["primaryMetric"]["score"] = 101
        self.base.write_text(json.dumps(pooled))
        with self.assertRaisesRegex(ValueError, "scores differ"):
            self.validate()

    def test_missing_repeated_or_reordered_forks_are_invalid(self):
        for events in (self.events[:-1], self.events + self.events[:1],
                       self.events[:1] + [self.events[0]] + self.events[2:],
                       [self.events[1], self.events[0], *self.events[2:]]):
            with self.subTest(events=len(events)):
                self.write_lines(self.journal, events)
                with self.assertRaises(ValueError):
                    self.validate()
        self.write_lines(self.journal, self.events)
        (self.forks / "unexpected.json").write_text("[]")
        with self.assertRaisesRegex(ValueError, "unexpected"):
            self.validate()

    def test_wrong_jars_roles_cpu_incomplete_telemetry_and_chronology(self):
        _, resource = self.paths(self.entries[0])
        original = p.read_lines(resource)
        for column, value in (("phase", "phase2-candidate"), ("case_id", "wrong"),
                              ("jar_sha256", "b"*64), ("expected_cpu", 1), ("schema", 1),
                              ("collector_affinity", [0, 2, 3]), ("collector_affinity", [1, 2, 3]),
                              ("collector_affinity", [3]), ("measurement_thread_siblings", [1]),
                              ("launcher_allowed_affinity", [0, 1, 2])):
            entries = p.read_lines(resource)
            entries[0]["metadata"][column] = value
            self.write_lines(resource, entries)
            self.events[0]["receipt_sha256"] = p.digest(resource)
            self.write_lines(self.journal, self.events)
            with self.assertRaises(ValueError):
                self.validate()
            self.write_lines(resource, original)
        entries = p.read_lines(resource)
        entries[0]["metadata"]["launcher_allowed_affinity"] = [0, 1, 2, 3, 4]
        self.write_lines(resource, entries)
        self.events[0]["receipt_sha256"] = p.digest(resource)
        self.write_lines(self.journal, self.events)
        with self.assertRaisesRegex(ValueError, "topology changed"):
            self.validate()
        self.write_lines(resource, original)
        for field, value in (("throttled_usec", None), ("time_ns", -1)):
            entries = p.read_lines(resource)
            entries[1]["sample"][field] = value
            self.write_lines(resource, entries)
            self.events[0]["receipt_sha256"] = p.digest(resource)
            self.write_lines(self.journal, self.events)
            with self.assertRaises(ValueError):
                self.validate()
            self.write_lines(resource, original)

    def test_missing_guest_evidence_preserves_raw_comparison_but_never_qualifies(self):
        _, resource = self.paths(self.entries[0])
        entries = p.read_lines(resource)
        entries[1]["sample"]["throttled_usec"] = None
        entries[-1]["summary"]["available_samples"]["throttled_usec"] = 1
        self.write_lines(resource, entries)
        self.events[0]["receipt_sha256"] = p.digest(resource)
        self.write_lines(self.journal, self.events)
        _, phases = p.reconstruct(self.directory, qualify=False)
        self.assertEqual(sum(map(len, phases.values())), 144)
        with self.assertRaisesRegex(ValueError, "unavailable CPU or cgroup telemetry"):
            self.validate()

    def test_bad_case_args_mode_raw_and_unit_cannot_reach_original_comparator(self):
        result, _ = self.paths(self.entries[0])
        original = p.read_json(result)
        for column, value in (("params", {"size":"999"}), ("mode", "avgt"), ("forks", 2),
                              ("jvmArgs", ["-Xmx1g"]), ("measurementIterations", 2)):
            rows = p.read_json(result)
            rows[0][column] = value
            result.write_text(json.dumps(rows))
            self.events[0]["result_sha256"] = p.digest(result)
            self.write_lines(self.journal, self.events)
            with self.assertRaises(ValueError):
                self.validate()
            result.write_text(json.dumps(original))
        for column, value in (("scoreUnit","ms/op"), ("rawData", [[100,100]]), ("score", 90)):
            rows = p.read_json(result)
            rows[0]["primaryMetric"][column] = value
            result.write_text(json.dumps(rows))
            self.events[0]["result_sha256"] = p.digest(result)
            self.write_lines(self.journal, self.events)
            with self.assertRaises(ValueError):
                self.validate()
            result.write_text(json.dumps(original))

    def test_listing_strict_formats_and_no_case_selection(self):
        for listing in ('Benchmarks:\nfixture.Test.work\nfixture.Test.work\n',
                        'Benchmarks:\n  param "size" = {1, 2}\n',
                        'Benchmarks:\nfixture.Test.work\n  param "size" = {1, 1}\n',
                        'Benchmarks:\nfixture.Test.work\n  param "size" = {x,y}\n'):
            with self.assertRaises(ValueError):
                p.parse_listing(listing)
        (self.directory / "candidate.cases.txt").write_text("Benchmarks:\nfixture.Test.other\n")
        with self.assertRaisesRegex(ValueError, "complete original cohort"):
            self.validate()


if __name__ == "__main__":
    unittest.main()
