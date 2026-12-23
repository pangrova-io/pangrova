"""Exercise sharded campaign receipts from independent installed FILE clients."""
import hashlib
import json
import os
import platform
import sqlite3
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

from pangrova.files import FileLocation, FileVersion
from test_client import coordinator
import test_client
from test_multimodal_corpus_example import CorpusHttpFixture

_acceptance = Path(__file__).resolve().parents[1] / "acceptance"
sys.path.insert(0, str(_acceptance))
try:
    from multimodal_file_campaign import (
        _NS, check_observed_plan, envelope_coverage, maximum_completion_gap, merge_active_reads, validate_plan,
    )
finally:
    sys.path.remove(str(_acceptance))


def observed_plan(start, digest, profile="24h", tier="initial"):
    hours = {"24h": 24, "72h": 72, "7d-window": 168}[profile]
    return {"contract": "observed-file-campaign-plan-v1", "profile": profile,
            "tier": tier, "build_reference": "a"*40, "cache_observation": "initial",
            "ordered_manifest_sha256": digest, "window_bytes": 4, "parallelism": 1,
            "client_platform": f"{platform.system()}-{platform.machine()}", "start_wall_ns": start,
            "stop_wall_ns": start+hours*3600*_NS,
            "maximum_under_target_ns": 10*_NS, "maximum_completion_gap_ns": 10*_NS,
            "minimum_host_fingerprints": 2, "maximum_envelope_overhead_ns": 10*_NS,
            "maximum_first_byte_p99_ns": 10*_NS, "maximum_completion_p99_ns": 10*_NS,
            "maximum_requests_per_sample": 100, "minimum_samples_per_second": 1,
            "minimum_mib_per_second": 1}


class MultimodalFileCampaignTest(unittest.TestCase):
    def test_real_processes_and_overlap_do_not_inflate_storage(self):
        root = Path(test_client.__file__).resolve().parents[3]
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        scripts = Path(__file__).resolve().parents[1] / "acceptance"
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            stored = work / "source"
            payload = b"verified-original-object-v1"
            stored.write_bytes(payload)
            fixture = CorpusHttpFixture(work)
            rendezvous = threading.Barrier(2, timeout=10)

            def await_both_first_ranges(start, stop):
                if start == 0 or start == 10:
                    rendezvous.wait()

            fixture.before_range = await_both_first_ranges
            fixture.register_current("sample.bin", stored, "fixture-etag")
            meta = fixture.objects["sample.bin"]["metadata"]
            location = FileLocation("stages", "lake", "media", "landing", "sample.bin")
            version = FileVersion(location, meta["providerVersion"], meta["size"], meta["etag"])
            requests = [
                {"id": name, "file": version.to_dict(), "start": start, "stop": stop,
                 "sha256": hashlib.sha256(payload[start:stop]).hexdigest()}
                for name, start, stop in (("first", 0, 15), ("second", 10, len(payload)))]
            index = work / "index.jsonl"
            entries = [{"manifest": f"manifest-{i}.json", "report": f"report-{i}.json"} for i in range(2)]
            index.write_text("".join(json.dumps(entry) + "\n" for entry in entries), encoding="utf-8")
            for request, entry in zip(requests, entries):
                (work / entry["manifest"]).write_text(json.dumps([request]), encoding="utf-8")
            with fixture.worker(tls) as worker, coordinator(fixture.coordinator(worker), tls) as endpoint:
                env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                           PANGROVA_FILE_CA=tls[0], PANGROVA_REST_CA=tls[0])
                processes = [subprocess.Popen([
                    sys.executable, str(scripts / "multimodal_file_read_benchmark.py"),
                    "--worker-origin", worker, "--cache-observation", "initial", "--window-bytes", "4",
                    "--build-reference", "a" * 40, "--manifest", str(work / entry["manifest"]),
                    "--report", str(work / entry["report"])],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, text=True)
                    for entry in entries]
                for process in processes:
                    stdout, stderr = process.communicate(timeout=20)
                    self.assertEqual(process.returncode, 0, (stdout, stderr))
            args = [sys.executable, str(scripts / "multimodal_file_campaign.py"),
                    "--index", str(index), "--tier", "initial", "--build-reference", "a" * 40,
                    "--cache-observation", "initial", "--report"]
            output = work / "campaign.json"
            actual = subprocess.run(args + [str(output)], capture_output=True, text=True, timeout=20)
            self.assertEqual(actual.returncode, 0, (actual.stdout, actual.stderr))
            result = json.loads(output.read_text())
            self.assertEqual(result["status"], "observed-file-evidence-only")
            self.assertEqual(result["observed_reader_processes"], 2)
            self.assertEqual(result["observed_host_fingerprints"], 1)
            self.assertEqual(result["maximum_wall_clock_overlap"], 2)
            self.assertIn(hashlib.sha256(output.read_bytes()).hexdigest(), actual.stdout)
            self.assertEqual(result["distinct_sample_ids"], 2)
            self.assertEqual(result["fully_covered_logical_bytes"], len(payload))
            self.assertEqual(result["distinct_covered_logical_bytes"], len(payload))
            self.assertEqual(result["total_verified_read_bytes"], len(payload) + 5)
            self.assertEqual(result["logical_object_versions"], 1)
            self.assertRegex(result["ordered_input_sha256"], "^[0-9a-f]{64}$")
            self.assertIn("24h/72h soak, 7-day shadow, upgrade rollback or production acceptance",
                          result["not_proved"])
            # A real TLS miniature yields a complete ledger, but must never
            # qualify as a 24h/1TB/multi-host production observation.
            first_reports = [json.loads((work / e["report"]).read_text()) for e in entries]
            start = min(r["process_observation"]["started_wall_ns"] for r in first_reports) - _NS
            roster = hashlib.sha256()
            for entry in entries:
                roster.update(hashlib.sha256((work/entry["manifest"]).read_bytes()).hexdigest().encode()+b"\n")
            plan = observed_plan(start, roster.hexdigest())
            plan_path = work/"plan.json"
            plan_path.write_text(json.dumps(plan), encoding="utf-8")
            strict_output, ledger = work/"strict.json", work/"ledger.sqlite"
            qualified = subprocess.run(args+[str(strict_output),"--observation-plan",str(plan_path),
                                             "--ledger",str(ledger)],
                                       capture_output=True, text=True, timeout=20)
            self.assertEqual(qualified.returncode, 2, (qualified.stdout, qualified.stderr))
            strict = json.loads(strict_output.read_text())
            self.assertEqual(strict["persistent_ledger_sha256"], hashlib.sha256(ledger.read_bytes()).hexdigest())
            self.assertEqual(ledger.stat().st_mode & 0o777, 0o600)
            self.assertEqual(strict["observation_plan_sha256"], hashlib.sha256(plan_path.read_bytes()).hexdigest())
            decision = strict["observation_plan_result"]
            self.assertEqual(decision["status"], "failed-observed-logical-plan")
            self.assertFalse(decision["checks"]["fully_covered_logical_bytes"])
            self.assertFalse(decision["checks"]["distinct_sample_lower_bound"])
            self.assertFalse(decision["checks"]["minimum_active_read_duration"])
            self.assertFalse(decision["checks"]["maximum_completion_gap_ns"])
            self.assertEqual(decision["observed"]["target_active_read_interval_ns"], 0)
            with sqlite3.connect(ledger) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM active_reads").fetchone()[0], 2)
                self.assertEqual(db.execute("SELECT count(*) FROM shards WHERE length(report_sha256)=64 "
                                            "AND length(manifest_sha256)=64").fetchone()[0], 2)
                self.assertEqual(db.execute("SELECT count(*) FROM samples WHERE observed_start_ns < observed_finish_ns").fetchone()[0], 2)
            # Missing original sample timing and a swapped manifest roster
            # cannot be turned into a successful plan simply by counting reads.
            first_report = work/entries[0]["report"]
            original_first = first_report.read_text()
            modified = json.loads(original_first)
            modified.pop("measurement_timing")
            first_report.write_text(json.dumps(modified), encoding="utf-8")
            no_timing = work/"no-timing.json"
            bad = subprocess.run(args+[str(no_timing),"--observation-plan",str(plan_path)],
                                 capture_output=True,text=True,timeout=20)
            self.assertNotEqual(bad.returncode,0)
            self.assertFalse(no_timing.exists())
            modified=json.loads(original_first)
            modified["measurement_timing"]["sample_time_offsets"][0]["finished_offset_ns"]+=1
            first_report.write_text(json.dumps(modified),encoding="utf-8")
            wrong_timing=work/"wrong-timing.json"
            bad=subprocess.run(args+[str(wrong_timing),"--observation-plan",str(plan_path)],
                               capture_output=True,text=True,timeout=20)
            self.assertNotEqual(bad.returncode,0)
            self.assertFalse(wrong_timing.exists())
            first_report.write_text(original_first,encoding="utf-8")
            plan["ordered_manifest_sha256"]="0"*64
            plan_path.write_text(json.dumps(plan),encoding="utf-8")
            wrong_roster=work/"wrong-roster.json"
            bad=subprocess.run(args+[str(wrong_roster),"--observation-plan",str(plan_path)],
                               capture_output=True,text=True,timeout=20)
            self.assertNotEqual(bad.returncode,0)
            self.assertFalse(wrong_roster.exists())
            # All raw sample receipts remain structurally valid in these changes.
            # The multi-shard observed plan must nevertheless reject unlike settings.
            plan["ordered_manifest_sha256"] = roster.hexdigest()
            plan_path.write_text(json.dumps(plan), encoding="utf-8")
            report = work / entries[1]["report"]
            original = json.loads(report.read_text())
            for change in ({"parallelism": 2}, {"client_platform": "Other-platform"}):
                report.write_text(json.dumps(original | change), encoding="utf-8")
                # Generic diagnostics are still supported, but cannot qualify the
                # predeclared comparison.
                diagnostic = work / f"mixed-{next(iter(change))}.json"
                result = subprocess.run(args + [str(diagnostic)], capture_output=True, text=True, timeout=20)
                self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
                self.assertEqual(json.loads(diagnostic.read_text())["status"], "observed-file-evidence-only")
                absent = work / "mixed-must-not-exist.json"
                result = subprocess.run(args + [str(absent), "--observation-plan", str(plan_path)],
                                        capture_output=True, text=True, timeout=20)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("configuration differs", result.stderr)
                self.assertFalse(absent.exists())
            report.write_text(json.dumps(original), encoding="utf-8")
            # Even intact receipts cannot qualify a different approved window.
            plan_path.write_text(json.dumps(plan | {"window_bytes": 8}), encoding="utf-8")
            result = subprocess.run(args + [str(absent), "--observation-plan", str(plan_path)],
                                    capture_output=True, text=True, timeout=20)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("configuration differs", result.stderr)
            self.assertFalse(absent.exists())
            plan_path.write_text(json.dumps(plan), encoding="utf-8")
            absent = work / "must-not-exist.json"
            for change in ({"build_reference": "b" * 40},
                           {"verified_bytes": original["verified_bytes"] + 1},
                           {"process_observation": None}):
                report.write_text(json.dumps(original | change), encoding="utf-8")
                bad = subprocess.run(args + [str(absent)], capture_output=True, text=True, timeout=20)
                self.assertNotEqual(bad.returncode, 0)
                self.assertFalse(absent.exists())
            report.write_text(json.dumps(original), encoding="utf-8")
            index.write_text(json.dumps(entries[0]) + "\n", encoding="utf-8")
            partial = work / "partial.json"
            actual = subprocess.run(args + [str(partial)], capture_output=True, text=True, timeout=20)
            self.assertEqual(actual.returncode, 0, (actual.stdout, actual.stderr))
            result = json.loads(partial.read_text())
            self.assertEqual(result["fully_covered_logical_bytes"], 0)
            self.assertEqual(result["distinct_covered_logical_bytes"], 15)
            index.write_text((json.dumps(entries[0]) + "\n") * 2, encoding="utf-8")
            bad = subprocess.run(args + [str(absent)], capture_output=True, text=True, timeout=20)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("Duplicate sample ID or replayed process receipt", bad.stderr)
            self.assertFalse(absent.exists())
            self.assertFalse(fixture.auth_forwarded)


    def test_measured_intervals_do_not_count_threads_or_idle_process_time(self):
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
                CREATE TABLE processes(run TEXT, host TEXT, start INTEGER, stop INTEGER);
                CREATE TABLE samples(run TEXT, observed_start_ns INTEGER, observed_finish_ns INTEGER);
                INSERT INTO processes VALUES ('run1','hostA',0,100),('run2','hostB',0,100);
                INSERT INTO samples VALUES ('run1',0,40),('run1',20,80),
                                           ('run2',10,30),('run2',50,100);
            """)
            merge_active_reads(db)
            self.assertEqual(db.execute("SELECT count(*) FROM active_reads").fetchone()[0],3)
            coverage=envelope_coverage(db,start=0,stop=100,readers=2,hosts=2)
            self.assertEqual(coverage,{"target_active_read_interval_ns":50,
                "under_target_ns":50,"longest_under_target_ns":20})
            self.assertEqual(maximum_completion_gap(db,0,100),40)
            # One process with two overlapping threads never meets 2 readers.
            self.assertEqual(envelope_coverage(db,start=0,stop=100,readers=3,hosts=2)
                             ["target_active_read_interval_ns"],0)
            db.execute("UPDATE processes SET host='same'")
            self.assertEqual(envelope_coverage(db,start=0,stop=100,readers=2,hosts=2)
                             ["target_active_read_interval_ns"],0)

    def test_fixed_tiers_and_required_observation_duration(self):
        for tier, profile, expected in (
            ("initial","24h",(10**12,10**6,8)),
            ("expansion","72h",(10**13,10**7,32)),
            ("target","7d-window",(10**14,10**8,128)),
        ):
            plan=observed_plan(10*_NS,"a"*64,profile,tier)
            kwargs={"tier":tier,"build_reference":"a"*40,"cache_observation":"initial"}
            self.assertEqual(validate_plan(plan,**kwargs),expected)
            for change in ({"stop_wall_ns":plan["stop_wall_ns"]-1},
                           {"maximum_under_target_ns":301*_NS},
                           {"maximum_completion_gap_ns":0},
                           {"minimum_host_fingerprints":1},
                           {"minimum_distinct_samples":1}, {"window_bytes":0},
                           {"parallelism":129}, {"client_platform":""}):
                with self.assertRaises(ValueError):
                    validate_plan(plan|change,**kwargs)
        pb=observed_plan(10*_NS,"a"*64,"24h","petabyte")
        kwargs={"tier":"petabyte","build_reference":"a"*40,"cache_observation":"initial"}
        with self.assertRaises(ValueError):
            validate_plan(pb,**kwargs)
        self.assertEqual(validate_plan(pb|{"minimum_distinct_samples":10**9,
                                            "minimum_concurrent_readers":256},**kwargs),
                         (10**15,10**9,256))


    def test_synthetic_math_positive_requires_actual_full_interval_evidence(self):
        # Synthetic ledger exercise of the mathematical predicate only. The
        # public CLI has fixed production thresholds and cannot select this
        # tiny unit-test target.
        start=10*_NS
        step=300*_NS
        plan=observed_plan(start,"a"*64)
        plan["maximum_completion_gap_ns"]=step
        plan["minimum_mib_per_second"]=1e-12
        plan["minimum_samples_per_second"]=1e-6
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
                CREATE TABLE processes(run TEXT, host TEXT, start INTEGER, stop INTEGER);
                CREATE TABLE samples(run TEXT, observed_start_ns INTEGER, observed_finish_ns INTEGER,
                    first_byte_ns INTEGER, elapsed_ns INTEGER);
            """)
            stop=plan["stop_wall_ns"]
            records=[]
            for name,host in (("one","a"),("two","b")):
                db.execute("INSERT INTO processes VALUES (?,?,?,?)",(name,host,start,stop))
                for begin in range(start,stop,step):
                    records.append((name,begin,begin+step,1,step))
            db.executemany("INSERT INTO samples VALUES (?,?,?,?,?)",records)
            plan["maximum_completion_p99_ns"]=step
            report={"ordered_manifest_sha256":"a"*64,"distinct_sample_ids":len(records),
                    "distinct_exact_ranges":len(records),"fully_covered_logical_bytes":10,
                    "total_verified_read_bytes":len(records),"worker_requests":len(records)}
            checked=check_observed_plan(db,report,plan,(10,10,2))
            self.assertEqual(checked["status"],"passed-observed-logical-plan")
            self.assertEqual(checked["observed"]["target_active_read_interval_ns"],24*3600*_NS)
            self.assertEqual(checked["observed"]["maximum_completion_gap_ns"],step)
            self.assertIn("untrusted wall clocks",checked["scope"])
