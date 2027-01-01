"""Exercise the exact FILE read benchmark through sparse, file-backed TLS fixtures."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from pangrova.files import FileLocation, FileVersion
from test_client import coordinator
from test_multimodal_corpus_example import CorpusHttpFixture


class MultimodalFileBenchmarkTest(unittest.TestCase):
    def test_exact_actual_requests_cross_four_gib_and_reject_false_integrity(self):
        root = Path(__file__).resolve().parents[3]
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        script = Path(__file__).resolve().parents[1] / "acceptance/multimodal_file_read_benchmark.py"
        boundary = 1 << 32
        payload = b"known-window-crossing-four-gib"
        start = boundary - 4
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            stored, manifest, report = [work / name for name in ("source", "ranges.json", "result.json")]
            with stored.open("xb") as source:
                source.seek(start)
                source.write(payload)
            fixture = CorpusHttpFixture(work)
            fixture.register_current("sample.bin", stored, "fixture-etag")
            metadata = fixture.objects["sample.bin"]["metadata"]
            location = FileLocation("stages", "lake", "media", "landing", "sample.bin")
            version = FileVersion(location, metadata["providerVersion"], metadata["size"], metadata["etag"])
            request = {"id": "sample", "file": version.to_dict(), "start": start, "stop": start + len(payload),
                       "sha256": hashlib.sha256(payload).hexdigest()}
            manifest.write_text(json.dumps([request]), encoding="utf-8")
            with fixture.worker(tls) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, tls) as endpoint:
                    env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                               PANGROVA_FILE_CA=tls[0], PANGROVA_REST_CA=tls[0])
                    args = [sys.executable, str(script), "--manifest", str(manifest), "--worker-origin", worker,
                            "--cache-observation", "initial", "--window-bytes", "7", "--build-reference", "a"*40,
                            "--report"]
                    run = subprocess.run(args + [str(report)], capture_output=True, text=True, env=env, timeout=20)
                    self.assertEqual(run.returncode, 0, (run.stdout, run.stderr))
                    result = json.loads(report.read_text())
                    self.assertEqual(result["verified_bytes"], len(payload))
                    self.assertEqual(result["worker_requests"], (len(payload) + 6) // 7)
                    self.assertGreater(result["verified_mib_per_s"], 0)
                    self.assertGreaterEqual(result["completion"]["p95_ns"], result["first_byte"]["p95_ns"])
                    self.assertRegex(result["request_set_sha256"], "^[a-f0-9]{64}$")
                    self.assertEqual(fixture.read_intervals, [
                        ("sample.bin", offset, min(offset + 7, start + len(payload)))
                        for offset in range(start, start + len(payload), 7)])
                    self.verify_equal_cohort(args, report, work, manifest, script, env)
                    calls = len(fixture.read_intervals)
                    manifest.write_text(json.dumps([
                        request | {"sha256": "0"*64}, request | {"id": "unstarted"}
                    ]), encoding="utf-8")
                    invalid = work / "invalid.json"
                    failed = subprocess.run(args + [str(invalid)], capture_output=True, text=True, env=env, timeout=20)
                    self.assertNotEqual(failed.returncode, 0)
                    self.assertFalse(invalid.exists())
                    self.assertEqual(len(fixture.read_intervals) - calls, (len(payload) + 6) // 7)
            self.assertFalse(fixture.auth_forwarded)

    def test_local_verified_cache_baseline_provider_and_source_unchanged(self):
        root = Path(__file__).resolve().parents[3]
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        script = Path(__file__).resolve().parents[1] / "acceptance/multimodal_file_read_benchmark.py"
        compare_script = script.with_name("compare_multimodal_file_benchmarks.py")
        acceptance = script.parent
        sys.path.insert(0, str(acceptance))
        try:
            from multimodal_file_read_benchmark import parse_manifest, source_unchanged_digest
        finally:
            sys.path.remove(str(acceptance))
        payload = b"exact-verified-local-cache-payload-0123456789-abcdef"
        start, stop = 5, 29
        window = 5
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp).resolve()
            stored = work / "source"
            stored.write_bytes(payload)
            fixture = CorpusHttpFixture(work)
            fixture.register_current("sample.bin", stored, "fixture-etag")
            metadata = fixture.objects["sample.bin"]["metadata"]
            location = FileLocation("stages", "lake", "media", "landing", "sample.bin")
            version = FileVersion(location, metadata["providerVersion"], metadata["size"], metadata["etag"])
            request = {"id": "cache-sample", "file": version.to_dict(), "start": start, "stop": stop,
                       "sha256": hashlib.sha256(payload[start:stop]).hexdigest()}
            cache_identity = {
                "tenant": "fixture-tenant", "store_incarnation": "fixture-store",
                "schema_identity": "media-v1", "acl_generation": "acl-1",
                "retention_generation": "retention-7",
            }
            base_manifest = {"contract": "verified-file-benchmark-manifest-v1",
                             "cache_identity": cache_identity, "requests": [request]}
            jobs, _ = parse_manifest(base_manifest)
            source_digest = source_unchanged_digest(jobs)

            def write_manifest(declared):
                value = dict(base_manifest)
                if declared is not None:
                    value["source_unchanged_sha256"] = declared
                manifest.write_text(json.dumps(value), encoding="utf-8")

            manifest = work / "manifest.json"
            cache_root = work / "cache"
            expected_windows = (stop - start + window - 1) // window
            expected_intervals = [("sample.bin", offset, min(offset + window, stop))
                                  for offset in range(start, stop, window)]
            with fixture.worker(tls) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, tls) as endpoint:
                    env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                               PANGROVA_FILE_CA=tls[0], PANGROVA_REST_CA=tls[0])

                    def benchmark(name, provider, observation, placement="loopback-local", extra=()):
                        report = work / name
                        args = [sys.executable, str(script), "--manifest", str(manifest),
                                "--worker-origin", worker, "--cache-observation", observation,
                                "--window-bytes", str(window), "--build-reference", "a" * 40,
                                "--provider", provider, "--placement", placement,
                                "--report", str(report), *extra]
                        return subprocess.run(args, capture_output=True, text=True, env=env, timeout=30), report

                    # A declared source digest that differs from the manifest roster and
                    # unqualified provider labels fail before any object GET or report.
                    write_manifest("0" * 64)
                    failed, absent = benchmark("bad-source.json", "LOCAL", "initial",
                                               extra=("--cache-root", str(cache_root)))
                    self.assertNotEqual(failed.returncode, 0)
                    self.assertFalse(absent.exists())
                    self.assertEqual(fixture.read_intervals, [])
                    failed, absent = benchmark("unqualified.json", "JUICEFS", "initial",
                                               extra=("--cache-root", str(cache_root)))
                    self.assertNotEqual(failed.returncode, 0)
                    self.assertIn("qualified backend adapter", failed.stderr)
                    self.assertFalse(absent.exists())
                    self.assertEqual(fixture.read_intervals, [])

                    write_manifest(source_digest)
                    cold_run, cold = benchmark("cold.json", "LOCAL", "initial",
                                               extra=("--cache-root", str(cache_root)))
                    self.assertEqual(cold_run.returncode, 0, (cold_run.stdout, cold_run.stderr))
                    cold_result = json.loads(cold.read_text())
                    self.assertEqual(cold_result["provider"], "LOCAL")
                    self.assertEqual(cold_result["placement"], "loopback-local")
                    self.assertEqual(cold_result["source_unchanged_sha256"], source_digest)
                    self.assertEqual(cold_result["cold_fill_samples"], 1)
                    self.assertGreater(cold_result["cold_fill_ns"], 0)
                    self.assertEqual(cold_result["samples"][0]["cache_hit"], False)
                    self.assertGreater(cold_result["samples"][0]["cold_fill_ns"], 0)
                    self.assertEqual(cold_result["worker_requests"], expected_windows)
                    self.assertEqual(cold_result["verified_bytes"], stop - start)
                    self.assertEqual(fixture.read_intervals, expected_intervals)
                    self.assertEqual(len(list(cache_root.rglob("entry.bin"))), 1)

                    warm_run, warm = benchmark("warm.json", "LOCAL", "repeated",
                                               extra=("--cache-root", str(cache_root)))
                    self.assertEqual(warm_run.returncode, 0, (warm_run.stdout, warm_run.stderr))
                    warm_result = json.loads(warm.read_text())
                    self.assertEqual(warm_result["provider"], "LOCAL")
                    self.assertEqual(warm_result["source_unchanged_sha256"], source_digest)
                    self.assertEqual(warm_result["cold_fill_samples"], 0)
                    self.assertEqual(warm_result["cold_fill_ns"], 0)
                    self.assertEqual(warm_result["samples"][0]["cache_hit"], True)
                    self.assertEqual(warm_result["samples"][0]["cold_fill_ns"], 0)
                    self.assertEqual(warm_result["worker_requests"], 0)
                    self.assertEqual(warm_result["verified_bytes"], stop - start)
                    # Warm hit reauthorizes source identity but performs no object GET.
                    self.assertEqual(fixture.read_intervals, expected_intervals)

                    baseline_run, baseline = benchmark("baseline.json", "NONE", "initial")
                    self.assertEqual(baseline_run.returncode, 0, (baseline_run.stdout, baseline_run.stderr))
                    baseline_result = json.loads(baseline.read_text())
                    self.assertEqual(baseline_result["provider"], "NONE")
                    self.assertEqual(baseline_result["placement"], "loopback-local")
                    self.assertEqual(baseline_result["cold_fill_samples"], 0)
                    self.assertEqual(baseline_result["cold_fill_ns"], 0)
                    self.assertIsNone(baseline_result["samples"][0]["cache_hit"])
                    self.assertEqual(baseline_result["worker_requests"], expected_windows)
                    self.assertEqual(len(fixture.read_intervals), 2 * expected_windows)
                    baseline_repeat_run, baseline_repeat = benchmark("baseline-repeated.json", "NONE", "repeated")
                    self.assertEqual(baseline_repeat_run.returncode, 0,
                                     (baseline_repeat_run.stdout, baseline_repeat_run.stderr))

                    def compare_reports(name, baseline_path, provider_path, *, ab, p99="100000000000",
                                        manifest_path=None):
                        output = work / name
                        source = manifest if manifest_path is None else manifest_path
                        if ab:
                            args = [sys.executable, str(compare_script), "--manifest", str(source),
                                    "--baseline", str(baseline_path), "--provider", str(provider_path),
                                    "--baseline-p99-ns", p99, "--provider-p99-ns", p99, "--report", str(output)]
                        else:
                            args = [sys.executable, str(compare_script), "--manifest", str(source),
                                    "--initial", str(baseline_path), "--repeated", str(provider_path),
                                    "--initial-p99-ns", p99, "--repeated-p99-ns", p99, "--report", str(output)]
                        return subprocess.run(args, capture_output=True, text=True, env=env, timeout=20), output

                    compared, output = compare_reports("baseline-vs-cold.json", baseline, cold, ab=True)
                    self.assertEqual(compared.returncode, 0, (compared.stdout, compared.stderr))
                    result = json.loads(output.read_text())
                    self.assertEqual(result["status"], "passed-observed-baseline-provider-file-cohort")
                    self.assertEqual(result["provider"], "LOCAL")
                    self.assertEqual(result["placement"], "loopback-local")
                    self.assertEqual(result["source_unchanged_sha256"], source_digest)
                    self.assertEqual(result["provider_cohort"]["cold_fill_samples"], 1)
                    self.assertGreater(result["cold_fill_ns"], 0)
                    self.assertGreater(result["throughput_ratio_provider_to_baseline"], 0)
                    self.assertEqual(result["baseline"]["verified_bytes"], result["provider_cohort"]["verified_bytes"])
                    self.assertIn("real JuiceFS/Alluxio behavior", result["not_proved"][0])

                    compared, output = compare_reports("baseline-vs-warm.json", baseline_repeat, warm, ab=True)
                    self.assertEqual(compared.returncode, 0, (compared.stdout, compared.stderr))
                    result = json.loads(output.read_text())
                    self.assertEqual(result["provider_cohort"]["cold_fill_samples"], 0)
                    self.assertEqual(result["provider_cohort"]["cache_misses"], 0)
                    self.assertEqual(result["cold_fill_ns"], 0)

                    # Existing matched cold/warm comparison remains valid for provider receipts.
                    compared, output = compare_reports("cold-vs-warm.json", cold, warm, ab=False)
                    self.assertEqual(compared.returncode, 0, (compared.stdout, compared.stderr))
                    self.assertEqual(json.loads(output.read_text())["status"], "passed-observed-file-cohort")

                    index = work / "index.jsonl"
                    index.write_text(json.dumps({"manifest": manifest.name, "report": cold.name}) + "\n",
                                     encoding="utf-8")
                    campaign_output = work / "campaign.json"
                    campaign = subprocess.run([
                        sys.executable, str(script.with_name("multimodal_file_campaign.py")),
                        "--index", str(index), "--tier", "initial", "--build-reference", "a" * 40,
                        "--cache-observation", "initial", "--report", str(campaign_output)],
                        capture_output=True, text=True, env=env, timeout=20)
                    self.assertEqual(campaign.returncode, 0, (campaign.stdout, campaign.stderr))
                    self.assertEqual(json.loads(campaign_output.read_text())["status"],
                                     "observed-file-evidence-only")

                    wrong_manifest = work / "wrong-source-manifest.json"
                    wrong_manifest.write_text(
                        json.dumps(base_manifest | {"source_unchanged_sha256": "0" * 64}), encoding="utf-8")
                    bad, output = compare_reports("bad-manifest.json", baseline, cold, ab=True,
                                                  manifest_path=wrong_manifest)
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertIn("Manifest source-unchanged digest differs", bad.stderr)
                    self.assertFalse(output.exists())

                    def mutated_report(source, name, **changes):
                        value = json.loads(Path(source).read_text())
                        value.update(changes)
                        target = work / name
                        target.write_text(json.dumps(value), encoding="utf-8")
                        return target

                    absent = work / "must-not-exist.json"
                    # Provider/placement/source/roster/cold-fill mismatches all fail closed.
                    cases = (
                        (mutated_report(cold, "wrong-placement.json", placement="other-placement"),
                         "configurations differ"),
                        (mutated_report(cold, "wrong-provider.json", provider="NONE"),
                         "Provider NONE"),
                        (mutated_report(cold, "wrong-source.json", source_unchanged_sha256="0" * 64),
                         "source-unchanged digest differs"),
                        (mutated_report(cold, "wrong-bytes.json",
                                        verified_bytes=cold_result["verified_bytes"] + 1),
                         "verified roster"),
                        (mutated_report(cold, "wrong-cold-fill.json", cold_fill_samples=0),
                         "cold-fill totals"),
                    )
                    for path, message in cases:
                        bad, output = compare_reports("bad-" + path.name, baseline, path, ab=True)
                        self.assertNotEqual(bad.returncode, 0)
                        self.assertIn(message, bad.stderr)
                        self.assertFalse(output.exists())
                    # A provider receipt cannot be substituted as the provider NONE baseline.
                    bad, output = compare_reports("bad-baseline.json", cold, cold, ab=True)
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertIn("Baseline receipt must report provider NONE", bad.stderr)
                    self.assertFalse(output.exists())
                    # A provider cold receipt cannot report a cache hit without a fill.
                    hit = json.loads(cold.read_text())
                    hit["samples"][0]["cache_hit"] = True
                    hit["samples"][0]["worker_requests"] = 0
                    hit["worker_requests"] = 0
                    hit_file = work / "wrong-hit.json"
                    hit_file.write_text(json.dumps(hit), encoding="utf-8")
                    bad, output = compare_reports("bad-hit.json", baseline, hit_file, ab=True)
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertFalse(output.exists())
                    # Mixed providers cannot be presented as one matched cold/warm pair.
                    bad, output = compare_reports("mixed-provider.json", baseline, warm, ab=False)
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertIn("configurations differ", bad.stderr)
                    self.assertFalse(output.exists())

                    # A live source identity change fails before any new object GET.
                    before = len(fixture.read_intervals)
                    fixture.objects["sample.bin"]["metadata"]["providerVersion"] = "changed-version"
                    failed, output = benchmark("changed-source.json", "LOCAL", "repeated",
                                               extra=("--cache-root", str(cache_root)))
                    self.assertNotEqual(failed.returncode, 0)
                    self.assertIn("Source object identity changed", failed.stderr)
                    self.assertFalse(output.exists())
                    self.assertEqual(len(fixture.read_intervals), before)
            self.assertFalse(fixture.auth_forwarded)

    def verify_equal_cohort(self, args, initial, work, manifest, script, env):
        measured = work / "repeated.json"
        repeated_args = ["repeated" if value == "initial" else value for value in args]
        repeated = subprocess.run(repeated_args + [str(measured)], capture_output=True, text=True, env=env, timeout=20)
        self.assertEqual(repeated.returncode, 0, (repeated.stdout, repeated.stderr))
        compare_script = script.with_name("compare_multimodal_file_benchmarks.py")
        params = [sys.executable, str(compare_script), "--manifest", str(manifest), "--initial", str(initial),
                  "--repeated", str(measured), "--initial-p99-ns", str(10**11), "--repeated-p99-ns", str(10**11),
                  "--report"]
        output = work / "comparison.json"
        actual = subprocess.run(params + [str(output)], capture_output=True, text=True, env=env, timeout=20)
        self.assertEqual(actual.returncode, 0, (actual.stdout, actual.stderr))
        result = json.loads(output.read_text())
        self.assertEqual(result["status"], "passed-observed-file-cohort")
        self.assertEqual(result["initial"]["verified_bytes"], result["repeated"]["verified_bytes"])
        self.assertIn("continuous soak, fault recovery, rollback or production acceptance", result["not_proved"])
        original = json.loads(measured.read_text())
        changes = (
            {"build_reference": "b" * 40},
            {"parallelism": 2},
            {"samples": [original["samples"][0] | {"id": "substitute"}]},
            {"verified_bytes": original["verified_bytes"] + 1},
        )
        absent = work / "must-not-exist.json"
        for change in changes:
            measured.write_text(json.dumps(original | change), encoding="utf-8")
            bad = subprocess.run(params + [str(absent)], capture_output=True, text=True, env=env, timeout=20)
            self.assertNotEqual(bad.returncode, 0)
            self.assertFalse(absent.exists())
        measured.write_text(json.dumps(original)[:-1] + ', "elapsed_ns":1}', encoding="utf-8")
        ambiguous = subprocess.run(params + [str(absent)], capture_output=True, text=True, env=env, timeout=20)
        self.assertNotEqual(ambiguous.returncode, 0)
        self.assertIn("Ambiguous duplicate FILE benchmark field", ambiguous.stderr)
        self.assertFalse(absent.exists())
        measured.write_text(json.dumps(original), encoding="utf-8")
        below = params.copy()
        below[below.index("--repeated-p99-ns") + 1] = "1"
        bad = subprocess.run(below + [str(absent)], capture_output=True, text=True, env=env, timeout=20)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("predeclared workload threshold", bad.stderr)
        self.assertFalse(absent.exists())
