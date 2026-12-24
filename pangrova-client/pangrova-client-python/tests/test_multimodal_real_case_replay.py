"""Orchestration contract only; no external original source is acquired by CI."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from pangrova.files import FileSpace

_examples = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_examples))
try:
    import multimodal_real_case_replay as replay
finally:
    sys.path.remove(str(_examples))


class RealCaseReplayTest(TestCase):
    space = FileSpace("stages", "lake", "media", "landing")

    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.base = Path(scratch.name)
        self.source = self.base / "source"
        self.source.write_bytes(b"synthetic orchestration input")

    def test_retained_case_set_and_original_qualifier_paths(self):
        self.assertEqual(tuple(replay._CASES), ("C01", "C02", "C03", "C04", "C05", "C06", "C10", "C11"))
        for case, name in replay._CASES.items():
            if case == "C06":
                self.assertIsNone(name)
            else:
                self.assertTrue((replay._EXAMPLES / name).is_file())
        for case in ("C07", "C08", "C12", "C09"):
            with self.assertRaises(ValueError):
                replay.replay_case(case, self.source, self.base / case)
            self.assertFalse((self.base / case).exists())

    def test_exact_reserved_pcb3_case_not_an_unrelated_default(self):
        capture = self.base / "capture.json"
        expected = {"member_sha256": replay._PCB3_MEMBERS,
                    "archive_etag": '"05c830591a1172938cb714895c9e0cfb-113"',
                    "archive_size": 1_929_840_640, "archive_release": "VisA_20220922"}
        capture.write_text(json.dumps(expected))
        replay._require_pcb3_capture(capture)
        for different in ({"member_sha256": {"candle": "0"*64}},
                          {"archive_etag": '"different"'}):
            capture.write_text(json.dumps(expected | different))
            with self.assertRaises(ValueError):
                replay._require_pcb3_capture(capture)
        self.assertIn("pcb3/", replay._PCB3_NORMAL)
        self.assertIn("pcb3/", replay._PCB3_DEFECT)

    def fixture(self, *, changed_report=False, changed_second=False, changed_semantics=False,
                changed_local_receipt=False):
        # This synthetic fixture merely checks runner orchestration. The actual source-specific
        # admission and real SDK/TLS tests remain separate and the runner never uses this fixture.
        calls = []
        contents = b"synthetic original source qualifier result"
        digest = sha256(contents).hexdigest()
        manifest_entry = {"path": "member.txt", "mimeType": "text/plain"}

        def invoke(label, script, *args):
            calls.append((label, script.name))
            args = list(args)
            def option(name):
                return args[args.index(name) + 1]
            if label == "prepare":
                directory = Path(option("--directory"))
                directory.mkdir()
                (directory / "member.txt").write_bytes(contents)
                Path(option("--manifest")).write_text(json.dumps([manifest_entry]))
            elif label == "FILE upload":
                prefix = option("--prefix")
                observed = {"qualification": "verified-conditional-current-file-plane",
                            "stage": {"catalog": "lake", "schema": "media", "space": "landing"},
                            "prefix": prefix, "objects": [{"path": prefix + "/member.txt", "providerVersion": "v1",
                                                           "immutableVersionId": "v1", "size": len(contents),
                                                           "etag": None, "mimeType": "text/plain",
                                                           "sha256": "0"*64 if changed_report else digest,
                                                           "inspection": {}}]}
                Path(option("--report")).write_text(json.dumps(observed))
                Path(option("--receipt-dir")).mkdir()
            elif script.name == "multimodal_corpus.py":
                directory = Path(option("--restore-to"))
                directory.mkdir()
                (directory / "member.txt").write_bytes(b"changed" if changed_second and label == "restore-2"
                                                       else contents)
                if changed_local_receipt and label == "restore-1":
                    receipt = Path(option("--report"))
                    replaced = json.loads(receipt.read_text())
                    replaced["objects"][0]["providerVersion"] = "v2"
                    replaced["objects"][0]["immutableVersionId"] = "v2"
                    receipt.write_text(json.dumps(replaced))
            elif label in ("baseline", "restore-1", "restore-2"):
                return replay._json_bytes({"oracle": "changed" if changed_semantics and label == "restore-2"
                                           else "synthetic fixture"})
            else:
                raise AssertionError((label, script, args))
            return b""

        return invoke, calls

    @patch.dict(os.environ, {"PANGROVA_URL": "https://fixture.invalid", "PANGROVA_TOKEN": "test-only"})
    def test_two_separate_ordinary_restore_calls_and_exact_independent_receipt_byte_evidence(self):
        work = self.base / "run"
        invoke, calls = self.fixture()
        with patch.object(replay, "_invoke", side_effect=invoke):
            path = replay.replay_case("C01", self.source, work, space=self.space,
                                      worker_origins=("https://fixture.invalid",))
        record = json.loads(path.read_text())
        self.assertEqual(record["qualification"], "original-source-current-file-two-independent-restores")
        self.assertFalse(record["production_acceptance"])
        self.assertEqual([step["directory"] for step in record["restores"]], ["restore-1", "restore-2"])
        self.assertEqual(record["restores"][0]["semantic_sha256"], record["restores"][1]["semantic_sha256"])
        self.assertEqual(record["file_report_sha256"], sha256((work / "file-report.json").read_bytes()).hexdigest())
        self.assertEqual(calls, [
            ("prepare", replay._CASES["C01"]), ("baseline", replay._CASES["C01"]),
            ("FILE upload", "multimodal_corpus.py"),
            ("restore-1", "multimodal_corpus.py"), ("restore-1", replay._CASES["C01"]),
            ("restore-2", "multimodal_corpus.py"), ("restore-2", replay._CASES["C01"]),
        ])
        with patch.object(replay, "_invoke") as blocked:
            with self.assertRaises(FileExistsError):
                replay.replay_case("C01", self.source, work, space=self.space,
                                   worker_origins=("https://fixture.invalid",))
            blocked.assert_not_called()

    @patch.dict(os.environ, {"PANGROVA_URL": "https://fixture.invalid", "PANGROVA_TOKEN": "test-only"})
    def test_changed_receipt_restore_or_semantics_never_produce_success_evidence(self):
        variants = ({"changed_report": True}, {"changed_second": True}, {"changed_semantics": True},
                    {"changed_local_receipt": True})
        for index, fault in enumerate(variants):
            work = self.base / f"fault-{index}"
            invoke, calls = self.fixture(**fault)
            with patch.object(replay, "_invoke", side_effect=invoke):
                with self.assertRaises(ValueError):
                    replay.replay_case("C05", self.source, work, space=self.space,
                                       worker_origins=("https://fixture.invalid",))
            self.assertFalse((work / "real-case-evidence.json").exists())
            if index == 0:
                self.assertNotIn(("restore-1", "multimodal_corpus.py"), calls)

    def test_lerobot_original_local_sdk_path_is_not_stage_or_production_claim(self):
        observed = {"source": "legalaspro/so101_pickplace_auto_v1",
                    "revision": "5f6a8322afe3a65ac82388bbdae08f3924e68339",
                    "transport": "installed Pangrova SDK + local TLS fixture", "license": "Apache-2.0",
                    "episodes": [0, 1], "episode_lengths": [621, 617],
                    "frame_ids": [620, 621, 0, 1237, 619, 622],
                    "telemetry_rows": 6, "decoded_rgb_hashes": 12,
                    "ordered_packet_windows": 4, "changed_root_rejected": True}
        with patch.object(replay, "_invoke", return_value=replay._json_bytes(observed)) as invoked:
            path = replay.replay_case("C06", self.source, self.base / "lerobot")
            self.assertEqual(invoked.call_args.args[1].name, "lerobot_real_so101.py")
            record = json.loads(path.read_text())
            self.assertEqual(record["qualification"], "original-source-local-lerobot-sdk-tls")
            self.assertEqual(record["original_semantics"], observed)
            self.assertFalse(record["production_acceptance"])
            self.assertNotIn("stage", record)
            with self.assertRaises(ValueError):
                replay.replay_case("C06", self.source, self.base / "wrong", space=self.space)
            invoked.assert_called_once()

        with patch.object(replay, "_invoke", return_value=replay._json_bytes(observed | {"episodes": [0, 2]})):
            with self.assertRaises(ValueError):
                replay.replay_case("C06", self.source, self.base / "wrong-roster")
            self.assertFalse((self.base / "wrong-roster/real-case-evidence.json").exists())
