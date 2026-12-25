import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

SCRIPT = Path(__file__).with_name("qualification-scope.py")
SPEC = importlib.util.spec_from_file_location("scope", SCRIPT)
SCOPE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SCOPE)
WORKFLOW = "name: SDK\nenv:\n  BASE: original\njobs:\n  producer:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: original build\n  consumer:\n    needs: producer\n"


class QualificationScopeTest(unittest.TestCase):
    def tree(self, name, blob="a"):
        return f"100644 blob {blob * 40}\t{name}\0".encode()

    def test_fingerprint_preserves_build_inputs(self):
        native = self.tree("pangrova-velox/CMakeLists.txt")
        jmh = self.tree(".github/workflows/ci.yml")
        original = SCOPE.fingerprint("full", native + jmh, WORKFLOW)
        changed_schedule_only = WORKFLOW.replace("  producer:\n", "  qualification-scope:\n    runs-on: ubuntu-latest\n  producer:\n    needs: qualification-scope\n    if: needs.qualification-scope.outputs.run == 'true'\n")
        self.assertEqual(original, SCOPE.fingerprint("full", native + self.tree(".github/workflows/ci.yml", "b"), changed_schedule_only))
        self.assertNotEqual(original, SCOPE.fingerprint("full", self.tree("pangrova-velox/CMakeLists.txt", "b") + jmh, WORKFLOW))
        self.assertNotEqual(original, SCOPE.fingerprint("full", native + jmh, WORKFLOW.replace("original build", "new build")))
        self.assertNotEqual(original, SCOPE.fingerprint("full", native + jmh, WORKFLOW.replace("BASE: original", "BASE: different")))
        self.assertEqual(SCOPE.fingerprint("probe", native, WORKFLOW), SCOPE.fingerprint("probe", self.tree("pangrova-velox/CMakeLists.txt", "b"), WORKFLOW))
        self.assertNotEqual(SCOPE.fingerprint("probe", native, WORKFLOW), SCOPE.fingerprint("probe", native + self.tree("pangrova-lance/rust-toolchain.toml"), WORKFLOW))

    def test_receipt_and_observed_actual_producer(self):
        current = {"schema": 1, "run_id": 2, "run_attempt": 1, "repository": "owner/repo", "base": "a"*40,
                   "pr": 10, "fingerprint": "b"*64, "kind": "full", "workflow": SCOPE.WORKFLOWS["full"],
                   "merge": "c"*40, "head": "d"*40}
        prior = {**current, "run_id": 1, "run": True, "merge": "e"*40, "head": "f"*40}
        self.assertTrue(SCOPE.matching_receipt(prior, current, 1, 1))
        for key, value in (("base", "0"*40), ("fingerprint", "1"*64), ("pr", 11), ("run", False), ("run_attempt", 2)):
            self.assertFalse(SCOPE.matching_receipt({**prior, key: value}, current, 1, 1))
        self.assertFalse(SCOPE.observed("full", [{"name": "producer", "status": "completed", "conclusion": "skipped"}]))
        self.assertFalse(SCOPE.observed("full", [{"name": "producer", "status": "in_progress"}]))
        self.assertTrue(SCOPE.observed("full", [{"name": "producer", "steps": [{"name": "Build and seal the actual original Release SDK", "status": "in_progress"}]}]))
        self.assertFalse(SCOPE.observed("probe", [{"name": "Seal test userspace (x86)", "steps": [{"name": "Seal actual Noble userspace and exact JNI witness", "status": "in_progress"}]}]))

    def test_no_duplicate_without_exact_observed_producer(self):
        current = {"schema": 1, "run_id": 2, "run_attempt": 1, "repository": "owner/repo", "base": "a"*40,
                   "pr": 10, "fingerprint": "b"*64, "kind": "full", "workflow": SCOPE.WORKFLOWS["full"],
                   "merge": "c"*40, "head": "d"*40}
        prior = {**current, "run_id": 1, "run": True, "merge": "e"*40, "head": "f"*40}
        prefix = "optional-sdk-input-full-10-" + current["fingerprint"]
        artifact = {"name": prefix + "-1-1", "workflow_run": {"id": 1}}
        run = {"path": current["workflow"], "event": "pull_request", "id": 1, "run_attempt": 1,
               "head_sha": prior["head"], "status": "in_progress"}
        jobs = {"jobs": [{"name": "producer", "steps": [{"name": "Build and seal the actual original Release SDK", "status": "in_progress"}]}]}
        with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "pull_request"}), patch.object(SCOPE, "gh", side_effect=[{"artifacts": [artifact]}, run, jobs]), patch.object(SCOPE, "artifact_receipt", return_value=prior), patch.object(SCOPE, "verify_historical_tree", return_value=True):
            should_run, reason = SCOPE.decide(current, prefix)
            self.assertFalse(should_run)
            self.assertIn("does not qualify", reason)
        with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "pull_request"}), patch.object(SCOPE, "gh", side_effect=[{"artifacts": [artifact]}, run]), patch.object(SCOPE, "artifact_receipt", return_value={**prior, "base": "0"*40}):
            self.assertTrue(SCOPE.decide(current, prefix)[0])
        with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "pull_request"}), patch.object(SCOPE, "gh", side_effect=[{"artifacts": [artifact]}, run]), patch.object(SCOPE, "artifact_receipt", return_value=prior), patch.object(SCOPE, "verify_historical_tree", return_value=False):
            self.assertTrue(SCOPE.decide(current, prefix)[0])
        with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "workflow_dispatch"}):
            self.assertTrue(SCOPE.decide(current, prefix)[0])

    def test_actual_receipt_zip_digest_and_member(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("receipt.json", json.dumps({"schema": 1}))
        data = buffer.getvalue()
        meta = {"id": 17, "size_in_bytes": len(data), "digest": "sha256:" + hashlib.sha256(data).hexdigest()}
        with patch.object(SCOPE, "gh_raw", return_value=data):
            self.assertEqual(SCOPE.artifact_receipt("owner/repo", meta), {"schema": 1})
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                SCOPE.artifact_receipt("owner/repo", {**meta, "digest": "sha256:" + "0"*64})

    def test_historical_merge_is_recomputed_from_actual_git_objects(self):
        with tempfile.TemporaryDirectory() as directory:
            def git(*args):
                return subprocess.check_output(["git", "-C", directory, *args], stderr=subprocess.DEVNULL)
            git("init", "-q", "-b", "main")
            git("config", "user.name", "SDK Fixture")
            git("config", "user.email", "fixture@example.invalid")
            workflow = SCOPE.WORKFLOWS["full"]
            file = Path(directory) / workflow
            file.parent.mkdir(parents=True)
            file.write_text(WORKFLOW)
            git("add", ".")
            git("commit", "-qm", "base")
            base = git("rev-parse", "HEAD").decode().strip()
            git("checkout", "-qb", "pull")
            (Path(directory) / "native-input.txt").write_text("original")
            git("add", ".")
            git("commit", "-qm", "head")
            head = git("rev-parse", "HEAD").decode().strip()
            git("checkout", "-q", "main")
            git("merge", "-q", "--no-ff", "-m", "merge", "pull")
            merge = git("rev-parse", "HEAD").decode().strip()
            digest = SCOPE.fingerprint("full", git("ls-tree", "-r", "-z", merge), WORKFLOW)
            prior = {"kind": "full", "workflow": workflow, "merge": merge, "base": base, "head": head, "fingerprint": digest}
            with patch.object(SCOPE, "git", side_effect=git):
                self.assertTrue(SCOPE.verify_historical_tree(prior))
                self.assertFalse(SCOPE.verify_historical_tree({**prior, "fingerprint": "0"*64}))
                self.assertFalse(SCOPE.verify_historical_tree({**prior, "base": head}))


if __name__ == "__main__":
    unittest.main()
