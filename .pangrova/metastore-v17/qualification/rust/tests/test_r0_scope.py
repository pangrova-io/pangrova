"""Qualification selection test only; no native test claim."""
from pathlib import Path
import os
import subprocess
import tempfile
import unittest

SELECTOR = Path(__file__).resolve().parents[1] / "select-r0-scope.sh"


class ScopeTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.git("init", "-q")
        self.git("config", "user.email", "probe@example.invalid")
        self.git("config", "user.name", "Probe")
        self.git("config", "core.hooksPath", "/dev/null")
        self.base = self.commit("pom.xml", "<protobuf.version>4.36.2</protobuf.version>\n")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True).strip()

    def commit(self, filename, content):
        path = self.root / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        self.git("add", filename)
        self.git("commit", "-qm", "fixture")
        return self.git("rev-parse", "HEAD")

    def assert_scope(self, before, expected_sha, expected, action="synchronize", event="pull_request"):
        output = self.root / "scope-output"
        output.write_text("")
        result = subprocess.run(
            ["bash", str(SELECTOR)],
            env={
                **os.environ,
                "EXPECTED_SHA": expected_sha,
                "EVENT_NAME": event,
                "EVENT_ACTION": action,
                "BEFORE_SHA": before,
                "GITHUB_OUTPUT": str(output),
            },
            cwd=self.root,
            capture_output=True,
            text=True,
            check=False,
        )
        if expected is None:
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("selected=true", output.read_text())
        else:
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(f"tested-sha={expected_sha}", output.read_text())
            self.assertIn(f"selected={str(expected).lower()}", output.read_text())

    def test_unrelated(self):
        head = self.commit("unrelated.txt", "file")
        self.assert_scope(self.base, head, False)

    def test_pom_non_protobuf_change(self):
        head = self.commit("pom.xml", "<protobuf.version>4.36.2</protobuf.version>\n<!-- unrelated -->\n")
        self.assert_scope(self.base, head, False)

    def test_pom_protobuf_change(self):
        head = self.commit("pom.xml", "<protobuf.version>4.36.3</protobuf.version>\n")
        self.assert_scope(self.base, head, True)

    def test_probe_change(self):
        head = self.commit(".pangrova/metastore-v17/qualification/rust/src/lib.rs", "test")
        self.assert_scope(self.base, head, True)

    def test_toolchain_change(self):
        head = self.commit("pangrova-lance/rust-toolchain.toml", 'channel = "1.99.0"')
        self.assert_scope(self.base, head, True)

    def test_missing_before(self):
        self.assert_scope("f" * 40, self.base, None)

    def test_ready_includes_earlier_draft_commits(self):
        draft = self.commit(".pangrova/metastore-v17/qualification/rust/Cargo.lock", "changed")
        final = self.commit("notes.md", "unrelated")
        self.assert_scope(draft, final, False)
        self.assert_scope(self.base, final, True, action="ready_for_review")

    def test_manual(self):
        self.assert_scope("", self.base, True, action="", event="workflow_dispatch")

    def test_wrong_checkout(self):
        self.assert_scope(self.base, "a" * 40, None)


if __name__ == "__main__":
    unittest.main()
