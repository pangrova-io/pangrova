"""Exercise path selection with Git and validate per-selector Surefire evidence."""
import os
from pathlib import Path
from runpy import run_path
import subprocess
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
SCOPE = SCRIPTS.parent / "metastore-v17/qualification/select-scope.sh"
VERIFY = run_path(str(SCRIPTS / "verify-surefire-selection.py"))["verify"]
SERVER = {"storage", "authority"}
ALL = SERVER | {"platform", "advisory"}


class ScopeTest(unittest.TestCase):
    def setUp(self):
        space = tempfile.TemporaryDirectory()
        self.addCleanup(space.cleanup)
        self.root = Path(space.name)
        self.git("init", "-q")
        self.git("config", "user.name", "fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("config", "core.hooksPath", "/dev/null")
        self.base = self.commit("pom.xml", "<protobuf.version>4.36.2</protobuf.version>\n")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", self.root, *args], text=True).strip()

    def commit(self, name, text="input"):
        target = self.root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)
        self.git("add", name)
        self.git("commit", "-qm", "fixture")
        return self.git("rev-parse", "HEAD")

    def check(self, before, head, expected, action="synchronize", suite=""):
        out = self.root / "out"
        out.write_text("")
        env = dict(os.environ, GITHUB_OUTPUT=str(out), BEFORE_SHA=before, EXPECTED_SHA=head,
                   EVENT_NAME="workflow_dispatch" if suite else "pull_request", EVENT_ACTION=action, SUITE=suite)
        result = subprocess.run(["bash", SCOPE], cwd=self.root, env=env, capture_output=True, text=True)
        if expected is None:
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("=true", out.read_text())
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertCountEqual(out.read_text().splitlines(), [f"tested-sha={head}"] +
                              [f"{lane}={str(lane in expected).lower()}" for lane in ALL])

    def test_inputs_only_select_consumers(self):
        before = self.base
        for path, jobs in (
                ("notes", set()),
                ("pangrova-server/pangrova-server-coordinator/C.java", {"authority"}),
                ("pangrova-generation/pom.xml", {"authority"}),
                (".pangrova/scripts/build-ci-metaserver.sh", SERVER),
                ("pangrova-file/src/main/java/Example.java", {"authority"}),
                ("pangrova-metastore/pangrova-metastore-client/Client.java", SERVER),
                ("pangrova-metastore/pangrova-metastore-server/crates/meta-storage/src/group.rs", SERVER),
                ("pangrova-metastore/pangrova-metastore-api/Api.java", SERVER),
                ("pangrova-execution/pangrova-execution-api/Auth.java", SERVER),
                ("pangrova-protocol/src/main/proto/meta.proto", SERVER),
                (".pangrova/metastore-v17/qualification/g6/map.json", {"storage"}),
                (".pangrova/metastore-v17/qualification/rust/src/lib.rs", {"platform"}),
                (".pangrova/metastore-v17/qualification/advisory/run.sh", {"advisory"}),
                ("pangrova-lance/rust-toolchain.toml", SERVER | {"platform"}),
                (".pangrova/metastore-v17/qualification/rust/Cargo.lock", ALL - {"authority"}),
                (".github/workflows/metastore-qualification.yml", ALL)):
            head = self.commit(path)
            self.check(before, head, jobs)
            before = head

    def test_large_revision_does_not_truncate_authority(self):
        for index in range(302):
            (self.root / f"note-{index}").touch()
        self.git("add", ".")
        head = self.commit("pangrova-ai/authority.java")
        self.check(self.base, head, {"authority"}, action="ready_for_review")

    def test_move_and_removal_keep_the_old_consumer(self):
        old = ".pangrova/metastore-v17/qualification/rust/fixture"
        start = self.commit(old)
        self.git("mv", old, "notes")
        self.git("commit", "-qm", "move out")
        self.check(start, self.git("rev-parse", "HEAD"), {"platform"})

    def test_readiness_checks_draft_inputs(self):
        draft = self.commit("pangrova-protocol/message.proto")
        final = self.commit("notes")
        self.check(draft, final, set())
        self.check(self.base, final, SERVER, action="ready_for_review")
        self.check("f" * 40, final, None)
        self.check(self.base, draft, None)

    def test_protocol_version_changes_and_invalid_pom(self):
        same = self.commit("pom.xml", "<protobuf.version>4.36.2</protobuf.version>\n<!-- new -->")
        self.check(self.base, same, SERVER)
        changed = self.commit("pom.xml", "<protobuf.version>4.36.3</protobuf.version>")
        self.check(same, changed, SERVER | {"platform"})
        self.check(changed, self.commit("pom.xml", "<bad/>"), None)

    def test_manual(self):
        for job in ALL:
            self.check("", self.base, {job}, suite=job)
        self.check("", self.base, ALL, suite="all")
        self.check("", self.base, None, suite="unknown")


class IsolatedSelectionTest(unittest.TestCase):
    def test_every_requested_class_and_method_needs_current_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def report(name, cases):
                cases = cases.replace("<testcase name=", f'<testcase classname="example.{name}" name=')
                (root / f"TEST-example.{name}.xml").write_text(
                    f'<testsuite name="example.{name}"><properties><property name="pangrova.acceptance.run" '
                    f'value="current"/></properties>{cases}</testsuite>')
            report("First", '<testcase name="ok"/>')
            selection = "First,Second#one+two"
            with self.assertRaises(ValueError):
                VERIFY(root, selection, "current")
            for invalid in ("", '<testcase classname="incorrect" name="two"/>', '<testcase name="two"><skipped/></testcase>',
                            '<testcase name="two"><failure/></testcase>', '<testcase name="wrong"/>',
                            '<testcase name="two"/><testcase name="two"/>'):
                report("Second", '<testcase name="one"/>' + invalid)
                with self.assertRaises(ValueError):
                    VERIFY(root, selection, "current")
            report("Second", '<testcase name="one(Path)"/><testcase name="two"/>')
            with self.assertRaises(ValueError):
                VERIFY(root, selection, "previous")
            VERIFY(root, selection, "current")
