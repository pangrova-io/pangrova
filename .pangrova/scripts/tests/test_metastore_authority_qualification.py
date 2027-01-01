"""Prove that the independent metadata report gate rejects incomplete evidence."""

import hashlib
import importlib.util
import io
import os
import subprocess
import tempfile
import textwrap
from pathlib import Path
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "qualify-metastore-authority.py"
SPEC = importlib.util.spec_from_file_location("qualify_metastore_authority", SCRIPT)
QUALIFICATION = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(QUALIFICATION)


class MetaServerAuthorityQualificationTest(unittest.TestCase):
    def test_select_only_requested_consumers(self):
        q = QUALIFICATION
        self.assertEqual(q.selected_suites("true", "false"), {q.CLIENT: q.INTEROP})
        self.assertEqual(q.selected_suites("false", "true"), {q.COORDINATOR: q.AUTHORITY})
        self.assertEqual(q.selected_suites("true", "true"), {q.CLIENT: q.INTEROP, q.COORDINATOR: q.AUTHORITY})
        for invalid in (("false", "false"), ("", "true"), ("true", "yes")):
            with self.assertRaises(ValueError):
                q.selected_suites(*invalid)

    def test_java_receives_only_the_verified_binary_for_this_revision(self):
        root = QUALIFICATION.ROOT
        action = (root / ".github/actions/restore-meta-server/action.yml").read_text()
        script = textwrap.dedent(action.split("      run: |\n", 1)[1])
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp, "meta-runtime/meta-server")
            binary.parent.mkdir()
            binary.write_text("#!/bin/sh\necho 'meta-server 0.0.0'\n")
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            output = Path(tmp, "env")
            env = dict(os.environ, GITHUB_ENV=str(output), GITHUB_SHA=revision,
                       MAVEN_ARGS="-C", RUNNER_TEMP=tmp, EXPECTED=digest,
                       ARTIFACT=f"meta-server-{revision}-1")

            def restore(**overrides):
                return subprocess.run(["bash", "-c", script], cwd=root, env=env | overrides,
                                      capture_output=True, text=True)

            for bad in ({"GITHUB_SHA": "0" * 40}, {"ARTIFACT": "unrelated"}, {"EXPECTED": "0" * 64}):
                result = restore(**bad)
                self.assertNotEqual(result.returncode, 0, (bad, result.stdout, result.stderr))
                self.assertFalse(output.exists())
            result = restore()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(f"MAVEN_ARGS=-C -Dpangrova.meta.server.bin={binary}", output.read_text())

    def test_exact_report_only(self):
        selection = {"pangrova.meta.server.bin": "selected-server"}
        report = (
            '<testsuite name="Owner" tests="2" failures="0" errors="0" skipped="0">'
            '<properties><property name="pangrova.meta.server.bin" value="selected-server"/></properties>'
            '<testcase name="one" classname="Owner"/><testcase name="two" classname="Owner"/>'
            '</testsuite>'
        )
        QUALIFICATION.require_report(io.StringIO(report), "Owner", ("one", "two"), selection)
        for old, new in (
            ('name="two"', 'name="one"'),
            ('name="Owner"', 'name="Wrong"'),
            ('name="two" classname="Owner"/>', 'name="two" classname="Owner"><failure/></testcase>'),
            ('name="two" classname="Owner"/>', 'name="two" classname="Owner"><error/></testcase>'),
            ('</properties>', '<property name="pangrova.meta.server.bin" value="selected-server"/></properties>'),
            ('tests="2"',  'tests="1"'),
            ('skipped="0"', 'skipped="1"'),
            ('errors="0"', 'errors="1"'),
            ('failures="0"', 'failures="1"'),
            ('value="selected-server"', 'value="false"'),
            ('name="two" classname="Owner"/>', 'name="two" classname="Owner"><skipped/></testcase>'),
            ('name="two" classname="Owner"', 'name="two" classname="Other"'),
            ('<testcase name="two" classname="Owner"/>', ''),
        ):
            with self.subTest(old=old, new=new), self.assertRaises(ValueError):
                QUALIFICATION.require_report(io.StringIO(report.replace(old, new)), "Owner", ("one", "two"), selection)
        with self.assertRaises(FileNotFoundError):
            QUALIFICATION.require_report(SCRIPT.with_name("absent-metastore-report.xml"), "Owner", ("one", "two"), selection)


if __name__ == "__main__":
    unittest.main()
