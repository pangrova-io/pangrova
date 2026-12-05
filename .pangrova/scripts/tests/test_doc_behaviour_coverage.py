#!/usr/bin/env python3
"""Exercise the documented-behaviour coverage gate against real manifests."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
GATE = ROOT / '.pangrova' / 'scripts' / 'check-doc-behaviour-coverage.py'


def build(root: Path, doc_marker: bool = True, test_marker: bool = True) -> None:
    (root / '.pangrova').mkdir(parents=True, exist_ok=True)
    (root / 'docs').mkdir(parents=True, exist_ok=True)
    (root / 'src/test').mkdir(parents=True, exist_ok=True)
    doc = '# Page\n' + ('<!-- behaviour: sample.behaviour -->\n' if doc_marker else '')
    (root / 'docs/page.md').write_text(doc)
    test = 'class SampleTest {}\n' + ('// behaviour: sample.behaviour\n' if test_marker else '')
    (root / 'src/test/SampleTest.java').write_text(test)
    manifest = {
        'version': 1,
        'behaviours': [{
            'id': 'sample.behaviour',
            'doc': 'docs/page.md',
            'tests': ['src/test/SampleTest.java'],
        }],
    }
    (root / '.pangrova' / 'behaviour-contracts.json').write_text(json.dumps(manifest))


def run(root: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(GATE), '--root', str(root),
         '--manifest', str(root / '.pangrova' / 'behaviour-contracts.json')],
        capture_output=True, text=True)


class BehaviourCoverageGateTest(unittest.TestCase):

    def test_accepts_a_fully_marked_contract(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            build(root)
            result = run(root)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('OK:', result.stdout)

    def test_rejects_a_documentation_page_without_the_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            build(root, doc_marker=False)
            result = run(root)
            self.assertEqual(result.returncode, 1)
            self.assertIn('does not declare the behaviour marker', result.stderr)

    def test_rejects_a_covering_test_without_the_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            build(root, test_marker=False)
            result = run(root)
            self.assertEqual(result.returncode, 1)
            self.assertIn('does not declare the behaviour marker', result.stderr)

    def test_rejects_a_missing_test_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            build(root)
            (root / 'src/test/SampleTest.java').unlink()
            result = run(root)
            self.assertEqual(result.returncode, 1)
            self.assertIn('is missing', result.stderr)

    def test_rejects_an_empty_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            build(root)
            (root / '.pangrova' / 'behaviour-contracts.json').write_text(
                json.dumps({'version': 1, 'behaviours': []}))
            result = run(root)
            self.assertEqual(result.returncode, 1)
            self.assertIn('declares no behaviour', result.stderr)

    def test_repository_manifest_is_satisfied(self):
        result = subprocess.run([sys.executable, str(GATE)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
