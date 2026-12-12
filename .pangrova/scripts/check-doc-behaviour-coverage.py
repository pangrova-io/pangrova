#!/usr/bin/env python3
"""Fail when a declared documented behaviour has no marking doc section or no covering test.

The repository records behaviour contracts in `.pangrova/behaviour-contracts.json`. Every entry
names one documented behaviour, the page that declares it and the tests that cover it. Both the
page and every covering test must carry the `behaviour: <id>` marker, so a documented promise
cannot drift away from its proof and a test cannot claim a behaviour it does not exercise.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MANIFEST = ROOT / '.pangrova' / 'behaviour-contracts.json'


def marker(behaviour_id: str) -> str:
    return f'behaviour: {behaviour_id}'


def check(root: Path, manifest: Path) -> list[str]:
    problems: list[str] = []
    data = json.loads(manifest.read_text())
    behaviours = data.get('behaviours', [])
    if not behaviours:
        return ['behaviour manifest declares no behaviour']
    seen: set[str] = set()
    tests_total = 0
    for entry in behaviours:
        behaviour_id = entry.get('id', '')
        if not behaviour_id:
            problems.append('behaviour entry without an id')
            continue
        if behaviour_id in seen:
            problems.append(f'{behaviour_id}: duplicate behaviour id')
        seen.add(behaviour_id)
        doc = entry.get('doc', '')
        doc_path = root / doc
        if not doc_path.is_file():
            problems.append(f'{behaviour_id}: documentation {doc} is missing')
        elif marker(behaviour_id) not in doc_path.read_text():
            problems.append(f'{behaviour_id}: {doc} does not declare the behaviour marker')
        tests = entry.get('tests', [])
        if not tests:
            problems.append(f'{behaviour_id}: no covering test declared')
        for test in tests:
            tests_total += 1
            test_path = root / test
            if not test_path.is_file():
                problems.append(f'{behaviour_id}: test {test} is missing')
            elif marker(behaviour_id) not in test_path.read_text():
                problems.append(f'{behaviour_id}: {test} does not declare the behaviour marker')
    if not problems:
        print(f'OK: {len(behaviours)} documented behaviours covered by {tests_total} marked tests')
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', default=str(ROOT))
    parser.add_argument('--manifest', default=str(DEFAULT_MANIFEST))
    arguments = parser.parse_args()
    problems = check(Path(arguments.root), Path(arguments.manifest))
    for problem in problems:
        print(f'ERROR: {problem}', file=sys.stderr)
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main())
