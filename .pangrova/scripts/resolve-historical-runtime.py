#!/usr/bin/env python3
"""Resolve a reviewed immutable prior-runtime artifact; never use the latest run."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys

SOURCE = 'c45fc83a43efd22dd7f4dcdeb48ade33f9196d55'
LOCK = Path('.pangrova/historical-runtime-lock.json')
KINDS = {'production-image': 'productionImage', 'oss-linked': 'ossLinked'}


def resolve(kind, lock_path, repository, artifact_api):
    if kind not in KINDS:
        raise ValueError('Unknown historical artifact kind')
    if not lock_path.exists():
        return {'build': 'true'}
    lock = json.loads(lock_path.read_text())
    if set(lock) != {'schema', 'sourceCommit', *KINDS.values()} or lock['schema'] != 1 or lock['sourceCommit'] != SOURCE:
        raise ValueError('Invalid historical immutable lock')
    entry = lock[KINDS[kind]]
    if set(entry) != {'runId', 'artifactId', 'artifactName', 'digest'}:
        raise ValueError('Invalid locked artifact fields')
    for key in ('runId', 'artifactId'):
        if type(entry[key]) is not int or entry[key] <= 0:
            raise ValueError('Invalid locked artifact identity')
    if not re.fullmatch(r'historical-' + kind + '-' + SOURCE + r'-[1-9][0-9]*', entry['artifactName']):
        raise ValueError('Invalid historical artifact name')
    if not re.fullmatch(r'sha256:[0-9a-f]{64}', entry['digest']):
        raise ValueError('Invalid historical artifact digest')
    observed = artifact_api(repository, entry['artifactId'])
    if (observed.get('id') != entry['artifactId'] or observed.get('name') != entry['artifactName']
            or observed.get('digest') != entry['digest'] or observed.get('expired') is not False
            or observed.get('workflow_run', {}).get('id') != entry['runId']):
        raise ValueError('Pinned historical artifact no longer matches its immutable seal; requalify exact source')
    return {'build': 'false', 'artifact-id': str(entry['artifactId']), 'run-id': str(entry['runId'])}


def artifact_api(repository, artifact_id):
    if not re.fullmatch(r'[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+', repository):
        raise ValueError('Invalid repository')
    return json.loads(subprocess.check_output(
        ['gh', 'api', f'repos/{repository}/actions/artifacts/{artifact_id}'], text=True))


def main():
    if len(sys.argv) != 2:
        raise SystemExit('Expected historical artifact kind')
    result = resolve(sys.argv[1], LOCK, os.environ['GITHUB_REPOSITORY'], artifact_api)
    with open(os.environ['GITHUB_OUTPUT'], 'a', encoding='utf-8') as output:
        for key, value in result.items():
            output.write(f'{key}={value}\n')


if __name__ == '__main__':
    main()
