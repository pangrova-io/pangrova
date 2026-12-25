"""Exercise the packaged auxiliary workflow steps without Docker, GitHub or private runners."""

from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
from types import SimpleNamespace
import unittest
from urllib.request import Request

WORKFLOWS = Path(__file__).resolve().parents[3] / '.github/workflows'


def workflow(name):
    return (WORKFLOWS / f'{name}.yml').read_text(encoding='utf-8')


def step(source, title):
    body = source.split(f'      - name: {title}\n', 1)[1].split('        run: |\n', 1)[1]
    return textwrap.dedent(re.split(r'\n {0,9}(?=\S)', body, maxsplit=1)[0])


def inline_python(source, title):
    return step(source, title).split('\n', 1)[1].rsplit('\nPY', 1)[0]


def shell(program, **env):
    return subprocess.run(['bash', '-eo', 'pipefail', '-c', program], capture_output=True,
                          text=True, env={'PATH': os.environ['PATH'], **env})


class TrustedRunnerTest(unittest.TestCase):
    def test_managed_cache_publication_requires_main_before_acquiring_writer_access(self):
        for name in ('native-deps-baseline', 'native-production-cache'):
            with self.subTest(name=name):
                source = workflow(name)
                if name == 'native-production-cache':
                    guard, writer = source.split('  warm:\n', 1)
                    self.assertIn('needs: trusted-ref', writer)
                    self.assertIn('packages: write', writer)
                    self.assertIn('persist-credentials: false', writer)
                    self.assertIn('    concurrency:', writer)
                else:
                    guard, writer = source.split('  warm-linux:\n', 1)
                    linux, macos = writer.split('  warm-macos:\n', 1)
                    for job, child in ((linux, 'linux-release-sdk'), (macos, 'macos-native-sdk')):
                        self.assertIn('needs: trusted-ref', job)
                        self.assertIn(f'uses: ./.github/workflows/{child}.yml', job)
                        self.assertIn('sdk-only: true', job)
                        self.assertIn('persist-credentials: false', workflow(child))
                    # The dependency warmup now publishes same-repository run
                    # artifacts, not a GHCR image. Do not retain registry write access.
                    self.assertNotIn('packages: write', source)
                    linux_sdk = workflow('linux-release-sdk')
                    self.assertNotIn('packages: write', linux_sdk)
                    self.assertIn("steps.lookup.outputs.artifact_id == '' && github.ref == 'refs/heads/main'", linux_sdk)
                    self.assertIn('.workflow_run.head_branch == "main"', linux_sdk)
                    self.assertIn('.workflow_run.repository_id == .workflow_run.head_repository_id', linux_sdk)
                    self.assertIn('digest-mismatch: error', (WORKFLOWS.parents[0] / 'actions/restore-linux-release-sdk/action.yml').read_text())
                self.assertIn('permissions: {}', guard)
                self.assertNotIn('packages: write', guard)
                program = step(source, 'Require the trusted main branch for shared dependency publishing')
                for ref, default, allowed in [('refs/heads/main', 'main', True),
                                              ('refs/heads/topic', 'main', False),
                                              ('refs/tags/main', 'main', False),
                                              ('refs/heads/main', 'other', False)]:
                    result = shell(program, GITHUB_REF=ref, DEFAULT_BRANCH=default)
                    self.assertEqual(allowed, result.returncode == 0, (ref, default, result.stderr))

    def test_production_cache_watches_builder_script_inputs_on_main_only(self):
        cache = workflow('native-production-cache')
        triggers = cache.split('\npermissions:', 1)[0]
        self.assertIn('    branches: [main]', triggers)
        self.assertNotIn('pull_request', triggers)
        self.assertNotIn("'deploy/docker/**'", triggers)
        self.assertNotIn("'pangrova-velox/**'", triggers)
        root = WORKFLOWS.parents[1]
        bake = (root / 'deploy/docker/docker-bake.hcl').read_text(encoding='utf-8')
        target = bake.split('target "native-production-dependencies" {', 1)[1].split('}', 1)[0]
        self.assertIn('target = "builder"', target)
        dockerfile = (root / 'deploy/docker/Dockerfile.native-build').read_text(encoding='utf-8')
        builder = dockerfile.split(' AS builder\n', 1)[1].split('\nFROM ', 1)[0]
        for path in ('deploy/docker/prepare-static-system-sources.sh',
                     'pangrova-velox/bin/materialize-velox-patch.py'):
            with self.subTest(path=path):
                self.assertIn(f'COPY {path} ', builder)
                self.assertIn(f"      - '{path}'", triggers)

    def test_dedicated_fleet_preflight_rejects_invalid_requests_before_queueing(self):
        source = workflow('nightly-tpc-benchmark')
        before, campaign = source.split('\n  benchmark:\n', 1)
        self.assertNotIn('self-hosted', before)
        self.assertNotIn('secrets.', before)
        self.assertNotIn('concurrency:', before)
        self.assertIn('needs: preflight', campaign)
        self.assertIn('group: pangrova-exclusive-tpc-hardware', campaign)
        self.assertIn('cancel-in-progress: false', campaign)
        self.assertIn('persist-credentials: false', campaign)
        self.assertNotIn('secrets.', campaign.split('    steps:', 1)[0])
        self.assertEqual(2, campaign.count('secrets.PANGROVA_BENCHMARK_TOKEN'))
        program = step(source, 'Check benchmark eligibility before acquiring the fleet')
        valid = dict(GITHUB_REF='refs/heads/main', DEFAULT_BRANCH='main', TPC_CONFIG_DIR='/host/private',
                     BENCHMARK='both', SCALE_FACTOR='100', STREAMS='1', PROFILE='ordinary')
        for change in ({}, {'PROFILE': 'tail', 'BENCHMARK': 'tpch'}, {'SCALE_FACTOR': '1000', 'STREAMS': '4'}):
            result = shell(program, **(valid | change))
            self.assertEqual(0, result.returncode, result.stderr)
        for change in ({'GITHUB_REF': 'refs/heads/topic'}, {'TPC_CONFIG_DIR': ''}, {'TPC_CONFIG_DIR': '  '},
                       {'BENCHMARK': 'none'}, {'SCALE_FACTOR': '0'}, {'STREAMS': '0'}, {'PROFILE': 'unknown'},
                       {'PROFILE': 'tail'}, {'PROFILE': 'tail', 'BENCHMARK': 'tpch', 'STREAMS': '4'}):
            with self.subTest(change=change):
                self.assertNotEqual(0, shell(program, **(valid | change)).returncode)


class ReferenceGeneratorTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.env_file = self.root / 'env'
        self.source = workflow('nightly-operator-fuzzer')
        self.validate = inline_python(self.source, 'Validate and record the replay parameters')
        self.verify = inline_python(self.source, 'Verify and summarize the generated tests')

    def invoke(self, program, **inputs):
        return subprocess.run([sys.executable, '-I', '-c', program], cwd=self.root,
                              capture_output=True, text=True, env={'GITHUB_ENV': str(self.env_file), **inputs})

    def test_unsafe_and_unrepresentable_inputs_do_not_reach_the_runner(self):
        runner = step(self.source, 'Run operator fuzzer')
        self.assertNotIn('${{', runner)
        self.assertEqual(1, self.source.count('uses: actions/upload-artifact@'))
        self.assertIn('if-no-files-found: error', self.source)
        for value in ({'SEED': '1\nOVERRIDE=1'}, {'SEED': '$(id)'}, {'MODE': 'fallback'},
                      {'ITERATIONS': '-1'}, {'ITERATIONS': '0'}, {'SEED': str(2**63)},
                      {'MODE': 'all', 'ITERATIONS': str((2**31 - 1) // 6 + 1)}):
            with self.subTest(value=value):
                data = dict(SEED='0', ITERATIONS='1', MODE='operator') | value
                self.assertNotEqual(0, self.invoke(self.validate, **data).returncode)
                self.assertFalse(self.env_file.exists())

    def test_exact_generator_counts_and_replay_identity(self):
        report = self.root / 'fuzzer-results.json'
        for mode, count in [('operator', 10), ('all', 30), ('expression', 5), ('plan', 5)]:
            with self.subTest(mode=mode):
                self.env_file.write_text('')
                result = self.invoke(self.validate, SEED='0', ITERATIONS='5', MODE=mode)
                self.assertEqual(result.returncode, 0, result.stderr)
                values = dict(line.split('=') for line in self.env_file.read_text().splitlines())
                seed = int(values['FUZZER_SEED'])
                self.assertGreater(seed, 0)
                valid = dict(seed=seed, mode=mode, totalPassed=count, totalFailed=0, totalTests=count)
                report.write_text(json.dumps(valid))
                self.assertEqual(self.invoke(self.verify, **values).returncode, 0)
                for change in ({'totalPassed': 0}, {'seed': seed + 1}, {'mode': 'invalid'}, {'totalFailed': 1}):
                    report.write_text(json.dumps(valid | change))
                    self.assertNotEqual(self.invoke(self.verify, **values).returncode, 0)
                report.unlink()
                self.assertNotEqual(self.invoke(self.verify, **values).returncode, 0)


class AttemptPaginationTest(unittest.TestCase):
    def setUp(self):
        source = workflow('diagnose-main-ci')
        program = inline_python(source, 'Summarize the exact failed run attempt')
        self.calls = []
        self.api = 'https://api.example.test/runs/7/attempts/2/jobs?per_page=100'
        self.pages = [{'total_count': 101, 'jobs': [
            {'id': n, 'conclusion': 'success'} for n in range(1, 101)]}]
        namespace = {}
        exec(compile(program, 'diagnose-main-ci.yml', 'exec'), namespace)
        namespace['os'] = SimpleNamespace(environ={'GH_TOKEN': 'fixture'})
        namespace['urllib'] = SimpleNamespace(request=SimpleNamespace(Request=Request, urlopen=self.open_page))
        self.read = namespace['attempt_jobs']
        self.summarize = namespace['summarize']

    def open_page(self, request, timeout):
        self.calls.append(request.full_url)
        return BytesIO(json.dumps(self.pages.pop(0)).encode())

    def test_failure_after_the_first_hundred_jobs_is_included(self):
        self.pages.append({'total_count': 101, 'jobs': [
            {'id': 101, 'conclusion': 'failure', 'name': 'Later job',
             'steps': [{'number': 2, 'name': 'Compile', 'conclusion': 'timed_out'}]}]})
        rows = self.summarize(self.read(self.api))
        self.assertEqual([self.api, self.api + '&page=2'], self.calls)
        self.assertEqual([(101, 'Later job', 'step 2: Compile')], rows['Failing jobs'])

    def test_incomplete_or_duplicate_pages_fail_closed(self):
        for jobs in ([], [{'id': 1}]):
            with self.subTest(jobs=jobs):
                self.pages = [{'total_count': 2, 'jobs': [{'id': 1}]}, {'total_count': 2, 'jobs': jobs}]
                with self.assertRaises(ValueError):
                    self.read(self.api)
