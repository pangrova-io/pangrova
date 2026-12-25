"""Regression tests for validation selection, preserved checks and release wiring."""

import importlib.util
import json
import os
import re
import sys
import textwrap
from pathlib import Path
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / '.pangrova/scripts'
WORKFLOWS = ROOT / '.github/workflows'
SANITIZER_WORKFLOW = WORKFLOWS / 'native-sanitizer.yml'
spec = importlib.util.spec_from_file_location('scope', SCRIPTS / 'ci_change_scope.py')
scope = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scope)


class PerformanceScopeTest(unittest.TestCase):
    def test_docs_and_unrelated_tests_do_not_trigger_performance(self):
        paths = ['README.md', 'pangrova-velox/README.md',
                 'pangrova-worker/src/test/java/example/WorkerTest.java',
                 '.pangrova/scripts/tests/test_gate_policy.py']
        self.assertFalse(scope.needs_performance(paths))

    def test_runtime_dependency_and_benchmark_inputs_trigger_performance(self):
        paths = ['pangrova-parser/src/main/java/example/Parser.java',
                 'pangrova-worker/src/main/resources/worker.yml',
                 'pangrova-worker/src/main/resources/docs/template.md',
                 'pangrova-worker/src/main/java/org/pangrova/docs/DocRenderer.java',
                 'pangrova-velox/test/ExampleTest.cpp',
                 'pangrova-client/pangrova-client-cli/pom.xml',
                 'pangrova-testing/pangrova-testing-benchmark/baseline/jmh.json',
                 'pangrova-testing/pangrova-testing-integration-tests/src/test/java/'
                 'org/pangrova/testing/integration/e2e/performance/SqlLatencyBaselineTest.java',
                 '.github/workflows/ci.yml', '.pangrova/modules.yaml']
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue(scope.needs_performance([path]))

    def test_mixed_diff_and_unknown_inputs_are_conservative(self):
        self.assertTrue(scope.needs_performance(['README.md', 'new-build-input.lock']))
        self.assertFalse(scope.needs_performance([]))


class GitGateTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.git('init', '-q')
        self.git('config', 'user.email', 'gate-test@example.invalid')
        self.git('config', 'user.name', 'Gate Test')
        self.commit_file('README.md', 'base\n')
        self.base = self.git('rev-parse', 'HEAD').strip()

    def git(self, *args):
        return subprocess.check_output(['git', *args], cwd=self.root, text=True,
                                       stderr=subprocess.STDOUT)

    def commit_file(self, name, content='changed\n'):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        self.git('add', name)
        self.git('commit', '-qm', 'fixture')

    def selection(self, base=None):
        return subprocess.run([sys.executable, str(SCRIPTS / 'ci_change_scope.py'),
                               '--base-ref', base or self.base], cwd=self.root,
                              capture_output=True, text=True)

    def selected(self):
        result = self.selection()
        self.assertEqual(result.returncode, 0, result.stderr)
        outputs = dict(line.split('=', 1) for line in result.stdout.splitlines())
        matrix = [json.loads(outputs['linux_native']), *json.loads(outputs['native_matrix'])]
        self.assertEqual(len(matrix), 4 if outputs['native'] == 'true' else 1)
        return {name: outputs[name] for name in ['runtime', 'performance']}

    def test_doc_only_diff_skips_runtime_and_performance(self):
        self.commit_file('pangrova-coordination/pangrova-coordination-control/README.md')
        self.assertEqual(self.selected(), {'runtime': 'false', 'performance': 'false'})

    def test_test_only_diff_retains_correctness(self):
        self.commit_file('pangrova-worker/src/test/java/example/WorkerTest.java')
        self.assertEqual(self.selected(), {'runtime': 'true', 'performance': 'false'})

    def test_production_diff_requires_both(self):
        self.commit_file('pangrova-worker/src/main/java/example/Worker.java')
        self.assertEqual(self.selected(), {'runtime': 'true', 'performance': 'true'})

    def test_deleted_runtime_path_still_requires_checks(self):
        name = 'pangrova-shuffle/shuffle-core/src/main/java/example/Exchange.java'
        self.commit_file(name)
        self.base = self.git('rev-parse', 'HEAD').strip()
        self.git('rm', name)
        self.git('commit', '-qm', 'delete')
        self.assertEqual(self.selected(), {'runtime': 'true', 'performance': 'true'})

    def test_rename_from_runtime_to_docs_still_requires_checks(self):
        name = 'pangrova-worker/src/main/java/example/Worker.java'
        self.commit_file(name)
        self.base = self.git('rev-parse', 'HEAD').strip()
        (self.root / 'docs').mkdir()
        self.git('mv', name, 'docs/retired.md')
        self.git('commit', '-qm', 'rename')
        self.assertEqual(self.selected(), {'runtime': 'true', 'performance': 'true'})

    def test_space_in_runtime_path_is_not_split(self):
        self.commit_file('pangrova-worker/src/main/resources/data files/template.md')
        self.assertEqual(self.selected(), {'runtime': 'true', 'performance': 'true'})

    def test_stacked_pr_uses_target_branch_merge_base_for_scope(self):
        self.git('checkout', '-qb', 'feature-base')
        self.commit_file('pangrova-velox/src/example/Parent.cpp')
        parent = self.git('rev-parse', 'HEAD').strip()
        self.git('checkout', '-qb', 'feature-child')
        self.commit_file('docs/child.md')
        # The parent commit is part of the target branch, not the child's delta.
        child = self.selection(base=parent)
        self.assertEqual(child.returncode, 0, child.stderr)
        outputs = dict(line.split('=', 1) for line in child.stdout.splitlines())
        self.assertEqual([outputs[key] for key in ('runtime', 'native', 'performance')],
                         ['false', 'false', 'false'])
        # Against main the cumulative stack still requires the full matrix.
        cumulative = self.selection(base=self.base)
        self.assertEqual(cumulative.returncode, 0, cumulative.stderr)
        outputs = dict(line.split('=', 1) for line in cumulative.stdout.splitlines())
        self.assertEqual([outputs[key] for key in ('runtime', 'native', 'performance')],
                         ['true', 'true', 'true'])
        # A child runtime change must retain its existing correctness chain.
        self.commit_file('pangrova-query/src/main/java/example/Child.java')
        child = self.selection(base=parent)
        self.assertEqual(child.returncode, 0, child.stderr)
        outputs = dict(line.split('=', 1) for line in child.stdout.splitlines())
        self.assertEqual([outputs[key] for key in ('runtime', 'native', 'performance')],
                         ['true', 'false', 'true'])

    def test_deleted_or_renamed_python_inputs_keep_sdk_validation(self):
        name = 'pangrova-client/pangrova-client-python/README.md'
        self.commit_file(name)
        self.base = self.git('rev-parse', 'HEAD').strip()
        (self.root / 'docs').mkdir()
        self.git('mv', name, 'docs/retired.md')
        self.git('commit', '-qm', 'rename')
        output = self.selection()
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertIn('python_sdk=true', output.stdout)

    def test_missing_base_fails_instead_of_reporting_no_changes(self):
        self.assertNotEqual(self.selection(base='missing-base').returncode, 0)


class StructuralPolicyTest(unittest.TestCase):
    def test_ci_runs_stack_targets_as_ordinary_pull_requests(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        events = workflow.split('\non:\n', 1)[1].split('\nconcurrency:', 1)[0]
        self.assertIn('  workflow_call:', events)
        self.assertIn('  push:\n    branches: [main, develop]', events)
        # Do not restrict PR target branches; stacks can target any feature branch.
        pull_request = events.split('  pull_request:', 1)[1]
        self.assertFalse(re.search(r'^    (branches|branches-ignore|paths|paths-ignore):',
                                   pull_request, re.MULTILINE))
        self.assertNotIn('pull_request_target:', events)
        self.assertIn('if [[ "$GITHUB_EVENT_NAME" == pull_request ]]; then', workflow)
        self.assertIn('BASE_SHA: ${{ github.event.pull_request.base.sha }}', workflow)
        self.assertIn('HEAD_SHA: ${{ github.event.pull_request.head.sha }}', workflow)
        self.assertIn('--base-ref "$BASE_SHA" --head-ref "$HEAD_SHA"', workflow)
        self.assertIn('--full >> "$GITHUB_OUTPUT"', workflow)

    def test_only_pull_request_and_main_push_ci_cancel_in_progress_runs(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        concurrency = workflow.split('\nconcurrency:\n', 1)[1].split('\n\n', 1)[0]
        main_push = "github.event_name == 'push' && github.ref == 'refs/heads/main'"
        namespace = "format('{0}-{1}', github.workflow, github.ref)"
        latest_namespace = "format('{0}-{1}-latest', github.workflow, github.ref)"
        entries = [line.strip() for line in concurrency.splitlines() if line.strip()
                   and not line.lstrip().startswith('#')]
        self.assertEqual([
            'group: ' + '${{ ' + main_push + ' && ' + latest_namespace + ' || ' + namespace + ' }}',
            "cancel-in-progress: " + "${{ github.event_name == 'pull_request' || (" + main_push + ") }}",
        ], entries)

    def test_lightweight_module_checks_always_have_jdk_before_source_parsing(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        lint = workflow.split('  lint:\n', 1)[1].split('\n  static-analysis:', 1)[0]
        steps = lint.split('      - ')
        java = next(step for step in steps if 'actions/setup-java@' in step)
        manifest = next(step for step in steps if 'check-module-manifest.sh' in step)
        tests = next(step for step in steps if 'unittest discover' in step)
        self.assertIn("java-version: '17'", java)
        self.assertNotIn('if:', java)
        self.assertNotIn('if:', manifest)
        self.assertLess(steps.index(java), steps.index(tests))
        self.assertLess(steps.index(java), steps.index(manifest))

    def test_structural_diagnostics_remain_visible_without_blocking_correctness(self):
        config = ET.parse(ROOT / 'config/checkstyle/checkstyle.xml')
        policy = (ROOT / '.pangrova/rules/code-standards.md').read_text()
        for module, maximum in [('FileLength', 800), ('MethodLength', 100),
                                ('CyclomaticComplexity', 15), ('ParameterNumber', 10)]:
            prop = config.find(f'.//module[@name="{module}"]/property[@name="max"]')
            self.assertEqual(int(prop.get('value')), maximum, module)
            self.assertIn(str(maximum), policy)
            severity = config.find(f'.//module[@name="{module}"]/property[@name="severity"]')
            self.assertEqual(severity.get("value"), "warning", module)
        pom = ET.parse(ROOT / "pom.xml")
        ns = {"m": "http://maven.apache.org/POM/4.0.0"}
        self.assertEqual(pom.find(".//m:violationSeverity", ns).text, "error")

    def test_retired_checks_have_no_active_files_or_ci_calls(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        for name in ('check-bom-usage.sh', 'check-doc-staleness.sh', 'adr-grep-check.sh',
                     'plan-stability-check.sh', 'distributed-checklist-check.sh'):
            self.assertFalse((SCRIPTS / name).exists())
            self.assertNotIn(name, workflow)

    def test_layout_check_never_recreates_tool_adapters(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            policy = root / '.pangrova/rules'
            policy.mkdir(parents=True)
            script = root / '.pangrova/setup.sh'
            script.write_text((ROOT / '.pangrova/setup.sh').read_text())
            names = ('architecture', 'code-standards', 'development', 'testing',
                     'build-pipeline', 'ci-gates')
            (root / 'AGENTS.md').write_text(' '.join(f'`{name}.md`' for name in names))
            for name in names:
                (policy / f'{name}.md').write_text(name)
            result = subprocess.run(['bash', str(script), '--check'], capture_output=True)
            self.assertEqual(result.returncode, 0)
            self.assertFalse((root / '.claude').exists())
            self.assertFalse((root / '.qoder').exists())
            (policy / 'unindexed.md').write_text('unindexed')
            result = subprocess.run(['bash', str(script), '--check'], capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b'unindexed.md', result.stderr)
            (policy / 'unindexed.md').unlink()
            (policy / 'testing.md').unlink()
            self.assertNotEqual(subprocess.run(['bash', str(script), '--check'],
                                              capture_output=True).returncode, 0)

    def test_nesting_and_execution_correctness_gates_remain_active(self):
        config = ET.parse(ROOT / 'config/checkstyle/checkstyle.xml')
        for module, maximum in [('NestedIfDepth', 3), ('NestedForDepth', 3), ('NestedTryDepth', 2)]:
            prop = config.find(f'.//module[@name="{module}"]/property[@name="max"]')
            self.assertEqual(int(prop.get('value')), maximum)
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        self.assertRegex(workflow, r'native-runtime,full-regression verify')
        self.assertNotIn('-Pcoverage', workflow)
        self.assertNotIn('diff-coverage-check.sh', workflow)
        static = workflow.split('  static-analysis:\n', 1)[1].split('\n  validation:', 1)[0]
        self.assertIn("if: needs.change-scope.outputs.runtime == 'true'", static)
        steps = (
            "java-version: '21'",
            'python3 .pangrova/scripts/tests/checkstyle-boundaries-test.py',
            "mvn -B -pl '!pangrova-bundle' checkstyle:check",
            "java-version: '17'",
            "mvn -B verify -Pspotbugs-analysis -DskipTests -pl '!pangrova-bundle'",
        )
        for step in steps:
            self.assertEqual(static.count(step), 1)
        self.assertEqual([static.index(step) for step in steps],
                         sorted(static.index(step) for step in steps))
        self.assertNotIn('checkstyle.skip', static)
        self.assertNotIn('spotbugs.skip', static)
        self.assertNotIn('continue-on-error', static)
        summary = config.find('.//module[@name="SummaryJavadoc"]/property[@name="violateExecutionOnNonTightHtml"]')
        self.assertIsNotNone(summary)
        self.assertEqual(summary.get('value'), 'true')
        self.assertIsNone(config.find('.//module[@name="JavadocStyle"]'))
        pom = ET.parse(ROOT / 'pom.xml')
        namespace = {'m': 'http://maven.apache.org/POM/4.0.0'}
        self.assertEqual(pom.find('m:properties/m:maven.compiler.source', namespace).text, '17')
        self.assertEqual(pom.find('m:properties/m:maven.compiler.target', namespace).text, '17')
        profile = pom.find("m:profiles/m:profile[m:id='spotbugs-analysis']", namespace)
        self.assertIsNotNone(profile)
        self.assertEqual(
            [plugin.find('m:artifactId', namespace).text
             for plugin in profile.findall('m:build/m:plugins/m:plugin', namespace)],
            ['spotbugs-maven-plugin'])
        self.assertEqual(
            [goal.text for goal in profile.findall('.//m:goals/m:goal', namespace)], ['check'])

    def test_native_jobs_take_their_toolchain_from_the_verified_action(self):
        action = (ROOT / '.github/actions/setup-native-build/action.yml').read_text()
        self.assertIn('setup-native-build-env.sh --check-tools', action)
        self.assertIn('rustup', action)
        self.assertIn('autoconf', action)
        self.assertIn('llvm', action)
        self.assertIn('Free runner disk space', action)
        self.assertIn('libssl-dev', action)
        self.assertIn('zlib1g-dev', action)
        bootstrap = (ROOT / 'pangrova-velox/bin/setup-native-build-env.sh').read_text()
        self.assertIn('/usr/include/openssl/ssl.h', bootstrap)
        self.assertIn('/usr/include/zlib.h', bootstrap)
        self.assertIn('PANGROVA_CMAKE_BIN', bootstrap)
        self.assertIn('CMAKE_LAUNCHER_FLAGS', bootstrap)
        self.assertIn('ccache', action)
        self.assertIn('install_folly() {', bootstrap)
        self.assertIn(
            '-DCMAKE_PREFIX_PATH=$INSTALL_PREFIX;$libevent_prefix;$HOMEBREW_PREFIX', bootstrap
        )
        self.assertLess(bootstrap.index('install_folly() {'),
                        bootstrap.index('install_velox_deps'))
        asan = (ROOT / 'pangrova-velox/bin/setup-native-asan-env.sh').read_text()
        self.assertIn('PANGROVA_CMAKE_BIN', asan)
        self.assertIn('--check-tools', asan)
        self.assertIn('setup-native-asan-env.sh --check-tools',
                      SANITIZER_WORKFLOW.read_text())
        self.assertIn('20 GB', action)
        for workflow_name in ('native-sanitizer.yml', 'native-platform.yml'):
            workflow = (ROOT / '.github/workflows' / workflow_name).read_text()
            # A whole Velox tree exceeds the 10 GB repository cache limit and a
            # cold build exceeds the runner disk; cache only the install prefixes.
            if workflow_name == 'native-sanitizer.yml':
                self.assertIn('~/.pangrova/velox/deps-install', workflow, workflow_name)
            else:
                self.assertIn('./.github/actions/restore-linux-release-sdk', workflow, workflow_name)
            self.assertIn('~/.cache/ccache', workflow, workflow_name)
            self.assertNotRegex(workflow, r'\n\s+~/\.pangrova/velox\n', workflow_name)
        for workflow_name in ('native-sanitizer.yml', 'native-platform.yml'):
            workflow = (ROOT / '.github/workflows' / workflow_name).read_text()
            matches = list(re.finditer(r'\n  [a-z][a-z0-9-]*:\n', workflow))
            jobs = [workflow[m.end():(matches[index + 1].start() if index + 1 < len(matches)
                                   else len(workflow))] for index, m in enumerate(matches)]
            bootstrapping = [job for job in jobs if 'setup-native-build-env.sh' in job]
            self.assertTrue(bootstrapping, workflow_name)
            for job in bootstrapping:
                self.assertIn('./.github/actions/setup-native-build', job, workflow_name)
                self.assertNotRegex(job, r'apt-get install|brew install cmake', workflow_name)

    def test_native_failures_publish_the_complete_log_tail(self):
        workflow = ((ROOT / '.github/workflows/ci.yml').read_text() +
                    (ROOT / '.github/workflows/native-platform.yml').read_text())
        self.assertNotIn("awk 'length {print \"::error::\"", workflow)
        action = (ROOT / '.github/actions/run-native-step/action.yml').read_text()
        self.assertNotIn('report_failure() {', workflow)
        self.assertIn('log: tooling-tests', workflow)
        self.assertIn('tail -n 160 "$log"', action)
        self.assertIn('tail -n 25 "$log"', action)
        self.assertIn('printf "%s%%0A", $0', action)
        self.assertIn("'--- error diagnostics ---'", action)
        self.assertIn('setup-native-build-env.sh', workflow)

    def test_asan_prepares_dependencies_without_building_release_velox(self):
        native = (WORKFLOWS / 'native-platform.yml').read_text().split('  native-build:\n', 1)[1]
        producer, consumer = SANITIZER_WORKFLOW.read_text().split('  native-tests:\n', 1)
        self.assertNotIn('PANGROVA_NATIVE_BUILD_PHASE:', native)
        self.assertIn('command: PANGROVA_NATIVE_BUILD_PHASE=dependencies bash -x', producer)
        self.assertIn('setup-native-asan-env.sh --check-tools', producer)
        self.assertIn('command: PANGROVA_ASAN_CI_PRUNE_RELEASE=1 bash -x', producer)
        self.assertIn('run-native-tests.py --build-dir build-${{ inputs.name }}', consumer)
        bootstrap = (ROOT / 'pangrova-velox/bin/setup-native-build-env.sh').read_text()
        self.assertIn('dependencies|velox) build_velox ;;', bootstrap)

    def test_asan_stages_require_verified_same_run_dependencies(self):
        caller = (WORKFLOWS / 'ci.yml').read_text().split('  native-asan:\n', 1)[1]
        caller = caller.split('  jmh-benchmarks:\n', 1)[0]
        self.assertIn('uses: ./.github/workflows/native-sanitizer.yml', caller)
        producer, consumer = SANITIZER_WORKFLOW.read_text().split('  native-tests:\n', 1)
        self.assertIn("if: inputs.name == 'asan'", producer)
        self.assertIn('linux-asan-stage.sh pack', producer)
        self.assertIn('if-no-files-found: error', producer)
        self.assertNotIn('prepare-native-java-fixture', producer)
        self.assertIn('needs: asan-dependencies', consumer)
        self.assertIn("inputs.name == 'asan' && needs.asan-dependencies.result == 'success'", consumer)
        self.assertIn("inputs.name == 'ubsan' && needs.asan-dependencies.result == 'skipped'", consumer)
        self.assertIn('digest-mismatch: error', consumer)
        self.assertLess(consumer.index('linux-asan-stage.sh restore'), consumer.index('CMake configure'))
        self.assertIn('name: linux-asan-dependencies', producer)
        self.assertIn('name: linux-asan-dependencies', consumer)

    def test_native_configure_build_and_tests_publish_filtered_diagnostics(self):
        platform = (WORKFLOWS / 'native-platform.yml').read_text()
        sanitizer = SANITIZER_WORKFLOW.read_text()
        action_path = ROOT / '.github/actions/run-native-step/action.yml'
        action = action_path.read_text()
        # Every actual native diagnostic step is mandatory and remains individually identifiable.
        # The pinned OSS component is additional coverage, not a replacement for any old stage.
        expected = {
            'Build canonical prerequisite packages': (
                'macos-native-core', 'macOS Native prerequisite build failed',
                'PANGROVA_NATIVE_BUILD_PHASE=dependencies bash pangrova-velox/bin/setup-native-build-env.sh'),
            'Build Velox and Arrow Flight from verified prerequisites': (
                'macos-native-sdk', 'macOS Native SDK build failed',
                'SKIP_DEPS=1 PANGROVA_NATIVE_BUILD_PHASE=prepared-velox bash pangrova-velox/bin/setup-native-build-env.sh'),
            'Setup native build environment': (
                'native-setup', 'Native setup failed',
                '# macOS already verified both outputs on this runner.\n'
                'export SKIP_DEPS=1 SKIP_VELOX=1\n'
                'bash -x ./pangrova-velox/bin/setup-native-build-env.sh'),
            'Build required Lance C FFI': (
                'native-lance', 'Lance FFI build failed',
                'bash -x ./pangrova-lance/bin/build-lance-ffi.sh'),
            'CMake configure': (
                'native-configure', 'CMake configure failed',
                'source ~/.pangrova/env.sh\ncmake --preset dev-release'),
            'Qualify pinned Native OSS SDK component': (
                'native-oss-sdk', 'Native OSS component qualification failed',
                'cmake --build build --target pangrova_oss_range_qualification'),
            'CMake build': (
                'native-build', 'Native CMake build failed', 'cmake --build build --target all'),
            'Run native tests (GTest via CTest)': (
                'native-tests', 'Native tests failed',
                'python3 bin/run-native-tests.py --prepared-java "$RUNNER_TEMP/native-java-fixture" '
                '-- --output-junit test-results.xml'),
            'Build independently linked Native OSS qualification': (
                'native-oss-linked-qualification', 'Native OSS linked qualification failed',
                'source ~/.pangrova/env.sh\ncmake --preset dev-release -DPANGROVA_LINK_OSS_READER=ON\n'
                'cmake --build build --target pangrova_native'),
        }
        # The same-run preparation action retains the original diagnostic
        # commands. Normalize its step indentation for one exact inventory.
        macos = (ROOT / '.github/actions/prepare-macos-native-sdk/action.yml').read_text()
        canonical, independent = platform.split('\n  native-oss-linked:\n', 1)
        independent = independent.split('\n  native-validation:\n', 1)[0]
        independent_names = {
            'Build required Lance C FFI', 'CMake configure',
            'Qualify pinned Native OSS SDK component', 'Build independently linked Native OSS qualification',
        }
        linked_name = 'Build independently linked Native OSS qualification'
        linux_restore = (ROOT / '.github/actions/restore-linux-release-sdk/action.yml').read_text()
        platform_steps = canonical + '\n' + textwrap.indent(macos, '  ') + '\n' + textwrap.indent(linux_restore, '  ')
        diagnostics = {}
        for step in re.split(r'(?m)^      - name: ', platform_steps)[1:]:
            name, body = step.split('\n', 1)
            if 'uses: ./.github/actions/run-native-step' in body:
                self.assertNotIn(name, diagnostics)
                diagnostics[name] = body
        restore = diagnostics.pop('Restore verified Linux Release SDK')
        self.assertIn('log: linux-sdk-restore', restore)
        self.assertIn('title: Linux Release SDK restore failed', restore)
        self.assertIn('linux-release-sdk-stage.sh restore ', restore)
        self.assertIn('linux-release-sdk-stage.sh restore-cached ', restore)
        self.assertNotIn('continue-on-error', restore)
        producer = (WORKFLOWS / 'linux-release-sdk.yml').read_text()
        cold = producer.split('- name: Build the original Linux Release dependency SDK once', 1)[1].split(
            '- name: Seal actual Linux Release native dependencies', 1)[0]
        self.assertIn('uses: ./.github/actions/run-native-step', cold)
        self.assertIn('log: linux-sdk-setup', cold)
        self.assertIn('command: bash -x ./pangrova-velox/bin/setup-native-build-env.sh', cold)
        self.assertNotIn('continue-on-error', cold)
        self.assertEqual(set(diagnostics), set(expected) - {linked_name})
        self.assertEqual(platform_steps.count('uses: ./.github/actions/run-native-step'), len(expected))
        independent_steps = {}
        for step in re.split(r'(?m)^      - name: ', independent)[1:]:
            name, body = step.split('\n', 1)
            if 'uses: ./.github/actions/run-native-step' in body:
                self.assertNotIn(name, independent_steps)
                independent_steps[name] = body
        self.assertEqual(canonical.count('./.github/actions/restore-linux-release-sdk'), 1)
        self.assertEqual(independent.count('./.github/actions/restore-linux-release-sdk'), 1)
        self.assertEqual(set(independent_steps), independent_names)
        self.assertEqual(independent.count('uses: ./.github/actions/run-native-step'), len(independent_names))
        for name, body in independent_steps.items():
            if name != linked_name:
                expected_body = diagnostics[name]
                for field in ("log", "title", "command"):
                    pattern = rf'(?m)^          {field}: (?:\|\n(?:            .*\n)+|[^\n]+)'
                    self.assertEqual(re.search(pattern, body)[0], re.search(pattern, expected_body)[0])
        diagnostics[linked_name] = independent_steps[linked_name]
        for name, (log, title, command) in expected.items():
            with self.subTest(step=name):
                body = diagnostics[name]
                self.assertIn(f'log: {log}\n', body)
                self.assertIn(f'title: {title}\n', body)
                declared = re.search(r'(?m)^          command: (?:\|\n((?:            .*\n)+)|([^\n]+)\n)', body)
                self.assertIsNotNone(declared)
                executed = (declared.group(1) or declared.group(2)).replace('\\' + '\n', ' ')
                self.assertEqual('\n'.join(' '.join(line.split()) for line in executed.splitlines()), command)
                self.assertNotRegex(body, r'(?m)^\s*continue-on-error:')
        oss = diagnostics['Qualify pinned Native OSS SDK component']
        self.assertRegex(oss, r"(?m)^        if: runner.os == 'Linux'$")
        self.assertIn('working-directory: pangrova-velox', oss)
        self.assertLess(platform.index('name: CMake configure'), platform.index(
            'name: Qualify pinned Native OSS SDK component'))
        self.assertLess(platform.index('name: Qualify pinned Native OSS SDK component'), platform.index(
            'name: Seal actual Native OSS qualification artifacts'))
        self.assertLess(platform.index('name: Upload same-run Native OSS qualification artifacts'), platform.index(
            'name: CMake build'))
        self.assertIn('cp "$RUNNER_TEMP/native-oss-sdk.log" "$artifact/qualification.log"', platform)
        self.assertIn('sha256sum -c SHA256SUMS', platform)
        oss_upload = platform.split('name: Upload same-run Native OSS qualification artifacts', 1)[1].split(
            'name: CMake build', 1)[0]
        self.assertRegex(oss_upload, r"(?m)^        if: runner.os == 'Linux'$")
        self.assertNotRegex(oss_upload, r'(?m)^\s*continue-on-error:')
        self.assertIn('if-no-files-found: error', oss_upload)
        self.assertIn('path: pangrova-velox/build/oss-range-qualification/artifact/', oss_upload)
        self.assertNotIn(linked_name, canonical)
        self.assertIn("!inputs.sdk-only && fromJSON(inputs.platform).name == 'linux-x86_64'", independent)
        self.assertLess(independent.index('name: Qualify pinned Native OSS SDK component'),
                        independent.index('name: Build independently linked Native OSS qualification'))
        linked_upload = platform.split('name: Upload independently linked Native OSS qualification', 1)[1].split(
            '  native-validation:', 1)[0]
        self.assertIn('if-no-files-found: error', linked_upload)
        self.assertIn('native-oss-linked-qualification-linux-x86_64', linked_upload)
        self.assertNotRegex(linked_upload, r'(?m)^\s*continue-on-error:')
        self.assertEqual(sanitizer.count('./.github/actions/restore-linux-release-sdk'), 1)
        for log in ('native-asan-setup', 'native-asan-restore',
                    'native-lance', 'native-sanitizer-configure', 'native-sanitizer-build',
                    'native-sanitizer-tests'):
            self.assertRegex(sanitizer, rf'uses: ./\.github/actions/run-native-step\s+with:\s+log: {log}\b')
        self.assertIn('bash -e -o pipefail -c "$STEP_COMMAND"', action)
        self.assertIn("'--- error diagnostics ---'", action)
        self.assertIn('working-directory: ${{ inputs.working-directory }}', action)
        self.assertIn('log="$RUNNER_TEMP/${LOG_NAME}.log"', action)
        self.assertIn('tee "$log"', action)
        self.assertIn('>> "$GITHUB_STEP_SUMMARY"', action)
        self.assertIn("printf '::error::%s\\n'", action)
        self.assertTrue(action.rstrip().endswith('exit 1'))

    def test_release_keeps_production_abi_and_reuses_tested_macos_artifacts(self):
        release = (ROOT / '.github/workflows/release.yml').read_text()
        native = release.split('  native-build:\n', 1)[1].split('\n  release:', 1)[0]
        self.assertIn('needs: validation', native)
        self.assertIn('name: native-library-${{ matrix.platform.name }}', native)
        self.assertIn('name: pangrova-bundle-${{ matrix.platform.classifier }}', native)
        self.assertEqual(2, native.count("if: runner.os == 'macOS'"))
        self.assertEqual(2, native.count('digest-mismatch: error'))
        self.assertNotIn('setup-native-build-env.sh', native)
        self.assertNotIn('cmake --preset dev-release', native)
        self.assertIn('deploy/docker/Dockerfile.native-build', native)
        self.assertIn('--target output', native)
        docker = (ROOT / 'deploy/docker/Dockerfile.native-build').read_text()
        self.assertIn('-DPANGROVA_PRODUCTION_BUILD=ON', docker)
        self.assertIn('package-native-lib.sh --production', docker)
        self.assertIn('mvn -B -Pnative-runtime -DskipTests', native)
        self.assertIn('package-release.py assemble', native)
        for platform in scope.NATIVE_PLATFORMS:
            self.assertIn(f"name: {platform['name']}\n", native)
            self.assertIn(f"runner: {platform['runner']}\n", native)
            self.assertIn(f"classifier: {platform['classifier']}\n", native)

    def test_daily_tests_exclude_end_to_end_suites(self):
        pom = (ROOT / 'pom.xml').read_text()
        self.assertIn('routing-integration,native-required,performance,e2e', pom)
        self.assertIn('pangrova.e2e.excludedClasses', pom)
        self.assertIn('<exclude>${pangrova.e2e.excludedClasses}</exclude>', pom)
        self.assertIn('"none"', pom)
        base = (ROOT / 'pangrova-testing/pangrova-testing-integration-tests/src/test/java/'
                       'org/pangrova/testing/integration/e2e/SqlE2ETestBase.java').read_text()
        self.assertIn('@E2ETest', base)

    def test_production_regression_retains_same_source_image_identity(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        production = workflow.split('  production-regression:\n', 1)[1].split(
            '\n  tpch-performance:', 1)[0]
        image = workflow.split('  production-image:\n', 1)[1].split('\n  production-regression:', 1)[0]
        normalized = re.sub(r'\s+', ' ', production.replace('\\\n', ' '))
        self.assertIn('IMAGE="$PANGROVA_E2E_IMAGE" SOURCE_COMMIT="$GITHUB_SHA"', image)
        self.assertIn('docker buildx bake --load', image)
        self.assertIn('--set native-build.args.NATIVE_BUILD_JOBS=2', image)
        self.assertIn('docker image save "$PANGROVA_E2E_IMAGE"', image)
        self.assertIn('if-no-files-found: error', image)
        self.assertNotIn('docker buildx', production)
        self.assertIn('docker image load --input', production)
        self.assertIn('digest-mismatch: error', production)
        self.assertIn('needs.production-image.outputs.artifact', production)
        self.assertIn('needs.production-image.outputs.image-id', production)
        self.assertIn('needs.production-image.outputs.image ', production)
        self.assertIn('[[ "$image_id" != "$EXPECTED_IMAGE_ID" || "$revision" != "$GITHUB_SHA" ]]', production)
        self.assertIn("needs.production-image.result == 'success'", production)
        self.assertIn('org.opencontainers.image.revision', production)
        self.assertIn('docker image inspect --format', production)
        runtime_stage = (ROOT / 'deploy/docker/Dockerfile').read_text().rsplit('\nFROM ', 1)[1]
        self.assertIn('ARG SOURCE_COMMIT\n', runtime_stage)
        self.assertIn('org.opencontainers.image.revision="${SOURCE_COMMIT}"', runtime_stage)
        self.assertIn('"PANGROVA_E2E_IMAGE_ID=$image_id"', production)
        self.assertIn('stage-production-regression-native.sh "$PANGROVA_E2E_IMAGE_ID"', normalized)
        self.assertNotIn('pangrova/pangrova:latest', production)
        for property_name, variable in [('pangrova.e2e.image', 'PANGROVA_E2E_IMAGE'),
                                        ('pangrova.e2e.image-id', 'PANGROVA_E2E_IMAGE_ID')]:
            # Capture, full regression and isolated owner suites all require this identity.
            self.assertEqual(production.count(f'-D{property_name}="${variable}"'), 3)

    def test_native_capability_capture_precedes_existing_comparison_gates(self):
        native = (WORKFLOWS / 'native-platform.yml').read_text()
        self.assertLess(native.index('name: CMake build'), native.index('name: Capture actual Native function catalogue'))
        self.assertLess(native.index('name: Retain current-source Native function catalogue'),
                        native.index('name: Run native tests (GTest via CTest)'))
        self.assertNotIn('"$exporter" --catalogue > "$capture/actual-native-catalogue.bin"', native)
        self.assertIn('--inventory "$capture/actual-native-catalogue.bin"', native)
        compare = native.index("name: Compare the unmodified Native catalogue")
        self.assertLess(native.index("name: Retain current-source Native function catalogue"), compare)
        comparison = native[compare:].split("      - name:", 1)[0]
        self.assertIn('native-java-fixture/classpath.txt', comparison)
        self.assertIn('org.pangrova.testing.testkit.function.ActualNativeCatalogue', comparison)
        self.assertIn('"$RUNNER_TEMP/native-catalogue/actual-native-catalogue.bin"', comparison)
        self.assertNotRegex(comparison, r'(?m)^\s*(?:if|continue-on-error):')
        for path in ('main/java/org/pangrova/testing/testkit/function/ActualNativeCatalogue.java',
                     'test/java/org/pangrova/testing/testkit/function/ActualNativeCatalogueTest.java'):
            self.assertTrue(scope.needs_native_checks(['pangrova-testing/pangrova-testing-kit/src/' + path]))
        self.assertIn('--exporter "$exporter" --output "$capture/capture.json"', native)
        workflow = (WORKFLOWS / 'ci.yml').read_text()
        production = workflow.split('  production-regression:\n', 1)[1].split('\n  tpch-performance:', 1)[0]
        self.assertLess(production.index('name: Configure real FILE SQL acceptance'),
                        production.index('name: Capture actual packaged Worker capability handshake'))
        self.assertLess(production.index('name: Retain current-source packaged Worker capability inventory'),
                        production.index('name: Run full regression'))
        self.assertIn('-Dtest=NativeCapabilityHandshakeE2ETest -DfailIfNoTests=true', production)
        self.assertIn('-Dpangrova.e2e.native-inventory-output="$capture/actual-native-capability-inventory.bin"', production)
        self.assertNotIn('src/test/resources/capability-contracts/actual-native-capability-inventory.bin', production)
        self.assertIn('mvn -B -Pnative-runtime,full-regression verify', production)
        self.assertNotIn('continue-on-error', production)

    def test_production_regression_stages_the_separate_shuffle_executable(self):
        dockerfile = (ROOT / 'deploy/docker/Dockerfile').read_text()
        self.assertIn('pangrova-shuffle/pangrova-shuffle-service,', dockerfile)
        self.assertIn('shuffle_exec=(pangrova-shuffle/pangrova-shuffle-service/target/'
                      'pangrova-shuffle-service-*-exec.jar)', dockerfile)
        self.assertIn('cp "${shuffle_exec[0]}" /dist/lib/shuffle/', dockerfile)
        stage = (ROOT / '.pangrova/scripts/stage-production-regression-native.sh').read_text()
        self.assertIn('RUN bin/pangrova-shuffle.sh --help', dockerfile.split('USER pangrova', 1)[1])
        self.assertIn('mv -- "$native_stage/lib/shuffle" "$native_stage/shuffle"', stage)
        self.assertIn('${#shuffle_jars[@]} -eq 1', stage)
        self.assertIn('deploy/docker/freeze-runtime.py" "$native_stage" true', stage)
        freeze = (ROOT / 'deploy/docker/freeze-runtime.py').read_text()
        self.assertIn('inventory.append(role_dir / "classpath.list")', freeze)
        self.assertIn('inventory.extend(jars)', freeze)
        self.assertIn('inventory.extend(private)', freeze)
        self.assertIn('inventory.extend(shuffle)', freeze)

    def test_production_cache_uses_the_canonical_dependency_stage_and_trusted_writer(self):
        workflow = (WORKFLOWS / 'ci.yml').read_text()
        image = workflow.split('  production-image:\n', 1)[1].split('  production-regression:', 1)[0]
        publisher = (WORKFLOWS / 'native-production-cache.yml').read_text()
        cache_tag = 'build-cache:linux-amd64-v1'
        self.assertIn(cache_tag, image)
        self.assertIn(cache_tag, publisher)
        self.assertIn('packages: read', image)
        self.assertNotIn('cache-to', image)
        self.assertIn('native-build.cache-from=type=registry', image)
        self.assertIn("if: github.ref == 'refs/heads/main'", publisher)
        self.assertIn('packages: write', publisher)
        self.assertIn('native-production-dependencies.args.NATIVE_BUILD_JOBS=2', publisher)
        self.assertIn('native-production-dependencies.cache-to=type=registry', publisher)
        bake = (ROOT / 'deploy/docker/docker-bake.hcl').read_text()
        target = bake.split('target "native-production-dependencies" {', 1)[1].split('}', 1)[0]
        self.assertIn('inherits = ["native-build"]', target)
        self.assertIn('target = "builder"', target)
        self.assertIn('output = ["type=cacheonly"]', target)

    def test_java_jobs_only_wait_for_the_native_platform_that_produces_their_fixtures(self):
        workflow = (WORKFLOWS / 'ci.yml').read_text()
        jobs = dict(re.findall(r'^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)',
                               workflow.split('\njobs:\n', 1)[1], re.MULTILINE | re.DOTALL))
        self.assertIn("needs.change-scope.outputs.linux_native", jobs['linux-native'])
        self.assertIn("needs.change-scope.outputs.native == 'true'", jobs['native-build'])
        self.assertIn('needs: [change-scope, linux-native, iceberg-sdk]', jobs['java-build'])
        regression = jobs['production-regression']
        self.assertIn('needs: [change-scope, iceberg-sdk, linux-native, production-image, python-sdk, historical-production-image, historical-oss-linked]', regression)
        self.assertIn("needs.linux-native.result == 'success'", regression)
        self.assertNotIn('needs.native-sanitizers', regression)
        self.assertIn("'native-build', 'native-sanitizers'", jobs['validation'])

    def test_failed_daily_java_reports_are_retained_without_weakening_gate(self):
        workflow = (WORKFLOWS / 'ci.yml').read_text()
        java = workflow.split('  java-build:\n', 1)[1].split('  production-image:', 1)[0]
        daily, report = java.split('      - name: Retain failed daily Java test reports\n', 1)
        self.assertIn('id: daily-tests', daily)
        self.assertIn("mvn -B verify -Pnative-runtime -pl '!pangrova-bundle'", daily)
        self.assertNotIn('continue-on-error:', daily)
        report = report.split('      - name: Retain same-source CLI', 1)[0]
        self.assertIn("if: failure() && steps.daily-tests.outcome == 'failure'", report)
        self.assertIn('actions/upload-artifact@v7', report)
        self.assertIn('java-daily-failure-jdk-${{ matrix.java }}-attempt-${{ github.run_attempt }}', report)
        self.assertIn("path: '**/target/surefire-reports/'", report)
        self.assertIn('if-no-files-found: warn', report)
        self.assertIn('retention-days: 7', report)

    def test_local_file_acceptance_runs_in_its_own_native_process(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        production = workflow.split('  production-regression:\n', 1)[1].split(
            '\n  tpch-performance:', 1)[0]
        owners = production.split('for suite in ', 1)[1].split('\n          done', 1)[0]
        self.assertIn('LocalGovernedFileSqlE2ETest; do', owners)
        self.assertIn('file_backend=s3', owners)
        self.assertIn('if [[ "$suite" == LocalGovernedFileSqlE2ETest ]]; '
                      'then file_backend=local; fi', owners)
        self.assertIn('-Dpangrova.e2e.file.backend="$file_backend"', owners)
        self.assertIn('-Dpangrova.e2e.excludedGroups=none -Dtest="$suite"', owners)

    def test_production_consumers_install_native_classifier_as_jar(self):
        for path in ('.github/workflows/ci.yml', 'deploy/docker/Dockerfile'):
            with self.subTest(path=path):
                source = (ROOT / path).read_text().replace('\\\n', ' ')
                install = next(line for line in source.splitlines()
                               if 'install:install-file' in line and
                               '-DpomFile=pangrova-bundle/pom.xml' in line)
                self.assertIn('-Dclassifier=', install)
                self.assertIn('-Dpackaging=jar', install)


class PythonScopeTest(unittest.TestCase):
    def test_python_package_examples_docs_and_contract_changes_select_sdk(self):
        paths = [
            'pangrova-client/pangrova-client-python/src/pangrova/client.py',
            'pangrova-client/pangrova-client-python/pyproject.toml',
            'pangrova-client/pangrova-client-python/README.md',
            'pangrova-client/pangrova-client-python/tests/test_flight.py',
            'pangrova-client/pangrova-client-python/acceptance/live.py',
            'examples/python/pangrova-sdk.ipynb',
            'docs/getting-started/clients/python.md',
            'docs/getting-started/clients/python-training.md',
            '.pangrova/scripts/test-python-sdk.sh',
            '.pangrova/scripts/run_python_sdk_contracts.py',
            '.github/workflows/ci.yml',
            'pangrova-protocol/src/main/java/example/QueryStatus.java',
            'pangrova-server/pangrova-server-coordinator/src/main/java/example/Query.java',
            'unknown-build-input.lock',
        ]
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue(scope.needs_python_sdk([path]))
        self.assertFalse(scope.needs_python_sdk([]))
        self.assertFalse(scope.needs_python_sdk(['README.md', 'docs/architecture/overview.md']))

    def test_python_ci_job_is_parallel_and_uses_required_matrix(self):
        workflow = (WORKFLOWS / 'ci.yml').read_text()
        job = workflow.split('  python-sdk:\n', 1)[1].split('  iceberg-sdk:\n', 1)[0]
        self.assertIn("needs: change-scope", job)
        self.assertIn("if: needs.change-scope.outputs.python_sdk == 'true'", job)
        self.assertIn("python-version: ['3.10', '3.12']", job)
        self.assertIn('bash .pangrova/scripts/test-python-sdk.sh', job)
        self.assertNotIn('continue-on-error', job)
        aggregate = workflow.split('  validation:\n', 1)[1]
        self.assertIn('jmh-benchmarks, python-sdk]', aggregate)

class RuntimeScopeTest(unittest.TestCase):
    def test_runtime_gate_changes_select_their_consumers(self):
        for script in ('stage-java-native-test-runtime.sh', 'prepare-e2e-ai-image.py',
                       'record-feature-acceptance.py', 'run-oss-materialized-qualification.sh',
                       'check-native-boundaries.sh', 'check-native-includes.py',
                       'check-jni-declaration-symmetry.py', 'jni-symbol-symmetry.sh'):
            with self.subTest(script=script):
                paths = ['.pangrova/scripts/' + script]
                self.assertTrue(scope.needs_runtime(paths))
                self.assertTrue(scope.needs_native_checks(paths))
                self.assertTrue(scope.needs_python_sdk(paths))

    def test_native_fixture_bootstrap_selects_native_checks(self):
        for path in ('.pangrova/scripts/setup-macos-native-test-docker.sh',
                     '.pangrova/scripts/setup-macos-native-test-docker.yaml',
                     '.pangrova/scripts/linux-asan-stage.sh',
                     '.pangrova/scripts/linux-release-sdk-stage.sh',
                     '.pangrova/scripts/linux-sdk-install-identity.py',
                     '.pangrova/scripts/validate-linux-sdk-archive.py',
                     '.pangrova/scripts/record-native-capability-capture.py'):
            with self.subTest(path=path):
                self.assertTrue(scope.needs_runtime([path]))
                self.assertTrue(scope.needs_native_checks([path]))
                self.assertFalse(scope.needs_performance([path]))

    def test_native_checks_follow_native_inputs_and_java_boundary_owners(self):
        for path in ['pangrova-velox/src/executor/Executor.cpp',
                     'pangrova-worker/src/main/java/example/NativeRuntime.java',
                     'pangrova-protocol/src/main/proto/task.proto',
                     'pangrova-bundle/pom.xml', 'pom.xml',
                     '.mvn/ci-settings.xml',
                     '.github/workflows/ci.yml', 'unknown-build-input.lock']:
            with self.subTest(path=path):
                self.assertTrue(scope.needs_native_checks([path]))
        for path in ['docs/architecture/overview.md',
                     'pangrova-planner/src/main/java/example/Planner.java',
                     'pangrova-parser/src/test/java/example/ParserTest.java',
                     'pangrova-indexing/pangrova-indexing-api/src/main/java/example/Contract.java',
                     'pangrova-client/client-cli/src/main/java/example/Cli.java']:
            with self.subTest(path=path):
                self.assertFalse(scope.needs_native_checks([path]))

    def test_full_event_selects_all_platforms_without_a_diff(self):
        result = subprocess.run([sys.executable, str(SCRIPTS / 'ci_change_scope.py'),
                                 '--full'], capture_output=True, text=True, check=True)
        outputs = dict(line.split('=', 1) for line in result.stdout.splitlines())
        self.assertEqual(outputs['runtime'], 'true')
        self.assertEqual(outputs['native'], 'true')
        self.assertEqual(outputs['performance'], 'false')
        self.assertEqual(outputs['python_sdk'], 'true')
        matrix = [json.loads(outputs['linux_native']), *json.loads(outputs['native_matrix'])]
        self.assertEqual({item['classifier'] for item in matrix},
                         {'linux-x86_64', 'linux-aarch_64', 'osx-x86_64', 'osx-aarch_64'})
        self.assertEqual(matrix[0]['name'], 'linux-x86_64')

    def test_linux_native_and_sanitizers_share_a_pinned_runner_release(self):
        platforms = {item['name']: item['runner'] for item in scope.NATIVE_PLATFORMS}
        runner = platforms['linux-x86_64']
        self.assertRegex(runner, r'^ubuntu-\d+\.\d+$')
        self.assertEqual(platforms['linux-aarch_64'], f'{runner}-arm')
        self.assertEqual(SANITIZER_WORKFLOW.read_text().count(f'    runs-on: {runner}\n'), 2)

    def test_native_fixture_jobs_prepare_java_before_building(self):
        action = (ROOT / '.github/actions/prepare-native-java-fixture/action.yml').read_text()
        steps = ('actions/cache/restore@', '--prepare-java ', 'actions/cache/save@')
        self.assertNotIn('restore-iceberg-sdk', action)
        positions = [action.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))
        native = (WORKFLOWS / 'native-platform.yml').read_text().split('  native-build:\n', 1)[1]
        native = native.split('\n  native-oss-linked:\n', 1)[0]
        sanitizer = SANITIZER_WORKFLOW.read_text().split('  native-tests:\n', 1)[1]
        for start, job in (('native-build', native), ('native-sanitizers', sanitizer)):
            with self.subTest(job=start):
                self.assertEqual(job.count('actions/setup-java@'), 1)
                self.assertLess(job.index('uses: ./.github/actions/prepare-native-java-fixture'),
                                job.index('Restore verified Linux Release SDK'))
                self.assertIn('--prepared-java "$RUNNER_TEMP/native-java-fixture"', job)

    def test_runtime_validation_uses_verified_official_iceberg_release(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        jobs = dict(re.findall(r'^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)',
                               workflow.split('\njobs:\n', 1)[1], re.MULTILINE | re.DOTALL))
        producer = jobs['iceberg-sdk']
        self.assertIn("if: needs.change-scope.outputs.runtime == 'true'", producer)
        self.assertIn('actions/setup-java@', producer)
        self.assertIn('bash .pangrova/scripts/verify-iceberg-release.sh', producer)
        self.assertNotIn('continue-on-error', producer)
        self.assertNotIn('actions/upload-artifact@', producer)
        for name in ('linux-native', 'native-build', 'native-asan', 'native-ubsan', 'java-build', 'static-analysis',
                     'production-image', 'production-regression', 'jmh-harnesses', 'jmh-forks', 'jmh-benchmarks', 'validation'):
            with self.subTest(name=name):
                self.assertIn('iceberg-sdk', re.search(r'^    needs: .*', jobs[name], re.MULTILINE)[0])
        self.assertNotIn('restore-iceberg-sdk', workflow)
        self.assertNotIn('contexts.iceberg-sdk', jobs['production-image'])
        self.assertNotIn('fs.read=$RUNNER_TEMP/pangrova-iceberg-sdk', jobs['production-image'])
        self.assertNotIn('BUILDX_BAKE_ENTITLEMENTS_FS', jobs['production-image'])
        self.assertIn("needs.iceberg-sdk.result == 'success'", jobs['production-regression'])
        docker = (ROOT / 'deploy/docker/Dockerfile').read_text()
        self.assertNotIn('iceberg-sdk-build', docker)
        self.assertNotIn('/pinned-iceberg/', docker)
        self.assertNotIn('gradle-8.14.4', docker)

    def test_hosted_maven_builds_use_one_checksum_enforced_central_mirror(self):
        settings = ET.parse(ROOT / '.mvn/ci-settings.xml').getroot()
        mirrors = settings.findall('{*}mirrors/{*}mirror')
        self.assertEqual(len(mirrors), 1)
        self.assertEqual(mirrors[0].findtext('{*}mirrorOf'), 'central')
        self.assertEqual(mirrors[0].findtext('{*}url'),
                         'https://maven-central.storage-download.googleapis.com/maven2/')
        for workflow in ('ci', 'native-platform', 'native-sanitizer', 'release'):
            contents = (WORKFLOWS / f'{workflow}.yml').read_text()
            self.assertIn('MAVEN_ARGS: -C --global-settings ${{ github.workspace }}/.mvn/ci-settings.xml',
                          contents, workflow)
        ci = (WORKFLOWS / 'ci.yml').read_text()
        self.assertIn('pangrova.args.MAVEN_ARGS=-C --global-settings /build/.mvn/ci-settings.xml', ci)
        dockerfile = (ROOT / 'deploy/docker/Dockerfile').read_text()
        builder, runtime = dockerfile.split('FROM java-build-base AS builder', 1)[1].rsplit('\nFROM ', 1)
        self.assertLess(builder.index('ARG MAVEN_ARGS'), builder.index('RUN --mount=type=cache,target=/root/.m2'))
        self.assertNotIn('MAVEN_ARGS', runtime)

    def test_iceberg_release_has_exact_verified_maven_cohort(self):
        script = (ROOT / '.pangrova/scripts/verify-iceberg-release.sh').read_text()
        lock = (ROOT / '.pangrova/scripts/iceberg-release.sha512').read_text().splitlines()
        modules = ('api', 'common', 'bundled-guava', 'core', 'aws', 'aliyun', 'orc', 'parquet', 'arrow', 'data')
        expected_paths = {f'org/apache/iceberg/iceberg-{m}/1.12.0/iceberg-{m}-1.12.0.{ext}'
                          for m in modules for ext in ('jar', 'pom')}
        self.assertEqual(len(lock), len(expected_paths))
        self.assertEqual({line.split()[1] for line in lock}, expected_paths)
        self.assertTrue(all(re.fullmatch(r'[0-9a-f]{128}', line.split()[0]) for line in lock))
        self.assertIn('mvn -N -B -C -ntp', script)
        self.assertIn('maven-dependency-plugin:3.7.0:get', script)
        self.assertIn('sha512sum --check --strict', script)
        self.assertNotIn('publishToMavenLocal', script)
        self.assertNotIn('git clone', script)
        self.assertIn('<iceberg.version>1.12.0</iceberg.version>', (ROOT / 'pom.xml').read_text())

    def test_pinned_iceberg_aws_sdk_and_runtime_share_one_cohort(self):
        root_pom = (ROOT / 'pom.xml').read_text()
        self.assertIn('<awssdk.version>2.54.17</awssdk.version>', root_pom)
        self.assertIn('<artifactId>iceberg-aws</artifactId>', root_pom)
        connector = (ROOT / 'pangrova-connector/pangrova-connector-iceberg/pom.xml').read_text()
        for artifact in ('iceberg-aws', 's3', 'sts', 'apache5-client', 'netty-nio-client'):
            self.assertIn(f'<artifactId>{artifact}</artifactId>', connector)
        self.assertNotIn('<artifactId>apache-client</artifactId>', connector)

    def test_pinned_iceberg_oss_sdk_and_runtime_share_one_cohort(self):
        parent = ET.parse(ROOT / 'pom.xml').getroot()
        connector = ET.parse(ROOT / 'pangrova-connector/pangrova-connector-iceberg/pom.xml').getroot()
        filesystem = ET.parse(ROOT / 'pangrova-filesystem/pangrova-filesystem-oss/pom.xml').getroot()

        def dependency(pom, section, group, artifact):
            found = [entry for entry in pom.findall(section + '/{*}dependency')
                     if entry.findtext('{*}groupId') == group and entry.findtext('{*}artifactId') == artifact]
            self.assertEqual(len(found), 1, (group, artifact))
            return found[0]

        for group, artifact, prop, pin in (
                ('org.apache.iceberg', 'iceberg-aliyun', 'iceberg.version', '1.12.0'),
                ('com.aliyun.oss', 'aliyun-sdk-oss', 'iceberg-oss-sdk.version', '3.18.5')):
            managed = dependency(parent, '{*}dependencyManagement/{*}dependencies', group, artifact)
            self.assertEqual(parent.findtext('{*}properties/{*}' + prop), pin)
            self.assertEqual(managed.findtext('{*}version'), '${' + prop + '}')
            installed = dependency(connector, '{*}dependencies', group, artifact)
            self.assertIsNone(installed.find('{*}version'), 'The connector must use the managed release')
            self.assertEqual(installed.findtext('{*}scope', 'compile'), 'compile')
            self.assertEqual(installed.findtext('{*}optional', 'false'), 'false')

        # The official Iceberg FileIO needs the v1 SDK. The shared filesystem
        # ships its own v2 provider and must not export v1 to unrelated formats.
        helper = dependency(filesystem, '{*}dependencies', 'com.aliyun.oss', 'aliyun-sdk-oss')
        self.assertEqual(helper.findtext('{*}scope'), 'provided')
        self.assertIsNone(helper.find('{*}version'))

    def test_native_fixture_uses_bounded_maven_transport_backoff(self):
        action = (ROOT / '.github/actions/prepare-native-java-fixture/action.yml').read_text()
        self.assertIn('-Daether.connector.basic.threads=2', action)
        self.assertIn('-Daether.connector.http.retryHandler.count=3', action)
        self.assertIn('-Daether.connector.http.retryHandler.interval=30000', action)
        self.assertIn('-Daether.connector.http.retryHandler.intervalMax=120000', action)
        self.assertEqual(action.count('--prepare-java '), 1)
        self.assertNotIn('continue-on-error', action)

    @staticmethod
    def _cache_steps(section):
        steps = re.split(r'\n      - name: ', section)[1:]
        return {step.split('\n', 1)[0].strip(): step for step in steps
                if 'actions/cache' in step}

    def test_native_dependency_cache_is_layered_and_scoped(self):
        native = (WORKFLOWS / 'native-platform.yml').read_text().split('  native-build:\n', 1)[1]
        producer = (WORKFLOWS / 'linux-release-sdk.yml').read_text()
        stage = (SCRIPTS / 'linux-release-sdk-stage.sh').read_text()
        asan_deps, sanitizer = SANITIZER_WORKFLOW.read_text().split('  native-tests:\n', 1)
        native_caches = self._cache_steps(native)
        sanitizer_caches = self._cache_steps(sanitizer)
        for old in ('Cache dependency archives', 'Cache native dependency prefixes', 'Cache Velox build layer'):
            self.assertNotIn(old, native_caches)
        self.assertIn('Restore source archive cache only for a cold SDK', producer)
        self.assertIn('archive-cache', producer)
        self.assertIn('linux-release-sdk-index-$PLATFORM-$KEY', producer)
        self.assertIn('dependency_identity', stage)
        for path in ('pangrova-velox/dependency-versions.txt', 'pangrova-velox/bin', 'pangrova-velox/patches',
                     'pangrova-protocol/tools/function-contracts', 'execution-selection.json'):
            self.assertIn(path, stage)
        self.assertIn('verify-before', stage)
        self.assertIn('verify-after', stage)
        self.assertIn('digest-mismatch: error', (ROOT / '.github/actions/restore-linux-release-sdk/action.yml').read_text())
        ccache = native_caches['Cache compiler results']
        self.assertIn('${{ github.sha }}', ccache)
        self.assertIn('restore-keys:', ccache)
        self.assertNotIn('patches/*', ccache)
        self.assertIn('inputs.name', sanitizer_caches['Cache compiler results'])
        self.assertIn('-asan-deps-', self._cache_steps(asan_deps)['Cache compiler results'])

    def test_native_cache_saves_are_bound_to_their_completed_stage(self):
        native = (WORKFLOWS / 'native-platform.yml').read_text().split('  native-build:\n', 1)[1]
        cache = self._cache_steps(native)
        compiler_saves = ('Save completed Linux Native compiler results', 'Save completed macOS Native compiler results')
        steps = (
            ('Cache compiler results', compiler_saves[0], 'linux-compiler-cache', 'Linux', 'native-cmake-build'),
            ('Restore macOS Native compiler results', compiler_saves[1], 'macos-native-compiler-cache',
             'macOS', 'native-cmake-build'),
        )
        for restore, save, cache_id, os_name, stage in steps:
            with self.subTest(save=save):
                self.assertIn('uses: actions/cache/restore@v6', cache[restore])
                self.assertIn(f'id: {cache_id}\n', cache[restore])
                self.assertIn('uses: actions/cache/save@v6', cache[save])
                self.assertIn(f"if: success() && runner.os == '{os_name}' && steps.{stage}.outcome == 'success'",
                              cache[save])
                self.assertIn(f"steps.{cache_id}.outputs.cache-hit != 'true'", cache[save])
                self.assertIn(f"key: ${{{{ steps.{cache_id}.outputs.cache-primary-key }}}}", cache[save])
                path_pattern = r'(?m)^          path: ([\s\S]*?)^          key:'
                self.assertEqual(re.search(path_pattern, cache[restore]).group(1),
                                 re.search(path_pattern, cache[save]).group(1))
                self.assertNotIn('always()', cache[save])
        producer = (WORKFLOWS / 'linux-release-sdk.yml').read_text()
        self.assertLess(producer.index('Build the original Linux Release dependency SDK once'),
                        producer.index('Seal actual Linux Release native dependencies'))
        self.assertLess(producer.index('Seal actual Linux Release native dependencies'),
                        producer.index('Upload the exact same-run SDK'))
        self.assertLess(native.index('Restore verified Linux Release SDK'),
                        native.index('Build required Lance C FFI'))
        for name in compiler_saves:
            self.assertLess(native.index('name: CMake build'), native.index(f'name: {name}'))
            self.assertLess(native.index(f'name: {name}'),
                            native.index('name: Compare the unmodified Native catalogue with the checkout contract'))
        self.assertIn('CCACHE_COMPILERCHECK: content', native)
        self.assertIn('pangrova-ccache-${{ runner.os }}-${{ runner.arch }}-baseline-',
                      cache['Cache compiler results'])

    def test_native_cache_admission_on_success_failure_and_fork(self):
        native = (WORKFLOWS / 'native-platform.yml').read_text().split('  native-build:\n', 1)[1]
        cache = self._cache_steps(native)
        compilers = ('Save completed Linux Native compiler results', 'Save completed macOS Native compiler results')
        # A minimal evaluator for the actual four-factor step predicates, not a substitute for hosted cache I/O.
        def admitted(name, runner, status, outcomes, hit):
            condition = re.search(r'(?m)^        if: (.+)$', cache[name]).group(1)
            match = re.fullmatch(
                r"success\(\) && runner\.os == '([^']+)' && steps\.([-\w]+)\.outcome == 'success'"
                r" && steps\.([-\w]+)\.outputs\.cache-hit != 'true'", condition)
            self.assertIsNotNone(match, condition)
            os_name, stage, cache_id = match.groups()
            return status and runner == os_name and outcomes[stage] == 'success' and hit.get(cache_id) != 'true'

        complete = {'native-setup': 'success', 'native-cmake-build': 'success'}
        setup_failed = {'native-setup': 'failure', 'native-cmake-build': 'skipped'}
        compile_failed = {'native-setup': 'success', 'native-cmake-build': 'failure'}
        producer = (WORKFLOWS / 'linux-release-sdk.yml').read_text()
        self.assertIn("github.ref == 'refs/heads/main'", producer)
        self.assertIn('.workflow_run.repository_id == .workflow_run.head_repository_id', producer)
        self.assertIn('[[ "$claimed" == "$artifact" ]]', producer)
        self.assertNotIn('pull_request_target', producer)
        for name, runner in zip(compilers, ('Linux', 'macOS'), strict=True):
            self.assertTrue(admitted(name, runner, True, complete, {}))
            self.assertFalse(admitted(name, runner, False, compile_failed, {}))
            self.assertFalse(admitted(name, 'Windows', True, complete, {}))
            # Comparison/CTest outcomes are intentionally not inputs: publication already occurred.
            self.assertNotRegex(cache[name].split('        uses:', 1)[0],
                                r'native-catalogue|native-tests|pull_request_target')
        ci = (WORKFLOWS / 'ci.yml').read_text()
        header = ci.split('\njobs:', 1)[0]
        self.assertIn('\n  pull_request:\n', header)
        self.assertNotIn('pull_request_target', header)
        self.assertNotIn('packages: write', native)
        self.assertNotIn('cache-mode:', native)
        self.assertIn('persist-credentials: false', native)
        self.assertIn('actions: read', header)

    def test_trusted_native_warmup_tracks_cache_inputs_without_pr_writers(self):
        baseline = (WORKFLOWS / 'native-deps-baseline.yml').read_text()
        triggers = baseline.split('\npermissions:', 1)[0]
        for path in ('pangrova-velox/dependency-versions.txt', 'pangrova-velox/patches/**',
                     'pangrova-velox/bin/**', '.github/actions/setup-native-build/**',
                     '.github/actions/setup-macos-native-cache/**', 'pangrova-protocol/tools/function-contracts/**',
                     'pangrova-protocol/src/main/resources/function-contracts/execution-selection.json'):
            self.assertIn(f"      - '{path}'", triggers)
        self.assertIn('branches: [main]', triggers)
        self.assertNotIn('pull_request', triggers)
        self.assertIn('uses: ./.github/workflows/linux-release-sdk.yml', baseline)
        self.assertIn('CCACHE_COMPILERCHECK: content', (WORKFLOWS / 'linux-release-sdk.yml').read_text())

    def test_native_platform_stage_names_do_not_depend_on_skipped_input_evaluation(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        platform_workflow = (ROOT / '.github/workflows/native-platform.yml').read_text()
        self.assertIn('name: Native Build (${{ matrix.platform.name }})', workflow)
        for job, name in (('macos-native-sdk', 'macOS Native SDK'),
                          ('native-build', 'Build and test'),
                          ('native-validation', 'Require Native build and tests')):
            with self.subTest(job=job):
                self.assertIn(f'  {job}:\n    name: {name}\n', platform_workflow)

    def test_macos_ccache_uses_verified_upstream_archive_before_enabling_launcher(self):
        action = (ROOT / '.github/actions/setup-macos-native-cache/action.yml').read_text()
        cache = action.split('    - name: Provision macOS Native link prerequisites', 1)[0]
        self.assertNotIn('brew ', cache)
        self.assertIn('https://github.com/ccache/ccache/releases/download/v$version/', cache)
        self.assertRegex(cache, r'(?m)^        sha256=[0-9a-f]{64}$')
        stages = ['curl --fail', 'shasum -a 256 --check --status',
                  'tar -xOzf', 'lipo "$tool_dir/ccache" -verify_arch x86_64 arm64', '>> "$GITHUB_PATH"',
                  '"CMAKE_CXX_COMPILER_LAUNCHER=$tool_dir/ccache"']
        self.assertEqual([cache.index(stage) for stage in stages],
                         sorted(cache.index(stage) for stage in stages))

    def test_macos_bounded_stages_preserve_native_test_and_report_gates(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        platform_workflow = (ROOT / '.github/workflows/native-platform.yml').read_text()
        warm, native = platform_workflow.split('  native-build:\n', 1)
        action = (ROOT / '.github/actions/prepare-macos-native-sdk/action.yml').read_text()
        script = (SCRIPTS / 'macos-native-stage.sh').read_text()
        self.assertIn('uses: ./.github/workflows/native-platform.yml', workflow)
        self.assertIn('platform: ${{ toJSON(matrix.platform) }}', workflow)
        self.assertIn('fail-fast: false', workflow)
        stages = (WORKFLOWS / 'macos-native-sdk.yml').read_text()
        self.assertIn("if: fromJSON(inputs.platform).os == 'osx'", warm)
        self.assertIn("uses: ./.github/workflows/macos-native-sdk.yml", warm)
        self.assertIn('needs: [macos-native-sdk, linux-native-sdk]', native)
        self.assertIn("needs.macos-native-sdk.result == 'success'", native)
        core, sdk = stages.split('  sdk:\n', 1)
        self.assertIn('needs: core', sdk)
        self.assertIn("if: needs.core.outputs.cached_sdk_run == ''", sdk)
        for job in (core, sdk, native):
            self.assertIn('runs-on: ${{ fromJSON(inputs.platform).runner }}', job)
            self.assertIn('./.github/actions/setup-native-build', job)
            self.assertIn('./.github/actions/setup-macos-native-cache', job)
            self.assertIn('./.github/actions/prepare-macos-native-sdk', job)
            self.assertLess(job.index('./.github/actions/setup-native-build'),
                            job.index('./.github/actions/prepare-macos-native-sdk'))
        self.assertIn("phase: core", core)
        self.assertIn("phase: sdk", sdk)
        self.assertIn("phase: restore", native)
        self.assertIn("core-artifact-id: ${{ needs.core.outputs.core_artifact_id }}", sdk)
        self.assertIn("sdk-artifact-id: ${{ needs.macos-native-sdk.outputs.sdk_artifact_id }}", native)
        self.assertIn('artifact-ids: ${{ inputs.core-artifact-id }}', action)
        self.assertIn('artifact-ids: ${{ inputs.sdk-artifact-id }}', action)
        self.assertIn('artifact-ids: ${{ inputs.cached-sdk-id }}', action)
        self.assertLess(action.index('macos-native-stage.sh restore-staged core'),
                        action.index('SKIP_DEPS=1 PANGROVA_NATIVE_BUILD_PHASE=prepared-velox'))
        self.assertIn('macos-native-stage.sh restore-staged sdk', action)
        self.assertIn('PANGROVA_NATIVE_BUILD_PHASE=dependencies bash pangrova-velox/bin/setup-native-build-env.sh', action)
        self.assertLess(action.index('Build canonical prerequisite packages'),
                        action.index('Save completed macOS prerequisite compiler results'))
        self.assertLess(action.index('macos-native-stage.sh pack core'),
                        action.index('macos-native-stage.sh verify-local core'))
        self.assertLess(action.index('macos-native-stage.sh verify-local core'),
                        action.index('Upload macOS prerequisite outputs'))
        self.assertLess(action.index('Upload macOS prerequisite outputs'),
                        action.index('SKIP_DEPS=1 PANGROVA_NATIVE_BUILD_PHASE=prepared-velox'))
        self.assertLess(action.index('Build Velox and Arrow Flight from verified prerequisites'),
                        action.index('Save completed macOS SDK compiler results'))
        self.assertLess(action.index('macos-native-stage.sh pack sdk'),
                        action.index('macos-native-stage.sh verify-local sdk'))
        self.assertLess(action.index('macos-native-stage.sh verify-local sdk'),
                        action.index('Upload macOS Native SDK outputs'))
        self.assertLess(action.index('Upload macOS Native SDK outputs'),
                        action.index('Index the retained SDK for compatible runs'))
        self.assertIn('name: macos-core-${{ fromJSON(inputs.platform).name }}', action)
        self.assertIn('name: macos-sdk-${{ fromJSON(inputs.platform).name }}', action)
        self.assertEqual(action.count('if-no-files-found: error'), 4)
        self.assertIn('same_run_identity | diff -u', script)
        self.assertIn('shasum -a 256 -c prefix.sha256', script)
        # The exact complete manifest, not a streaming cmp implementation,
        # is the gate. Both local verification and staged restore fail closed.
        self.assertIn('local_prefix_identity > "$actual" || exit 1', script)
        self.assertIn('zip_longest(expected, actual)', script)
        self.assertIn('if sealed != restored:', script)
        self.assertIn('sys.exit(1)', script)
        local_gate = script.split('if [[ "$operation" == verify-local ]]; then', 1)[1]
        self.assertIn('verify_local_prefix_identity', local_gate)
        restore_gate = script.split('tar -xzpf "$bundle/prefix.tar.gz" -C "$root"', 1)[1]
        self.assertIn('verify_local_prefix_identity', restore_gate)
        self.assertIn('Restored stage members differ from the sealed prefix', restore_gate)
        self.assertIn('verify_outputs', script.split('if [[ "$operation" == verify-local ]]; then', 1)[1])
        self.assertNotIn('continue-on-error', action)
        self.assertLess(native.index('Restore verified Native SDK on the test runner'),
                        native.index('export SKIP_DEPS=1 SKIP_VELOX=1'))
        self.assertLess(native.index('Save completed macOS Native compiler results'),
                        native.index('Run native tests (GTest via CTest)'))
        self.assertLess(native.index('Prepare Docker for macOS Native tests'),
                        native.index('Run native tests (GTest via CTest)'))
        self.assertIn('id: native-tests', native)
        self.assertIn("steps.native-tests.outcome == 'success'", native)
        self.assertIn('test -s pangrova-velox/build/test-results.xml', native)
        self.assertIn("!cancelled() && hashFiles('pangrova-velox/build/test-results.xml') != ''", native)
        self.assertIn('fail-on-error: true', native)
        self.assertNotIn('continue-on-error', native)

    def test_macos_warm_sdk_requires_matching_inputs_and_a_trusted_artifact(self):
        workflow = (WORKFLOWS / 'native-platform.yml').read_text()
        action = (ROOT / '.github/actions/prepare-macos-native-sdk/action.yml').read_text()
        self.assertIn('macos-native-stage.sh cache-key sdk', action)
        self.assertIn('.workflow_run.repository_id == .workflow_run.head_repository_id', action)
        self.assertIn('.workflow_run.head_branch == "main"', action)
        self.assertIn('.github/workflows/ci.yml|.github/workflows/native-deps-baseline.yml', action)
        self.assertIn("steps.cached-sdk.outputs.run == ''", action)
        self.assertIn("inputs.cached-sdk-run != ''", action)
        self.assertIn("name=macos-sdk-index-$PLATFORM-$key", action)
        self.assertIn("github.ref == 'refs/heads/main'", action)
        self.assertIn('macos-native-stage.sh restore-cached sdk', action)
        self.assertIn('digest-mismatch: error', action)
        self.assertLess(action.index('macos-native-stage.sh cache-key sdk'),
                        action.index('macos-native-stage.sh restore-cached sdk'))
        self.assertLess(action.index('macos-native-stage.sh restore-cached sdk'),
                        action.index('Build canonical prerequisite packages'))

        platform_gate = workflow.split('  native-validation:\n', 1)[1]
        self.assertIn('needs: [macos-native-sdk, linux-native-sdk, native-build, native-oss-linked]', platform_gate)
        self.assertIn('!cancelled() && !inputs.sdk-only', platform_gate)
        self.assertIn('[[ "$NATIVE_RESULT" != success ]]', platform_gate)

    def test_macos_docker_boots_before_installing_the_verified_engine(self):
        script = (SCRIPTS / 'setup-macos-native-test-docker.sh').read_text()
        config = (SCRIPTS / 'setup-macos-native-test-docker.yaml').read_text()
        self.assertEqual(len(re.findall(r'^ +docker_digest=[0-9a-f]{64}$', script, re.MULTILINE)), 2)
        self.assertLess(script.index('"$docker_digest" "$docker_archive" | shasum'),
                        script.index('"$lima" start'))
        self.assertLess(script.index('"$lima" start'), script.index('sudo -n tar -xzf -'))
        self.assertLess(script.index('systemd-run --unit=pangrova-docker'), script.index('localhost/_ping'))
        self.assertIn('guestSocket: /var/run/docker.sock', config)
        self.assertIn('system: false', config)
        self.assertIn('user: false', config)
        self.assertNotIn('get.docker.com', script + config)

    def test_dependency_lock_matches_the_bootstrap(self):
        lock = {}
        for line in (ROOT / 'pangrova-velox/dependency-versions.txt').read_text().splitlines():
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            key, value = line.split('=', 1)
            lock[key] = value
        self.assertIn('PANGROVA_DEPENDENCY_BUILD', lock)
        bootstrap = (ROOT / 'pangrova-velox/bin/setup-native-build-env.sh').read_text()
        self.assertIn(f'VELOX_REF="${{VELOX_REF:-{lock["VELOX_REF"]}}}"', bootstrap)
        self.assertIn(f'xxHash/archive/refs/tags/v{lock["XXHASH_VERSION"]}.tar.gz',
                      bootstrap)

    def test_baseline_workflow_warms_the_same_layers(self):
        baseline = (ROOT / '.github/workflows/native-deps-baseline.yml').read_text()
        self.assertIn('schedule:', baseline)
        self.assertIn('push:\n    branches: [main]\n    paths:', baseline)
        self.assertIn('uses: ./.github/workflows/linux-release-sdk.yml', baseline)
        self.assertIn('sdk-only: true', baseline)
        linux, macos = baseline.split('  warm-macos:\n', 1)
        self.assertNotIn('macos-15', linux)
        self.assertIn('uses: ./.github/workflows/macos-native-sdk.yml', macos)
        self.assertIn('sdk-only: true', macos)
        platform = (WORKFLOWS / 'native-platform.yml').read_text()
        sdk, native = platform.split('  native-build:\n', 1)
        action = (ROOT / '.github/actions/prepare-macos-native-sdk/action.yml').read_text()
        self.assertIn('native-deps-${{ fromJSON(inputs.platform).name }}.tar.zst', action)
        self.assertIn("inputs.sdk-only == 'true'", action)
        self.assertIn("if: fromJSON(inputs.platform).os == 'osx'", sdk)
        self.assertIn("sdk-only: ${{ inputs.sdk-only }}", sdk)
        self.assertIn('!cancelled() && !inputs.sdk-only', native)

    def test_dependency_baseline_consumers_require_exact_sdk(self):
        native = (WORKFLOWS / 'native-platform.yml').read_text()
        restore = (ROOT / '.github/actions/restore-linux-release-sdk/action.yml').read_text()
        self.assertNotIn("vars.PANGROVA_NATIVE_DEPS_ARTIFACT == 'true'", native)
        self.assertNotIn("vars.PANGROVA_NATIVE_DEPS_IMAGE == 'ghcr'", native)
        self.assertIn('./.github/actions/restore-linux-release-sdk', native)
        self.assertIn('digest-mismatch: error', restore)
        self.assertIn('PANGROVA_SDK_PRODUCER_RUN', restore)
        self.assertIn('PANGROVA_SDK_PRODUCER_REVISION', restore)
        action = (ROOT / '.github/actions/prepare-macos-native-sdk/action.yml').read_text()
        self.assertIn('name: macos-sdk-${{ fromJSON(inputs.platform).name }}', action)
        self.assertIn('macos-native-stage.sh restore-cached sdk', action)
        self.assertIn('macos-native-stage.sh verify-local sdk', action)

    def test_linux_dependency_sdk_uses_actual_built_prefix_and_system_delta(self):
        baseline = (WORKFLOWS / 'native-deps-baseline.yml').read_text()
        self.assertIn('uses: ./.github/workflows/linux-release-sdk.yml', baseline)
        stage = (SCRIPTS / 'linux-release-sdk-stage.sh').read_text()
        self.assertIn('global=/usr/local', stage)
        self.assertIn('env.sh native-deps velox', stage)
        self.assertIn('install.tar.zst', stage)
        self.assertIn('verify-before', stage)
        self.assertIn('verify-unchanged', stage)
        self.assertIn('verify-after', stage)
        self.assertIn('validate-linux-sdk-archive.py', stage)
        self.assertLess(stage.index('verify-unchanged'), stage.index('sudo tar'))
        self.assertLess(stage.index('SDK system dependency/toolchain mismatch before global activation'), stage.index('sudo tar'))
        self.assertIn('dpkg-query -W', stage)
        self.assertIn('libvelox.a.pangrova-provenance', stage)

    def test_jmh_compares_real_base_and_candidate_measurements(self):
        workflow = (WORKFLOWS / 'ci.yml').read_text()
        producer = workflow.split('  jmh-harnesses:\n', 1)[1].split('  jmh-forks:\n', 1)[0]
        shards = workflow.split('  jmh-forks:\n', 1)[1].split('  jmh-benchmarks:\n', 1)[0]
        aggregate = workflow.split('  jmh-benchmarks:\n', 1)[1].split('  jmh-instability-diagnostics:', 1)[0]
        diagnostic = workflow.split('  jmh-instability-diagnostics:\n', 1)[1].split('  lint:', 1)[0]
        self.assertIn('needs: [change-scope, iceberg-sdk]', producer)
        self.assertIn('EVENT_BASE_SHA: ${{ github.event.pull_request.base.sha }}', producer)
        self.assertIn('EVENT_HEAD_SHA: ${{ github.event.pull_request.head.sha }}', producer)
        self.assertIn('fetch-depth: 0', producer)
        self.assertIn('resolve-jmh-merge-base.sh', producer)
        self.assertIn('ref: ${{ steps.jmh-base.outputs.sha }}', producer)
        self.assertIn('[[ "$(git -C jmh-base rev-parse HEAD)" == "$BASE_SHA" ]]', producer)
        self.assertEqual(producer.count('(cd jmh-base && mvn "${benchmark_args[@]}")'), 1)
        self.assertEqual(producer.count('          mvn "${benchmark_args[@]}"'), 1)
        self.assertNotIn('-Dmaven.test.skip', producer)
        self.assertIn('-am -DskipTests)', producer)
        self.assertIn('python3 "$canonicalizer" "jmh-base/$jar" "$executables/base.jar"', producer)
        self.assertIn('python3 "$canonicalizer" "$jar" "$executables/candidate.jar"', producer)
        self.assertIn('sha256sum "jmh-base/$jar" "$jar"', producer)
        self.assertIn('--prepare-campaign', producer)
        self.assertIn('--shards 12', producer)
        self.assertIn('artifact-id: ${{ steps.harness-artifact.outputs.artifact-id }}', producer)
        self.assertIn('fail-fast: false', shards)
        self.assertIn('shard: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]', shards)
        self.assertIn('["shards"] == 12', shards)
        self.assertIn('artifact-ids: ${{ needs.jmh-harnesses.outputs.artifact-id }}', shards)
        self.assertIn('digest-mismatch: error', shards)
        self.assertIn('--campaign-dir "$executables" --shard-index "$SHARD"', shards)
        self.assertIn('--base "$executables/base.jar" --candidate "$executables/candidate.jar"', shards)
        self.assertIn('--cpu "$cpu" --evidence-dir "$evidence" --java-home "$JAVA_HOME"', shards)
        self.assertIn('--diagnostic-shard', shards)
        self.assertNotIn('diagnose-jmh-aa.py', shards)
        self.assertIn('diagnose-jmh-aa.py', diagnostic)
        self.assertIn('--archived-measurement', diagnostic)
        self.assertIn('--current-identity', diagnostic)
        self.assertIn('needs: [jmh-benchmarks, jmh-harnesses]', diagnostic)
        self.assertIn('continue-on-error: true', diagnostic)
        self.assertIn('cmp "$evidence/shard-diagnostic-report.json"', diagnostic)
        self.assertIn('fromJSON(needs.jmh-benchmarks.outputs.diagnostic-shards)', diagnostic)
        # Exactly the three optional diagnostic-only steps can tolerate errors.
        # Every formal producer, measurement, reconstruction, comparison,
        # qualification and its evidence upload remains fail-closed.
        optional_steps = {
            'Record actual shard input identity (diagnostic only)',
            'Record exact original shard diagnostic selection (not a qualification)',
            'Select independent diagnostic shards (not a qualification)',
        }
        actual_optional = set()
        for job in (producer, shards, aggregate):
            chunks = re.split(r'(?m)^      - ', job)
            self.assertNotIn('continue-on-error', chunks[0])
            for step in chunks[1:]:
                if 'continue-on-error' in step:
                    self.assertTrue(step.startswith('name: '))
                    self.assertEqual(step.count('continue-on-error: true'), 1)
                    actual_optional.add(step.splitlines()[0][len('name: '):])
        self.assertEqual(actual_optional, optional_steps)
        self.assertIn('needs: [change-scope, iceberg-sdk, jmh-harnesses, jmh-forks]', aggregate)
        self.assertIn('needs: [iceberg-sdk, jmh-harnesses]', shards)
        self.assertIn('seal-jmh-jdk.py seal', producer)
        self.assertIn('distribution: jdkfile', producer)
        self.assertIn('0b0ac5eab6db6abaec68c9913bcddb31321e5da411c45073d520d9c125e6f7b4', producer)
        self.assertIn('jdk-artifact-id: ${{ steps.jdk-artifact.outputs.artifact-id }}', producer)
        self.assertIn('artifact-ids: ${{ needs.jmh-harnesses.outputs.jdk-artifact-id }}', shards)
        self.assertIn('seal-jmh-jdk.py restore', shards)
        self.assertNotIn('actions/setup-java@', shards)
        self.assertIn('[[ "$BUILD" == success && "$FORKS" == success ]]', aggregate)
        self.assertIn('["shards"] == 12', aggregate)
        self.assertIn('for i in {0..11}', aggregate)
        self.assertIn('--aggregate-campaign --evidence-dir target/jmh', aggregate)
        for chunk in (producer, shards, aggregate):
            for arg in ('--run-id "$GITHUB_RUN_ID"', '--run-attempt "$GITHUB_RUN_ATTEMPT"',
                        '--candidate-sha "$GITHUB_SHA"', '--base-sha "$BASE_SHA"',
                        '--event-base-sha "$EVENT_BASE_SHA"', '--event-head-sha "$EVENT_HEAD_SHA"'):
                self.assertIn(arg, chunk)
        paired = (ROOT / 'pangrova-testing/pangrova-testing-benchmark/scripts/run-jmh-paired.py').read_text()
        self.assertIn('CASE_COUNT = 36', paired)
        self.assertIn('"-f", "1", "-wi", "2", "-i", "3", "-t", "1", "-foe", "true"', paired)
        self.assertIn('"-jvmArgsAppend", "-Xms512m -Xmx512m"', paired)
        self.assertIn('record-jmh-resources.py', paired)
        self.assertIn('PHASES = ("phase1-base", "phase2-candidate", "phase3-candidate", "phase4-base")', paired)
        self.assertIn('target/jmh/candidate.json target/jmh/base.json 0.10', aggregate)
        self.assertIn('--harnesses "$RUNNER_TEMP/jmh-executables/candidate.jar"', aggregate)
        self.assertIn('--evidence-dir target/jmh --require-campaign', aggregate)
        self.assertIn('path: target/jmh/', aggregate)
        for chunk in (producer, shards, aggregate):
            for step in chunk.split('      - ')[1:]:
                if '        run: |\n' in step:
                    script = step.split('        run: |\n', 1)[1]
                    script = script.split('\n      - ', 1)[0]
                    subprocess.run(['bash', '-n'], input=textwrap.dedent(script), text=True, check=True)

    def test_jmh_base_is_verified_against_the_real_merge_graph(self):
        with tempfile.TemporaryDirectory() as repo:
            def git(*args):
                return subprocess.check_output(['git', '-C', repo, *args], text=True).strip()

            git('init', '-q', '-b', 'main')
            git('config', 'user.name', 'Fixture')
            git('config', 'user.email', 'fixture@example.invalid')
            git('commit', '--allow-empty', '-qm', 'base')
            event_base = git('rev-parse', 'HEAD')
            git('checkout', '-qb', 'pull')
            git('commit', '--allow-empty', '-qm', 'head')
            event_head = git('rev-parse', 'HEAD')
            git('checkout', '-q', 'main')
            git('commit', '--allow-empty', '-qm', 'base moved')
            actual_base = git('rev-parse', 'HEAD')
            git('merge', '--no-ff', '-qm', 'synthetic merge', 'pull')
            merge = git('rev-parse', 'HEAD')

            def resolve(candidate, base, head):
                return subprocess.run(
                    ['bash', str(SCRIPTS / 'resolve-jmh-merge-base.sh'), candidate, base, head],
                    cwd=repo, text=True, capture_output=True, check=False,
                )

            for base in (event_base, actual_base):
                result = resolve(merge, base, event_head)
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertEqual(actual_base, result.stdout.strip())
            for bad in ((merge, event_head, event_head), (merge, event_base, event_base),
                        (actual_base, event_base, event_head), ('HEAD', event_base, event_head)):
                self.assertNotEqual(0, resolve(*bad).returncode)
            git('checkout', '-q', '--detach', actual_base)
            self.assertNotEqual(0, resolve(actual_base, event_base, event_head).returncode)

    def test_docs_policy_website_and_gate_tools_use_lightweight_checks(self):
        paths = ['AGENTS.md', '.pangrova/rules/testing.md', '.pangrova/setup.sh',
                 'docs/architecture/overview.md', 'pangrova-velox/README.md',
                 'website/src/pages/index.tsx', 'website/pnpm-lock.yaml',
                 '.pangrova/scripts/check-spi-annotations.sh',
                 '.pangrova/scripts/tests/test_gate_policy.py',
                 '.github/workflows/deploy-website.yml', '.github/ISSUE_TEMPLATE/bug.yml']
        for path in paths:
            with self.subTest(path=path):
                self.assertFalse(scope.needs_runtime([path]))
                self.assertFalse(scope.needs_performance([path]))

    def test_runtime_tests_resources_dependencies_and_unknown_inputs_are_conservative(self):
        paths = ['pangrova-velox/test/ExampleTest.cpp',
                 'pangrova-worker/src/main/resources/docs/template.md',
                 'pangrova-worker/src/test/resources/docs/fixture.md',
                 'pangrova-client/pangrova-client-cli/pom.xml',
                 '.pangrova/scripts/proto-descriptors/canonical-v2.descriptor',
                 '.pangrova/scripts/proto-descriptors/canonical-v2.semantic.txt',
                 '.pangrova/scripts/ProtoDescriptorManifest.java',
                 '.pangrova/scripts/proto-descriptor-diff.sh',
                 '.pangrova/scripts/tests/proto-descriptor-semantic-test.sh',
                 '.pangrova/scripts/stage-production-regression-native.sh',
                 '.pangrova/scripts/macos-native-stage.sh',
                 '.pangrova/scripts/verify-iceberg-release.sh',
                 '.pangrova/scripts/iceberg-release.sha512',
                 '.pangrova/scripts/ci_change_scope.py', '.pangrova/modules.yaml',
                 '.github/workflows/ci.yml', '.github/workflows/release.yml',
                 '.github/actions/new-runtime-action/action.yml',
                 '.github/workflows/new-runtime-build.yml',
                 'config/checkstyle/checkstyle.xml', 'new-build-input.lock']
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue(scope.needs_runtime([path]))
        self.assertTrue(scope.needs_runtime(['README.md', 'new-build-input.lock']))
        self.assertFalse(scope.needs_runtime([]))


class WorkflowPolicyTest(unittest.TestCase):
    def setUp(self):
        self.workflow = (ROOT / '.github/workflows/ci.yml').read_text()

    def test_owner_mixed_dataset_methods_run_once_on_the_frozen_image(self):
        # Surefire rewrites TEST-<suite>.xml for each Maven invocation. Keep
        # independent mapped methods in a single class selector, not separate runs.
        section = self.workflow.split("      - name: Run isolated Native runtime owner E2E", 1)[1]
        section = section.split("      - name: Record owner image feature evidence", 1)[0]
        suite = "IndependentMixedPhysicalDatasetE2ETest"
        methods = (
            "exactIcebergAndLanceMembersReopenAcrossIndependentNativeProcesses",
            "exactPaimonAppendAndLanceMembersReopenAcrossIndependentNativeProcesses",
            "threeFormatSnapshotRetainsEqualValuesFromSeparateCatalogs",
            "threeFormatMaterializationRetainsTheOriginalSelections",
            "threeFormatGroupedMaterializationUsesRetainedShuffleProducers",
        )
        selectors = re.findall(r"'(IndependentMixedPhysicalDatasetE2ETest#[^']+)'", section)
        self.assertEqual(len(selectors), 1)
        self.assertCountEqual(selectors[0].split("#", 1)[1].split("+"), methods)
        self.assertEqual(section.count(suite), 1)
        for flag in ('-Dtest="$suite"', '-DfailIfNoTests=true', '-Dsurefire.failIfNoSpecifiedTests=true',
                     '-Dpangrova.e2e.local.source-commit="$GITHUB_SHA"',
                     '-Dpangrova.e2e.local.image-provenance="$PANGROVA_LOCAL_STAGE/image-provenance.properties"',
                     '-Dpangrova.e2e.dataset.python="$PANGROVA_TESTED_PYTHON"',
                     '-Dpangrova.acceptance.run="$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-image-owner"'):
            self.assertIn(flag, section)
        source = (ROOT / "pangrova-testing/pangrova-testing-integration-tests/src/test/java/"
                  "org/pangrova/testing/integration/e2e/speculation" / (suite + ".java")).read_text()
        for method in methods:
            self.assertRegex(source, r"@Test\s+void " + re.escape(method) + r"\(")
        ledger = (SCRIPTS / "record-feature-acceptance.py").read_text()
        for method in methods:
            self.assertIn('"' + method + '"', ledger)

    def test_golden_and_wiring_tests_stay_in_selected_maven_suites(self):
        pom = ET.parse(ROOT / 'pom.xml')
        ns = {'m': 'http://maven.apache.org/POM/4.0.0'}
        surefire = pom.find(".//m:plugin[m:artifactId='maven-surefire-plugin']", ns)
        self.assertIn('**/*Test.java', [e.text for e in surefire.findall('.//m:include', ns)])
        self.assertNotIn('plan-stability', (ROOT / 'pangrova-planner/pom.xml').read_text())
        for name in ['TpcdsPlanStabilityTest', 'TpchPlanStabilityTest']:
            source = (ROOT / 'pangrova-planner/src/test/java/org/pangrova/planner/analysis' / f'{name}.java').read_text()
            self.assertIn('.isRegularFile()', source)
            self.assertIn('.isEqualTo(expectedPlan)', source)
        for name in ['SpiReachabilityTest', 'BootstrapReachabilityTest']:
            source = (ROOT / 'pangrova-testing/pangrova-testing-integration-tests/src/test/java/'
                      'org/pangrova/testing/integration/e2e/arch' / f'{name}.java').read_text()
            self.assertNotIn('@Tag(', source)
        e2e = (ROOT / 'pangrova-testing/pangrova-testing-integration-tests/pom.xml').read_text()
        self.assertNotIn('<exclude>', e2e)
        smoke = ROOT / ('pangrova-testing/pangrova-testing-integration-tests/src/test/java/'
                        'org/pangrova/testing/integration/e2e/smoke/ActivationSmokeE2ETest.java')
        self.assertTrue(smoke.is_file())
        self.assertNotIn('Run full E2E and real activation smoke', self.workflow)

    def test_release_waits_for_reusable_validation_and_artifacts_do_not_collide(self):
        release = (ROOT / '.github/workflows/release.yml').read_text()
        self.assertIn('workflow_call:', self.workflow)
        self.assertIn('uses: ./.github/workflows/ci.yml', release)
        preflight = release.split('  release-version:\n', 1)[1].split('  validation:\n', 1)[0]
        validation = release.split('  validation:\n', 1)[1].split('  native-build:\n', 1)[0]
        self.assertIn('package-release.py version-check', preflight)
        self.assertIn('needs: release-version', validation)
        self.assertIn('needs: [native-build, validation]', release)
        self.assertEqual(3, release.count('mode=(--candidate)'))
        self.assertIn('name: release-dist-', release)
        self.assertIn('package-release.py collect', release)
        publish = release.split('  publish:\n', 1)[1]
        self.assertIn("if: github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')", publish)
        self.assertIn('needs: release', publish)
        self.assertIn('sha256sum -c SHA256SUMS', publish)
        self.assertIn('files: release-assets/*', publish)
        self.assertIn('fail_on_unmatched_files: true', publish)
        self.assertIn('workflow_dispatch:', release)
        self.assertNotIn('contents: write', release.split('  publish:\n', 1)[0])
        self.assertNotIn('runner: macos-13', self.workflow + release)

    def test_reference_generator_is_manual_and_no_longer_a_pr_engine_gate(self):
        reference = (ROOT / '.github/workflows/nightly-operator-fuzzer.yml').read_text()
        self.assertIn('workflow_dispatch:', reference)
        self.assertNotIn('schedule:', reference)
        self.assertNotIn('  fuzzer:', self.workflow)

    def test_scheduled_benchmark_requires_provisioned_fleet(self):
        benchmark = (ROOT / '.github/workflows/nightly-tpc-benchmark.yml').read_text()
        self.assertIn("if: github.event_name != 'schedule' || vars.TPC_BENCHMARK_CONFIG_DIR != ''",
                      benchmark)

    def result(self, runtime='false', performance='false', native=None, pr=True, overrides=None,
               python_sdk=None, lance_sdk=None, website='false', absent=()):
        # Execute the workflow's actual final-check program with synthetic GitHub
        # results. This verifies skip/failure semantics without copying its logic.
        final_job = self.workflow.split('  validation:\n', 1)[1]
        program = textwrap.dedent(final_job.split("python3 - <<'PY'\n", 1)[1].rsplit('          PY', 1)[0])
        jobs = {name: {'result': 'success'} for name in
                ['change-scope', 'lint', 'website', 'lance-sdk',
                 'iceberg-sdk', 'static-analysis', 'linux-x86-release-sdk', 'linux-native', 'native-build', 'java-build',
                 'native-sanitizers', 'native-asan', 'native-ubsan',
                 'production-image', 'production-regression', 'historical-production-image', 'historical-oss-linked',
                 'tpch-performance', 'jmh-harnesses', 'jmh-forks', 'jmh-benchmarks', 'python-sdk']}
        jobs['change-scope']['outputs'] = {'runtime': runtime, 'performance': performance, 'website': website,
                                         'native': runtime if native is None else native,
                                         'lance_sdk': str(not pr).lower() if lance_sdk is None else lance_sdk,
                                         'python_sdk': runtime if python_sdk is None else python_sdk}
        for name, result in (overrides or {}).items():
            jobs[name]['result'] = result
        for name in absent:
            jobs.pop(name)
        return subprocess.run([sys.executable, '-c', program], capture_output=True,
                              text=True, env={**os.environ, 'RESULTS': json.dumps(jobs),
                                              'PR_EVENT': str(pr).lower()})

    def test_aggregate_covers_every_direct_job_and_lance_selection(self):
        body, aggregate = self.workflow.split('  validation:\n', 1)
        jobs = re.findall(r'^  ([a-z][a-z0-9-]*):$', body.split('\njobs:\n', 1)[1], re.MULTILINE)
        needs = re.search(r'needs: \[([^\]]+)\]', aggregate).group(1)
        # The sole explicitly non-qualifying job runs after the mandatory
        # benchmark aggregate and cannot delay or supply its result. Every
        # other direct job is still mandatory and checked missing below.
        optional = 'jmh-instability-diagnostics'
        self.assertEqual(jobs.count(optional), 1)
        diagnostic = body.split('  ' + optional + ':\n', 1)[1].split('  lint:', 1)[0]
        self.assertIn('needs: [jmh-benchmarks, jmh-harnesses]', diagnostic)
        self.assertRegex(diagnostic, r'(?m)^    continue-on-error: true$')
        jobs.remove(optional)
        self.assertCountEqual([name.strip() for name in needs.split(',')], jobs)
        self.assertNotIn(optional, aggregate)
        concurrency = body.split('\nconcurrency:\n', 1)[1].split('\nenv:\n', 1)[0]
        main_push = "github.event_name == 'push' && github.ref == 'refs/heads/main'"
        self.assertIn(main_push + " && format('{0}-{1}-latest', github.workflow, github.ref)", concurrency)
        self.assertIn("cancel-in-progress: ${{ github.event_name == 'pull_request' || (" + main_push + ") }}",
                      concurrency)
        self.assertIn(
            "if: ${{ always() && !(cancelled() && github.event_name == 'push' && "
            "github.ref == 'refs/heads/main') }}",
            aggregate,
        )
        for name in jobs:
            with self.subTest(job=name):
                self.assertNotEqual(self.result(runtime='true', performance='true', lance_sdk='true', website='true',
                                                absent=(name,)).returncode, 0)
        for stage in ('jmh-harnesses', 'jmh-forks', 'jmh-benchmarks'):
            for result in ('failure', 'cancelled', 'skipped'):
                self.assertNotEqual(self.result(runtime='true', performance='true',
                                                overrides={stage: result}).returncode, 0)
        for result in ('failure', 'cancelled', 'skipped', 'unexpected'):
            self.assertNotEqual(self.result(runtime='true', lance_sdk='true',
                                            overrides={'lance-sdk': result}).returncode, 0)
        self.assertEqual(self.result(runtime='true', lance_sdk='true').returncode, 0)
        self.assertEqual(self.result(overrides={'lance-sdk': 'skipped'}).returncode, 0)
        self.assertNotEqual(self.result(lance_sdk='').returncode, 0)
        self.assertNotEqual(self.result(runtime='true', native='false', lance_sdk='true').returncode, 0)
        self.assertNotEqual(self.result(runtime='true', pr=False, lance_sdk='false').returncode, 0)
        self.assertNotEqual(self.result(runtime='true', pr=False, performance='').returncode, 0)
        self.assertEqual(self.result(runtime='true', pr=False).returncode, 0)
        for result in ('failure', 'cancelled', 'skipped'):
            with self.subTest(main_result=result):
                self.assertNotEqual(self.result(runtime='true', pr=False,
                                                overrides={'production-regression': result}).returncode, 0)

    def test_historical_upgrade_requires_exact_prior_artifacts_and_runtime(self):
        prior = '191eb71a6e4e6a9e85d73a989c9982d01d0dec9b'
        production = self.workflow.split('  production-regression:\n', 1)[1].split('  tpch-performance:', 1)[0]
        for job in ('historical-production-image', 'historical-oss-linked'):
            self.assertIn(f"needs.{job}.result == 'success'", production)
            self.assertIn(f'artifact-ids: ${{{{ needs.{job}.outputs.artifact-id }}}}', production)
            self.assertNotEqual(self.result(runtime='true', absent=(job,)).returncode, 0)
            self.assertNotEqual(self.result(runtime='true', overrides={job: 'skipped'}).returncode, 0)
            self.assertEqual(self.result(overrides={job: 'skipped'}).returncode, 0)
        self.assertIn('ref: ' + prior, production)
        for label in ('Run full regression', 'Run isolated Native runtime owner E2E'):
            actual = production.split('      - name: ' + label, 1)[1].split('      - name:', 1)[0]
            for prop in ('lib-dir', 'native-lib', 'jar-manifest', 'image-provenance', 'image-id', 'source-commit'):
                self.assertIn('-Dpangrova.e2e.historical.' + prop + '=', actual)
        linked = (ROOT / '.pangrova/scripts/run-oss-materialized-qualification.sh').read_text()
        for prop in ('linked-lib-dir', 'linked-native-lib', 'linked-jar-manifest', 'isolated-connector-candidate', 'oss.fixture-dir'):
            self.assertIn('-Dpangrova.e2e.historical.' + prop + '=', linked)
        self.assertIn('"${historical[@]}"', linked)
        self.assertIn('stage-historical-production-runtime.sh', production)
        self.assertIn('stage-historical-linked-runtime.sh', production)
        self.assertIn('compile-historical-oss-fixture.sh', production)
        self.assertIn('digest-mismatch: error', production)

    def test_repository_gates_share_a_runner_and_remain_mandatory(self):
        lint = self.workflow.split('  lint:\n', 1)[1].split('  lance-sdk:\n', 1)[0]
        self.assertEqual(lint.count('actions/checkout@'), 1)
        self.assertNotIn('continue-on-error', lint)
        for command in ('check-doc-class-refs.sh', 'check-doc-behaviour-coverage.py', 'detect-dead-stubs.sh'):
            self.assertEqual(self.workflow.count(command), 1)
            step = next(s for s in lint.split('      - ') if command in s)
            self.assertIn('!cancelled()', step)
            self.assertEqual("needs.change-scope.outputs.runtime == 'true'" in step, command == 'detect-dead-stubs.sh')

    def test_website_changes_require_the_shared_site_build_without_deployment(self):
        for name in ('website/src/pages/home.tsx', 'docs/index.md', '.github/actions/verify-website/action.yml',
                     '.github/workflows/deploy-website.yml'):
            self.assertTrue(scope.needs_website([name]))
            self.assertFalse(scope.needs_runtime([name]))
        self.assertFalse(scope.needs_website(['README.md']))
        for result in ('skipped', 'failure', 'cancelled'):
            self.assertNotEqual(self.result(website='true', overrides={'website': result}).returncode, 0)
        self.assertNotEqual(self.result(website='').returncode, 0)
        self.assertEqual(self.result(overrides={'website': 'skipped'}).returncode, 0)
        site = self.workflow.split('  website:\n', 1)[1].split('  python-sdk:', 1)[0]
        deploy = (WORKFLOWS / 'deploy-website.yml').read_text()
        self.assertIn("github.event_name == 'pull_request' && needs.change-scope.outputs.website == 'true'", site)
        self.assertNotIn('  pull_request:', deploy)
        self.assertNotIn('pages: write', self.workflow)
        self.assertNotIn('deploy-pages', self.workflow)
        for workflow in (site, deploy):
            self.assertIn('uses: ./.github/actions/verify-website', workflow)
        build = (ROOT / '.github/actions/verify-website/action.yml').read_text()
        for command in ('pnpm install --frozen-lockfile', 'pnpm build', 'pnpm run typecheck'):
            self.assertIn('run: ' + command, build)

    def test_docs_can_skip_only_unselected_checks(self):
        result = self.result(overrides={'iceberg-sdk': 'skipped', 'linux-native': 'skipped', 'native-build': 'skipped',
                                       'java-build': 'skipped', 'production-image': 'skipped',
                                       'production-regression': 'skipped', 'historical-production-image': 'skipped',
                                       'historical-oss-linked': 'skipped'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotEqual(self.result(overrides={'lint': 'skipped'}).returncode, 0)

    def test_selected_checks_cannot_fail_cancel_or_disappear(self):
        for name in ['iceberg-sdk', 'linux-x86-release-sdk', 'linux-native', 'native-build', 'java-build', 'native-sanitizers',
                     'native-asan', 'native-ubsan',
                     'production-image', 'production-regression', 'historical-production-image', 'historical-oss-linked']:
            for outcome in ['failure', 'cancelled', 'skipped']:
                with self.subTest(name=name, outcome=outcome):
                    self.assertNotEqual(self.result(runtime='true', overrides={name: outcome}).returncode, 0)
        self.assertNotEqual(self.result(runtime='true', performance='true',
                                       overrides={'tpch-performance': 'skipped'}).returncode, 0)
        self.assertNotEqual(self.result(runtime='', pr=True).returncode, 0)
        self.assertNotEqual(self.result(performance='', pr=True).returncode, 0)
        self.assertNotEqual(self.result(runtime='false', performance='true').returncode, 0)

    def test_pushes_and_release_calls_cannot_select_docs_only_validation(self):
        self.assertNotEqual(self.result(runtime='false', pr=False).returncode, 0)
        self.assertEqual(self.result(runtime='true', pr=False).returncode, 0)
        self.assertNotEqual(self.result(runtime='true', native='false', pr=False).returncode, 0)

    def test_python_scope_is_required_and_aggregate_is_strict(self):
        for outcome in ('failure', 'cancelled', 'skipped'):
            with self.subTest(outcome=outcome):
                self.assertNotEqual(self.result(python_sdk='true', overrides={'python-sdk': outcome}).returncode, 0)
        self.assertNotEqual(self.result(python_sdk='true', absent=('python-sdk',)).returncode, 0)
        self.assertNotEqual(self.result(python_sdk='').returncode, 0)
        self.assertNotEqual(self.result(runtime='true', python_sdk='false').returncode, 0)
        self.assertNotEqual(self.result(runtime='true', python_sdk='false', pr=False).returncode, 0)
        self.assertEqual(self.result(python_sdk='true').returncode, 0)
        self.assertEqual(self.result(python_sdk='false', overrides={'python-sdk': 'skipped'}).returncode, 0)

    def test_java_only_changes_may_skip_standalone_native_sanitizers(self):
        result = self.result(runtime='true', native='false',
                             overrides={'native-sanitizers': 'skipped', 'native-build': 'skipped', 'native-asan': 'skipped', 'native-ubsan': 'skipped'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotEqual(self.result(runtime='true', native='false',
                                       overrides={'production-regression': 'skipped'}).returncode, 0)
        self.assertNotEqual(self.result(runtime='true', native='').returncode, 0)


if __name__ == '__main__':
    unittest.main()
