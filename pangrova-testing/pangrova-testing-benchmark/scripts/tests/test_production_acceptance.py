"""Read-only topology command fixtures and real local receipt/load machinery; no deployment."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import production_topology as topology
import run_production_acceptance as acceptance
from tpc_common import file_digest
from tpc_clients import QueryFailure


SOURCE = 'a' * 40
IMAGE = 'sha256:' + 'b' * 64
DEPLOYMENT = 'acceptance-fixture'
NAMES = ('coordinator', 'worker-a', 'worker-b')
IDS = {name: chr(99+i)*64 for i, name in enumerate(NAMES)}
JAR = '/opt/pangrova/cli/pangrova-client-cli-0.1.0-SNAPSHOT-exec.jar'


def phase_fixture(platform='docker'):
    nodes = []
    for i, name in enumerate(NAMES):
        role = 'coordinator' if i == 0 else 'worker'
        node = {'name': name, 'role': role, 'context': f'context-{i}',
                'endpoint': f'https://host-{i}:{8080 if i == 0 else 8081}',
                'physicalHostId': f'declared-{i}', 'cpuLimitNanos': 1_000_000_000,
                'memoryLimitBytes': 1024**3}
        if platform == 'docker':
            node.update(service=name, daemonId=f'daemon-{i}')
        else:
            node.update(namespace=f'fixture-{i}', namespaceUid=f'namespace-uid-{i}', pod=name,
                        container=role, nodeUid=f'node-uid-{i}', sourceRevision=SOURCE)
        nodes.append(node)
    return {'sourceRevision': SOURCE, 'imageDigest': IMAGE, 'nodes': nodes,
            'clientJarInImage': JAR, 'environment': 'environment.json'}


class InputTest(unittest.TestCase):
    def test_campaign_contract_rejects_missing_confirmation_and_short_soak(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            for name in ('workload', 'dataset', 'binding', 'reference', 'catalogVerifier', 'environment'):
                (directory / f'{name}.json').write_text('{}')
            plan = {'schemaVersion': 1, 'kind': 'production-acceptance-plan', 'deploymentId': DEPLOYMENT,
                    'disposable': True, 'platform': 'docker', 'mode': 'sustain',
                    'minimumWorkerHosts': 2, 'phases': {'baseline': phase_fixture()},
                    'thresholds': {'streams': 2, 'durationSeconds': 3600,
                                   'minimumSamplesPerTemplate': 1000, 'maxClientGapSeconds': 15,
                                   'maxP95Ms': 1000, 'maxP99Ms': 2000, 'minThroughputQps': 1,
                                   'maxMemoryFraction': .9, 'maxCpuFraction': .9,
                                   'maxResourceGapSeconds': 5, 'queryTimeoutSeconds': 10,
                                   'resourceIntervalSeconds': 1}}
            plan.update({name: f'{name}.json' for name in
                         ('workload', 'dataset', 'binding', 'reference', 'catalogVerifier')})
            path = directory / 'plan.json'
            def load():
                path.write_text(json.dumps(plan))
                return acceptance.inputs(path, DEPLOYMENT)
            self.assertEqual(load()['mode'], 'sustain')
            with self.assertRaises(ValueError):
                acceptance.inputs(path, 'wrong-deployment')
            plan['mode'] = 'soak'
            with self.assertRaises(ValueError):
                load()
            plan['thresholds']['durationSeconds'] = acceptance.SOAK_SECONDS
            self.assertEqual(load()['mode'], 'soak')
            plan['thresholds']['minimumSamplesPerTemplate'] = 999
            with self.assertRaises(ValueError):
                load()


class DockerFixture:
    def __init__(self):
        self.calls = []
        self.foreign = False
        self.missing = False
        self.restarted = False
        self.same_daemon = False
        self.wrong_image = False

    def __call__(self, args):
        self.calls.append(args)
        self.assert_read(args)
        i = int(args[2].removeprefix('context-'))
        actual_i = 1 if self.same_daemon and i == 2 else i
        name = NAMES[i]
        role = 'coordinator' if i == 0 else 'worker'
        if args[3] == 'info':
            return json.dumps({'ID': f'daemon-{actual_i}', 'Name': f'host-{actual_i}',
                               'NCPU': 8, 'MemTotal': 16*1024**3})
        if args[3] == 'ps':
            return '' if self.missing and i == 1 else IDS[name]
        if args[3] == 'inspect':
            return json.dumps([{
                'Id': IDS[name], 'Image': ('sha256:'+ 'c'*64) if self.wrong_image else IMAGE,
                'Config': {'Labels': {'com.docker.compose.project': 'foreign' if self.foreign else DEPLOYMENT,
                                      'com.docker.compose.service': name}, 'Cmd': ['start', role]},
                'State': {'Running': True, 'Pid': 100+i, 'Health': {'Status': 'healthy'}, 'OOMKilled': False},
                'RestartCount': int(self.restarted), 'HostConfig': {'NanoCpus': 1_000_000_000,
                                                                    'Memory': 1024**3},
                'NetworkSettings': {'Ports': {f'{8080 if i==0 else 8081}/tcp': [
                    {'HostIp': '0.0.0.0', 'HostPort': str(8080 if i==0 else 8081)}]}},
            }])
        if args[3:5] == ['image', 'inspect']:
            return json.dumps([{'Id': args[5], 'Config': {'Labels': {
                'org.opencontainers.image.revision': SOURCE}}}])
        if args[3] == 'stats':
            return json.dumps({'ID': IDS[name], 'CPUPerc': '25.0%', 'MemUsage': '64MiB / 1GiB'})
        if args[3] == 'cp':
            Path(args[-1]).write_bytes(b'fixture-client')
            return ''
        raise AssertionError(args)

    @staticmethod
    def assert_read(args):
        assert args[:2] == ['docker', '--context'], args
        assert args[3] in ('info', 'ps', 'inspect', 'image', 'stats', 'cp'), args


class KubernetesFixture:
    def __init__(self):
        self.calls = []
        self.foreign = False
        self.mutable = False
        self.same_machine = False
        self.replaced = False

    def __call__(self, args):
        self.calls.append(args)
        assert args[:2] == ['kubectl', '--context']
        i = int(args[2].removeprefix('context-'))
        name = NAMES[i]
        role = 'coordinator' if i==0 else 'worker'
        if args[3:5] == ['get', 'namespace']:
            return json.dumps({'metadata': {'uid': 'foreign' if self.foreign else f'namespace-uid-{i}',
                                            'labels': {'pangrova.io/acceptance-deployment': DEPLOYMENT}}})
        if args[3:5] == ['get', 'node']:
            return json.dumps({'metadata': {'uid': f'node-uid-{i}'},
                               'status': {'nodeInfo': {'machineID': 'machine-1' if self.same_machine and i==2
                                                      else f'machine-{i}'},
                                          'capacity': {'cpu': '8', 'memory': '16Gi'}}})
        assert args[3:5] == ['-n', f'fixture-{i}']
        if args[5:7] == ['get', 'pod']:
            return json.dumps({
                'metadata': {'name': name, 'uid': f'pod-{i}-replaced' if self.replaced else f'pod-{i}',
                             'labels': {'component': role}},
                'spec': {'nodeName': f'node-{i}', 'containers': [
                    {'name': role, 'image': 'repo:latest' if self.mutable else 'repo@'+IMAGE,
                     'resources': {'limits': {'cpu': '1', 'memory': '1Gi'}}}]},
                'status': {'containerStatuses': [
                    {'name': role, 'containerID': IDS[name], 'imageID': 'repo@'+IMAGE, 'ready': True,
                     'state': {'running': {}}, 'lastState': {}, 'restartCount': 0}]},
            })
        if args[5:7] == ['top', 'pod']:
            return f'{name} {role} 250m 64Mi'
        if args[5] == 'cp':
            Path(args[-1]).write_bytes(b'fixture-client')
            return ''
        raise AssertionError(args)


class TopologyTest(unittest.TestCase):
    def test_docker_observed_identity_and_sample_resource_scope(self):
        fixture = DockerFixture()
        phase = phase_fixture()
        initial = topology.attest('docker', phase, DEPLOYMENT, 2, fixture)
        self.assertEqual(2, initial['observedWorkerHosts'])
        self.assertEqual('operator-declared-not-independently-verified', initial['physicalHostScope'])
        self.assertEqual('observed-image-revision-label', initial['nodes'][0]['sourceScope'])
        sample = topology.resource_sample('docker', phase, DEPLOYMENT, initial, fixture)
        self.assertEqual(.25, sample['nodes'][1]['cpuFraction'])
        self.assertEqual(.0625, sample['nodes'][1]['memoryFraction'])
        fixture.restarted = True
        with self.assertRaisesRegex(ValueError, 'restart count'):
            topology.resource_sample('docker', phase, DEPLOYMENT, initial, fixture)

    def test_docker_rejects_foreign_target_or_multiple_contexts_to_one_daemon(self):
        fixture = DockerFixture()
        phase = phase_fixture()
        fixture.foreign = True
        with self.assertRaisesRegex(ValueError, 'does not belong'):
            topology.attest('docker', phase, DEPLOYMENT, 2, fixture)
        fixture.foreign = False
        fixture.same_daemon = True
        phase['nodes'][2]['daemonId'] = 'daemon-1'
        with self.assertRaisesRegex(ValueError, 'too few independently'):
            topology.attest('docker', phase, DEPLOYMENT, 2, fixture)
        fixture.same_daemon = False
        phase['nodes'][2]['daemonId'] = 'daemon-2'
        fixture.wrong_image = True
        with self.assertRaises(topology.PhaseNotReady):
            topology.attest('docker', phase, DEPLOYMENT, 2, fixture)

    def test_target_absence_is_observed_not_transport_error(self):
        fixture = DockerFixture()
        fixture.missing = True
        target = phase_fixture()['nodes'][1]
        self.assertFalse(topology.observe_node('docker', target, DEPLOYMENT, fixture, missing=True)['present'])
        with self.assertRaises(topology.PhaseNotReady):
            topology.attest('docker', phase_fixture(), DEPLOYMENT, 2, fixture)
        def offline(args):
            raise subprocess.CalledProcessError(1, args)
        with self.assertRaises(subprocess.CalledProcessError):
            topology.observe_node('docker', target, DEPLOYMENT, offline, missing=True)

    def test_kubernetes_pod_uid_node_identity_limits_and_digest(self):
        fixture = KubernetesFixture()
        phase = phase_fixture('kubernetes')
        initial = topology.attest('kubernetes', phase, DEPLOYMENT, 2, fixture)
        self.assertEqual(2, initial['observedWorkerHosts'])
        self.assertEqual('observed-pod-image-digest-declared-source-binding',
                         initial['nodes'][1]['sourceScope'])
        self.assertEqual('pod-1', initial['nodes'][1]['podUid'])
        sample = topology.resource_sample('kubernetes', phase, DEPLOYMENT, initial, fixture)
        self.assertEqual(.25, sample['nodes'][2]['cpuFraction'])
        fixture.same_machine = True
        with self.assertRaisesRegex(ValueError, 'machine identities'):
            topology.attest('kubernetes', phase, DEPLOYMENT, 2, fixture)

    def test_kubernetes_refuses_foreign_namespace_and_mutable_image(self):
        fixture = KubernetesFixture()
        fixture.foreign = True
        phase = phase_fixture('kubernetes')
        with self.assertRaisesRegex(ValueError, 'namespace'):
            topology.attest('kubernetes', phase, DEPLOYMENT, 2, fixture)
        fixture.foreign = False
        fixture.mutable = True
        with self.assertRaisesRegex(ValueError, 'immutable image'):
            topology.attest('kubernetes', phase, DEPLOYMENT, 2, fixture)

    def test_actual_packaged_client_copy_is_scoped_and_pod_replacement_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            destination = Path(temp) / 'client.jar'
            for platform, fixture in [('docker', DockerFixture()), ('kubernetes', KubernetesFixture())]:
                phases = phase_fixture(platform)
                initial = topology.attest(platform, phases, DEPLOYMENT, 2, fixture)
                topology.copy_client(platform, phases['nodes'][0], initial['nodes'][0], JAR, destination, fixture)
                self.assertEqual(b'fixture-client', destination.read_bytes())
                destination.unlink()
                with self.assertRaisesRegex(ValueError, 'canonical packaged CLI'):
                    topology.copy_client(platform, phases['nodes'][0], initial['nodes'][0],
                                         '/different/path', destination, fixture)
            fixture.replaced = True
            with self.assertRaisesRegex(ValueError, 'role changed'):
                topology.copy_client('kubernetes', phases['nodes'][0], initial['nodes'][0],
                                     JAR, destination, fixture)

    def test_resource_quantities(self):
        self.assertEqual(500_000_000, topology.quantity('500m', True))
        self.assertEqual(1024**3, topology.quantity('1Gi'))
        self.assertEqual(32*1024**2, topology.docker_usage('32MiB'))
        with self.assertRaises(ValueError):
            topology.quantity('invalid')


class QueryFixture:
    def __init__(self, wrong=False, fail=False):
        self.wrong = wrong
        self.fail = fail
        self.closed = False
        self.index = 0

    def execute(self, sql, timeout):
        self.index += 1
        time.sleep(.002)
        if self.fail:
            raise QueryFailure('fixture-query-unavailable', 'fixture-failed')
        return {'state': 'FINISHED', 'resultConsumed': True, 'queryId': f'{id(self)}-{self.index}',
                'result': {'columns': [{'name': 'cnt', 'type': 'integer'}],
                           'rows': [[2 if self.wrong else 1]]}}

    def close(self):
        self.closed = True


class ReceiptTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        path = self.root / 'q01.sql'
        path.write_text('SELECT count(*) FROM fixture')
        self.work = {'queries': [{'id': 'q01', 'steps': [
            {'file': path.name, 'sqlSha256': file_digest(path), 'order': 'ordered'}]}]}
        self.expected = {'queries': {'q01': [
            {'columns': [{'name': 'cnt', 'type': 'integer'}], 'rows': [[1]]}]}}
        self.evidence = acceptance.Evidence(self.root)
        self.addCleanup(self.evidence.close)

    def test_receipts_reject_wrong_or_replayed_result_identity(self):
        for client, kind in [(QueryFixture(wrong=True), 'invariant-failure'),
                             (QueryFixture(fail=True), 'query-failure')]:
            row = acceptance.execute_template(client, self.work['queries'][0], self.root,
                                              self.expected, 1, 'measurement', 0, self.evidence)
            self.assertEqual('failed', row['status'])
            self.assertEqual(kind, row['failureKind'])
        with self.assertRaisesRegex(ValueError, 'replayed'):
            self.evidence.identity('fixture')
            self.evidence.identity('fixture')

    def test_disk_backed_r7_percentiles_and_stream_gaps(self):
        for i, elapsed in enumerate(range(1, 101)):
            self.evidence.record({'phase': 'p', 'template': 'q01', 'elapsedMs': elapsed, 'stream': 0,
                                  'status': 'passed', 'startedMonotonicNs': i*10+1,
                                  'finishedMonotonicNs': i*10+5})
        result = self.evidence.summary('p', ['q01'], 1, 100, measurement_start=0)
        stats = result['templates']['q01']
        self.assertAlmostEqual(95.05, stats['p95Ms'])
        self.assertAlmostEqual(99.01, stats['p99Ms'])
        self.assertTrue(stats['percentileQualified'])
        self.assertEqual(1, result['streams']['0']['coveredTemplates'])
        self.assertEqual(100, result['attempted'])
        self.assertAlmostEqual(6e-9, result['streams']['0']['maxInterTemplateGapSeconds'])

    def test_threaded_steady_driver_uses_actual_wall_and_raw_receipts(self):
        threshold = {'streams': 2, 'durationSeconds': .15, 'queryTimeoutSeconds': 1,
                     'maxMemoryFraction': .9, 'maxCpuFraction': .9, 'maxResourceGapSeconds': 1,
                     'resourceIntervalSeconds': .03, 'minimumSamplesPerTemplate': 1,
                     'maxP95Ms': 1000, 'maxP99Ms': 1000, 'minThroughputQps': 1,
                     'maxClientGapSeconds': 1}
        plan = {'thresholds': threshold, 'platform': 'docker', 'deploymentId': DEPLOYMENT,
                'workload': str(self.root / 'workload.json')}
        sample = {'nodes': [{'name': 'fixture-role', 'cpuFraction': .1, 'memoryFraction': .1}]}
        with patch.object(acceptance, 'resource_sample', return_value=sample), \
                patch.object(acceptance, 'snapshot_receipt', return_value=[{'snapshotId': 1}]):
            result = acceptance.steady(plan, {}, {}, {}, self.work, self.expected, {},
                                       self.evidence, self.root, factory=lambda env: QueryFixture())
        self.assertEqual('passed-observed-scope', result['status'], result)
        self.assertGreaterEqual(result['measuredWallSeconds'], .15)
        self.assertEqual(2, len(result['streams']))
        self.assertGreater(result['resourceSamples'], 2)
        self.assertEqual(0, result['failed'])
        self.assertGreater(len((self.root / 'query-receipts.jsonl').read_text().splitlines()), 4)

    def transition_fixture(self):
        target = {'name': 'active', 'role': 'coordinator', 'coordinatorId': 'a'}
        recovery = {'name': 'peer', 'role': 'coordinator', 'coordinatorId': 'b'}
        original = {'name': 'active', 'container': 'old-container', 'process': 'old-process', 'restartCount': 0}
        baseline = {'nodes': [original]}
        restored = {'nodes': [{**original, 'container': 'new-container', 'process': 'new-process'}]}
        plan = {'phases': {'baseline': {'nodes': [target, recovery]}},
                'platform': 'docker', 'deploymentId': DEPLOYMENT, 'faultTarget': 'active',
                'recoveryCoordinator': 'peer', 'leaseObserver': {}, 'recoveryTemplate': 'q01',
                'workload': str(self.root / 'workload.json'),
                'thresholds': {'transitionTimeoutSeconds': 1, 'pollSeconds': .01,
                               'maxRecoverySeconds': 1, 'queryTimeoutSeconds': 1}}
        running = {**original, 'present': True, 'running': True}
        stopped = {**original, 'present': True, 'running': False}
        old_lease = {'holder': 'a', 'epoch': 1, 'live': True}
        new_lease = {'holder': 'b', 'epoch': 2, 'live': True}
        return plan, baseline, restored, running, stopped, old_lease, new_lease

    def test_failover_requires_actual_loss_leader_epoch_and_consumed_result(self):
        plan, baseline, restored, running, stopped, old, new = self.transition_fixture()
        with patch.object(acceptance, 'await_phase', side_effect=[baseline, restored]) as await_phase, \
                patch.object(acceptance, 'actual_environment', return_value={}), \
                patch.object(acceptance, 'run_round', return_value={}), \
                patch.object(acceptance, 'check_resources'), \
                patch.object(acceptance, 'observe_node', side_effect=[running, stopped]), \
                patch.object(acceptance, 'lease_holder', side_effect=[old, new, new]), \
                patch.object(acceptance, 'connect', return_value=QueryFixture()):
            result = acceptance.failover(plan, self.work, self.expected, {}, self.evidence, self.root)
        self.assertTrue(result['leaderTransitionVerified'])
        self.assertEqual('passed-observed-scope', result['status'])
        self.assertLess(result['conservativeRecoverySeconds'], 1)
        self.assertTrue((self.root / 'leader-before.json').is_file())
        self.assertTrue((self.root / 'leader-after.json').is_file())
        self.assertEqual('restored', await_phase.call_args.args[3])

    def test_failover_never_retries_silent_wrong_result(self):
        plan, baseline, restored, running, stopped, old, new = self.transition_fixture()
        with patch.object(acceptance, 'await_phase', return_value=baseline), \
                patch.object(acceptance, 'actual_environment', return_value={}), \
                patch.object(acceptance, 'run_round', return_value={}), \
                patch.object(acceptance, 'check_resources'), \
                patch.object(acceptance, 'observe_node', side_effect=[running, stopped]), \
                patch.object(acceptance, 'lease_holder', side_effect=[old, new]), \
                patch.object(acceptance, 'connect', return_value=QueryFixture(wrong=True)) as connect:
            with self.assertRaisesRegex(ValueError, 'invalid/partial/wrong'):
                acceptance.failover(plan, self.work, self.expected, {}, self.evidence, self.root)
        self.assertEqual(1, connect.call_count)

    def test_failover_cannot_count_already_absent_target(self):
        plan, baseline, restored, running, stopped, old, new = self.transition_fixture()
        with patch.object(acceptance, 'await_phase', return_value=baseline), \
                patch.object(acceptance, 'actual_environment', return_value={}), \
                patch.object(acceptance, 'run_round', return_value={}), \
                patch.object(acceptance, 'check_resources'), \
                patch.object(acceptance, 'observe_node', return_value=stopped), \
                patch.object(acceptance, 'lease_holder', return_value=old), \
                patch.object(acceptance, 'connect') as connect:
            with self.assertRaisesRegex(ValueError, 'not bracketed'):
                acceptance.failover(plan, self.work, self.expected, {}, self.evidence, self.root)
        connect.assert_not_called()

    def test_upgrade_rollback_observes_three_distinct_replacement_identities(self):
        plan = {'phases': {'baseline': {}, 'upgraded': {}, 'rollback': {}},
                'thresholds': {}, 'platform': 'docker', 'deploymentId': DEPLOYMENT}
        old = {'nodes': [{'name': 'role', 'container': 'old'}]}
        upgraded = {'nodes': [{'name': 'role', 'container': 'new'}]}
        rollback = {'nodes': [{'name': 'role', 'container': 'rolled-back'}]}
        with patch.object(acceptance, 'await_phase', side_effect=[old, upgraded, rollback]), \
                patch.object(acceptance, 'actual_environment', return_value={}), \
                patch.object(acceptance, 'run_round', return_value={}) as workload, \
                patch.object(acceptance, 'check_resources'):
            result = acceptance.upgrade_rollback(plan, self.work, self.expected, {}, self.evidence, self.root)
        self.assertEqual(['baseline', 'upgraded', 'rollback'], [p['phase'] for p in result['phases']])
        self.assertEqual(3, workload.call_count)
        with patch.object(acceptance, 'await_phase', side_effect=[old, old]), \
                patch.object(acceptance, 'actual_environment', return_value={}), \
                patch.object(acceptance, 'run_round', return_value={}), \
                patch.object(acceptance, 'check_resources'):
            with self.assertRaisesRegex(ValueError, 'replacement'):
                acceptance.upgrade_rollback(plan, self.work, self.expected, {}, self.evidence, self.root)

    def test_lease_observer_is_fixed_read_only_and_checks_database(self):
        observer = {'serviceEnv': 'FIXTURE_PG_SERVICE', 'schema': 'lease_schema', 'database': 'fixture_db'}
        with patch.dict(os.environ, {'FIXTURE_PG_SERVICE': 'fixture-service'}), \
                patch.object(acceptance.subprocess, 'run',
                             return_value=subprocess.CompletedProcess([], 0, 'fixture_db\towner-a\t7\tt\n')) as run:
            result = acceptance.lease_holder(observer)
        self.assertEqual('owner-a', result['holder'])
        self.assertEqual(7, result['epoch'])
        args, kwargs = run.call_args
        self.assertNotIn('fixture-service', args[0])
        self.assertIn('distributed_lease', args[0][-1])
        self.assertIn('default_transaction_read_only=on', kwargs['env']['PGOPTIONS'])


if __name__ == '__main__':
    unittest.main()
