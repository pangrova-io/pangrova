#!/usr/bin/env python3
"""Observe actual isolated deployment and typed workloads; never mutate infrastructure."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

from production_topology import PhaseNotReady, attest, copy_client, endpoint, observe_node, resource_sample
from run_tpc_suite import reference, verify_catalog_process
from tpc_catalog import verify_client
from tpc_clients import QueryFailure, connect
from tpc_common import digest, file_digest, read_json, write_json
from tpc_contract import catalog, dataset, environment, workload, qualify_generated_dataset
from tpc_results import compare_result, normalize_projections


SOAK_SECONDS = 72 * 60 * 60
MINIMUM_SAMPLES = 1000


def required(value, message):
    if not value:
        raise ValueError(message)


def number(value, name, lower=0, upper=None):
    required(type(value) in (int, float) and math.isfinite(value) and value > lower
             and (upper is None or value <= upper), f'invalid acceptance threshold: {name}')
    return value


def count(value, name, minimum=1):
    required(type(value) is int and value >= minimum, f'{name} must be integer >= {minimum}')
    return value


def inputs(plan_path, confirmed):
    plan = read_json(plan_path)
    required(plan.get('schemaVersion') == 1 and plan.get('kind') == 'production-acceptance-plan',
             'unsupported acceptance plan')
    required(re.fullmatch(r'[a-z0-9][a-z0-9-]{5,60}', plan.get('deploymentId', ''))
             and plan['deploymentId'] == confirmed, 'confirm the exact disposable deployment identity')
    required(plan.get('disposable') is True and plan.get('platform') in ('docker', 'kubernetes'),
             'explicit disposable Docker or Kubernetes plan required')
    mode = plan.get('mode')
    required(mode in ('sustain', 'soak', 'coordinator-failover', 'worker-failover', 'upgrade-rollback'),
             'unsupported acceptance campaign')
    minimum_hosts = count(plan.get('minimumWorkerHosts'), 'minimumWorkerHosts', 2)
    expected_phases = {'baseline', 'upgraded', 'rollback'} if mode == 'upgrade-rollback' else {'baseline'}
    required(set(plan.get('phases', {})) == expected_phases, 'missing or unexpected acceptance phase')
    root = plan_path.resolve().parent
    for key in ('workload', 'dataset', 'binding', 'reference', 'catalogVerifier'):
        path = (root / plan[key]).resolve()
        required(path.is_file(), f'missing {key} input')
        plan[key] = str(path)
    for phase in plan['phases'].values():
        required(re.fullmatch(r'[0-9a-f]{40}', phase.get('sourceRevision', '')),
                 'exact revision required in every phase')
        for name in ('imageDigest', 'nodes', 'clientJarInImage'):
            required(phase.get(name), f'missing phase {name}')
        env_path = (root / phase['environment']).resolve()
        required(env_path.is_file(), 'missing phase TPC environment')
        phase['environment'] = str(env_path)
        defined = phase['nodes']
        required(len({node['name'] for node in defined}) == len(defined), 'duplicate phase roles')
        for node in defined:
            required(node.get('context') and node.get('physicalHostId'), 'explicit context and physical inventory required')
    threshold = plan['thresholds']
    number(threshold.get('maxMemoryFraction'), 'maxMemoryFraction', upper=1)
    number(threshold.get('maxCpuFraction'), 'maxCpuFraction', upper=1)
    count(threshold.get('maxResourceGapSeconds'), 'maxResourceGapSeconds')
    count(threshold.get('queryTimeoutSeconds'), 'queryTimeoutSeconds')
    count(threshold.get('resourceIntervalSeconds'), 'resourceIntervalSeconds')
    required(threshold['maxResourceGapSeconds'] >= threshold['resourceIntervalSeconds'],
             'resource gap threshold must cover requested sampling interval')
    if mode in ('sustain', 'soak'):
        count(threshold.get('streams'), 'streams', 2)
        count(threshold.get('durationSeconds'), 'durationSeconds', SOAK_SECONDS if mode == 'soak' else 1)
        count(threshold.get('minimumSamplesPerTemplate'), 'minimumSamplesPerTemplate', MINIMUM_SAMPLES)
        count(threshold.get('maxClientGapSeconds'), 'maxClientGapSeconds')
        for key in ('maxP95Ms', 'maxP99Ms', 'minThroughputQps'):
            number(threshold.get(key), key)
        required(threshold['maxP99Ms'] >= threshold['maxP95Ms'], 'p99 bound must not be smaller than p95')
    else:
        count(threshold.get('transitionTimeoutSeconds'), 'transitionTimeoutSeconds')
        count(threshold.get('pollSeconds'), 'pollSeconds')
    if mode.endswith('failover'):
        role = mode.removesuffix('-failover')
        baseline = plan['phases']['baseline']
        target = [n for n in baseline['nodes'] if n['name'] == plan.get('faultTarget')]
        required(len(target) == 1 and target[0]['role'] == role, 'fault target must name the approved role')
        count(threshold.get('maxRecoverySeconds'), 'maxRecoverySeconds')
        required(threshold['maxRecoverySeconds'] <= (30 if role == 'coordinator' else 60),
                 'recovery bound exceeds existing production gate')
        recovery = plan.get('recoveryCoordinator')
        required(any(n['role'] == 'coordinator' and n['name'] == recovery and n['name'] != target[0]['name']
                     for n in baseline['nodes']), 'explicit surviving Coordinator required')
        required(plan.get('recoveryTemplate'), 'catalog-backed recovery template required')
        if role == 'coordinator':
            observer = plan.get('leaseObserver', {})
            for key in ('serviceEnv', 'database', 'schema'):
                required(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', observer.get(key, '')),
                         f'explicit read-only lease observer {key} required')
            required(all(n.get('coordinatorId') for n in baseline['nodes']
                         if n['role'] == 'coordinator'), 'Coordinator lease holder identities required')
    if mode == 'upgrade-rollback':
        phases = plan['phases']
        old, new, rollback = (phases[n] for n in ('baseline', 'upgraded', 'rollback'))
        required(old['sourceRevision'] != new['sourceRevision'] and old['imageDigest'] != new['imageDigest'],
                 'upgrade must change the exact image and source')
        required(rollback['sourceRevision'] == old['sourceRevision'] and rollback['imageDigest'] == old['imageDigest'],
                 'rollback must restore the exact baseline image/source')
        roles = lambda phase: {(n['name'], n['role']) for n in phase['nodes']}
        required(roles(old) == roles(new) == roles(rollback), 'upgrade/rollback must retain logical roles')
    return plan


class Evidence:
    """Durable receipt stream and bounded-memory exact sample/identity ledger."""

    def __init__(self, output):
        self.lock = threading.Lock()
        self.receipts = (output / 'query-receipts.jsonl').open('x', encoding='utf-8')
        self.resources = (output / 'resource-samples.jsonl').open('x', encoding='utf-8')
        self.db = sqlite3.connect(output / 'samples.sqlite3', check_same_thread=False)
        self.db.execute('CREATE TABLE query_ids (id TEXT PRIMARY KEY)')
        self.db.execute('CREATE TABLE samples (phase TEXT, template TEXT, stream INTEGER, elapsed REAL, '
                        'passed INTEGER, started INTEGER, finished INTEGER)')
        self.db.execute('CREATE INDEX sample_order ON samples(phase, template, passed, elapsed)')
        self.db.execute('CREATE INDEX stream_order ON samples(phase, stream, started)')
        self.db.commit()

    def record(self, value):
        with self.lock:
            self.receipts.write(json.dumps(value, allow_nan=False) + '\n')
            self.receipts.flush()
            self.db.execute('INSERT INTO samples VALUES (?, ?, ?, ?, ?, ?, ?)', (
                value['phase'], value['template'], value['stream'], value['elapsedMs'],
                int(value['status'] == 'passed'), value.get('startedMonotonicNs'), value.get('finishedMonotonicNs')))
            self.db.commit()

    def identity(self, query_id):
        with self.lock:
            try:
                self.db.execute('INSERT INTO query_ids VALUES (?)', (query_id,))
                self.db.commit()
            except sqlite3.IntegrityError as error:
                raise ValueError('replayed query identity') from error

    def sample(self, value):
        with self.lock:
            self.resources.write(json.dumps(value, allow_nan=False) + '\n')
            self.resources.flush()

    def summary(self, phase, templates, wall, minimum, measurement_start=None):
        measured = self.db.execute('SELECT COUNT(*), COALESCE(SUM(passed),0) FROM samples WHERE phase=?',
                                   (phase,)).fetchone()
        attempted, completed = measured
        result = {'attempted': attempted, 'completed': completed, 'failed': attempted-completed,
                  'errorRate': (attempted-completed)/attempted if attempted else None,
                  'completedTemplatesPerSecond': completed/wall if wall > 0 else None,
                  'measuredWallSeconds': wall, 'percentileMethod': 'R7', 'templates': {}}
        for template in templates:
            base = 'FROM samples WHERE phase=? AND template=? AND passed=1'
            params = (phase, template)
            size = self.db.execute('SELECT COUNT(*) ' + base, params).fetchone()[0]
            item = {'sampleCount': size, 'percentileQualified': size >= minimum}
            if size:
                for key, q in [('p50Ms', .50), ('p95Ms', .95), ('p99Ms', .99)]:
                    rank = q * (size-1)
                    lo, hi = math.floor(rank), math.ceil(rank)
                    def sample_at(index):
                        return self.db.execute('SELECT elapsed ' + base + ' ORDER BY elapsed LIMIT 1 OFFSET ?',
                                               (*params, index)).fetchone()[0]
                    a, b = sample_at(lo), sample_at(hi)
                    item[key] = a + (b-a)*(rank-lo)
            result['templates'][template] = item
        if measurement_start is not None:
            result['streams'] = {}
            for stream, completed, first, last in self.db.execute(
                    'SELECT stream, SUM(passed), MIN(started), MAX(finished) FROM samples '
                    'WHERE phase=? GROUP BY stream', (phase,)):
                gap = self.db.execute(
                    'SELECT MAX(started-previous_finished) FROM (SELECT started, LAG(finished) OVER '
                    '(ORDER BY started) AS previous_finished FROM samples WHERE phase=? AND stream=?)',
                    (phase, stream)).fetchone()[0]
                coverage = self.db.execute(
                    'SELECT COUNT(DISTINCT template) FROM samples WHERE phase=? AND stream=? AND passed=1',
                    (phase, stream)).fetchone()[0]
                result['streams'][str(stream)] = {
                    'completed': completed, 'coveredTemplates': coverage,
                    'startOffsetSeconds': max(0, (first-measurement_start)/1e9),
                    'endGapSeconds': max(0, wall-(last-measurement_start)/1e9),
                    'maxInterTemplateGapSeconds': max(0, (gap or 0)/1e9),
                }
        return result

    def close(self):
        self.db.close()
        self.receipts.close()
        self.resources.close()


def actual_environment(phase, topology, output, name, override_coordinator=None):
    env = environment(Path(phase['environment']))
    required(env['engine']['name'] == 'pangrova' and env['sourceRevision'] == phase['sourceRevision']
             and env['engine']['artifactSha256'] == phase['imageDigest'].removeprefix('sha256:'),
             'TPC environment does not match observed exact image/source')
    required(env['client'].get('tokenEnv') and env['client'].get('tls') is True,
             'authenticated TLS client required')
    coordinators = [n for n in topology['nodes'] if n['role'] == 'coordinator']
    if override_coordinator:
        coordinator = next(n for n in coordinators if n['name'] == override_coordinator)
        address = endpoint(coordinator['endpoint'])
        required(address.scheme == 'https', 'recovery Coordinator must use TLS')
        env['client'].update(host=address.hostname, port=address.port, tls=True)
    client = env['client']
    def route(uri):
        address = endpoint(uri)
        return address.hostname, address.port, address.scheme == 'https'
    matching = [n for n in coordinators if route(n['endpoint']) ==
                (client['host'], client['port'], client['tls'])]
    required(len(matching) == 1, 'client route is not a distinct observed Coordinator endpoint')
    selected = matching[0]
    definition = next(n for n in phase['nodes'] if n['name'] == selected['name'])
    jar = output / f'{name}-client.jar'
    copy_client(topology['platform'], definition, selected, phase['clientJarInImage'], jar)
    required(file_digest(jar) == client['classpathSha256'],
             'actual packaged CLI differs from pinned environment client digest')
    client['classpath'] = str(jar.resolve())
    workers = [n for n in topology['nodes'] if n['role'] == 'worker']
    env['workers'] = [{'id': n['container'], 'host': n['host'], 'process': n['process'], 'endpoint': n['endpoint']}
                      for n in workers]
    env['multiHost'] = len({n['host'] for n in workers}) > 1
    budgets = env['resources']
    required(budgets['totalCpu'] == sum(n['cpuLimitNanos'] for n in topology['nodes']) / 1e9
             and budgets['totalMemoryBytes'] >= sum(n['memoryLimitBytes'] for n in topology['nodes']),
             'declared environment disagrees with observed container limits')
    for n in workers:
        required(n['memoryLimitBytes'] >= sum(budgets[k] for k in (
            'workerHeapBytes', 'workerNativeBytes', 'workerDirectBytes')) + budgets.get('workerOverheadBytes', 0),
                 'worker component budgets exceed enforced resource limit')
    for n in coordinators:
        required(n['memoryLimitBytes'] >= budgets['coordinatorMemoryBytes'],
                 'Coordinator budget exceeds enforced resource limit')
    path = output / f'{name}-environment.json'
    write_json(path, env)
    return environment(path)


def execute_template(client, query, sql_root, expected, timeout, phase, stream, evidence):
    start_ns = time.monotonic_ns()
    receipt = {'phase': phase, 'template': query['id'], 'stream': stream,
               'startedAtNs': time.time_ns(), 'startedMonotonicNs': start_ns, 'steps': [], 'status': 'passed'}
    try:
        for index, step in enumerate(query['steps']):
            sql_path = sql_root / step['file']
            required(file_digest(sql_path) == step['sqlSha256'], 'query source digest changed')
            outcome = client.execute(sql_path.read_text(encoding='utf-8'), timeout)
            required(outcome.get('state') == 'FINISHED' and outcome.get('resultConsumed') is True
                     and outcome.get('queryId'), 'query did not finish and consume results')
            evidence.identity(outcome['queryId'])
            if 'projectionNames' in step:
                normalize_projections(outcome['result'], step['projectionNames'])
            # Persist immutable result identity and exact consumption receipt;
            # avoid retaining potentially sensitive result payloads or logs.
            receipt['steps'].append({
                'queryId': outcome['queryId'], 'state': outcome['state'],
                'resultConsumed': outcome['resultConsumed'], 'sqlSha256': step['sqlSha256'],
                'resultSha256': digest(outcome['result']),
            })
            compare_result(expected['queries'][query['id']][index], outcome['result'], step['order'])
    except Exception as error:
        receipt.update(status='failed', errorType=type(error).__name__,
                       failureKind='query-failure' if isinstance(error, QueryFailure) else 'invariant-failure',
                       failedQueryId=getattr(error, 'query_id', None),
                       cancellation=getattr(error, 'cancellation', 'unverified'),
                       resourceDrain='unverified')
    receipt['finishedMonotonicNs'] = time.monotonic_ns()
    receipt['elapsedMs'] = max((receipt['finishedMonotonicNs']-start_ns)/1e6, 1e-9)
    receipt['finishedAtNs'] = time.time_ns()
    evidence.record(receipt)
    return receipt


def snapshot_receipt(client, env, binding, timeout):
    return verify_client(client, 'pangrova', env['client'], binding, timeout)


def steady(plan, phase, topology, env, work, expected, binding, evidence, output, factory=connect):
    threshold = plan['thresholds']
    failures = []
    stop = threading.Event()
    clients = []
    resources = []
    resource_peaks = {}
    snapshots = []
    started = None
    sample_thread = None
    try:
        for _ in range(threshold['streams']):
            clients.append(factory(env))
        timeout = threshold['queryTimeoutSeconds']
        for stream, client in enumerate(clients):
            snapshots.append({'phase': 'before', 'stream': stream,
                              'tables': snapshot_receipt(client, env, binding, timeout)})
            for query in work['queries']:
                if execute_template(client, query, Path(plan['workload']).parent, expected, timeout,
                                    'warmup', stream, evidence)['status'] != 'passed':
                    raise ValueError('warmup failed')
        def sample():
            receipt = resource_sample(plan['platform'], phase, plan['deploymentId'], topology)
            evidence.sample(receipt)
            observed_at = time.monotonic()
            if resources and observed_at-resources[-1] > threshold['maxResourceGapSeconds']:
                raise ValueError('resource sampling gap exceeded threshold')
            resources.append(observed_at)
            for node in receipt['nodes']:
                peaks = resource_peaks.setdefault(node['name'], {'maxCpuFraction': 0, 'maxMemoryFraction': 0})
                peaks['maxCpuFraction'] = max(peaks['maxCpuFraction'], node['cpuFraction'])
                peaks['maxMemoryFraction'] = max(peaks['maxMemoryFraction'], node['memoryFraction'])
            required(all(node['cpuFraction'] <= threshold['maxCpuFraction']
                         and node['memoryFraction'] <= threshold['maxMemoryFraction']
                         for node in receipt['nodes']), 'observed process resource budget exceeded')
        sample()
        measurement_start = time.monotonic_ns()
        started = measurement_start / 1e9
        deadline = started + threshold['durationSeconds']

        def observe_resources():
            try:
                while not stop.wait(threshold['resourceIntervalSeconds']):
                    sample()
            except Exception as error:
                failures.append(type(error).__name__)
                stop.set()

        sample_thread = threading.Thread(target=observe_resources, name='acceptance-resources', daemon=True)
        sample_thread.start()

        def stream_run(index, client):
            queries = work['queries'][index % len(work['queries']):] + work['queries'][:index % len(work['queries'])]
            while not stop.is_set() and time.monotonic() < deadline:
                for query in queries:
                    if stop.is_set() or time.monotonic() >= deadline:
                        return
                    receipt = execute_template(client, query, Path(plan['workload']).parent, expected, timeout,
                                               'measurement', index, evidence)
                    if receipt['status'] != 'passed':
                        failures.append('query-failed')
                        stop.set()
                        return

        with ThreadPoolExecutor(max_workers=threshold['streams']) as executor:
            for task in [executor.submit(stream_run, i, client) for i, client in enumerate(clients)]:
                task.result()
        wall = time.monotonic()-started
        stop.set()
        sample_thread.join()
        sample_thread = None
        sample()
        if wall < threshold['durationSeconds']:
            failures.append('insufficient-sustained-duration')
        if not failures:
            for stream, client in enumerate(clients):
                snapshots.append({'phase': 'after', 'stream': stream,
                                  'tables': snapshot_receipt(client, env, binding, timeout)})
    finally:
        stop.set()
        if sample_thread is not None:
            sample_thread.join()
        for client in clients:
            try:
                client.close()
            except Exception:
                failures.append('client-cleanup-failed')
        write_json(output / 'snapshot-receipts.json', snapshots)
    result = evidence.summary('measurement', [q['id'] for q in work['queries']], wall,
                              threshold['minimumSamplesPerTemplate'], measurement_start)
    if result['failed'] or result['completedTemplatesPerSecond'] < threshold['minThroughputQps']:
        failures.append('error-or-throughput-threshold')
    for sample in result['templates'].values():
        if (not sample['percentileQualified'] or sample.get('p95Ms', math.inf) > threshold['maxP95Ms']
                or sample.get('p99Ms', math.inf) > threshold['maxP99Ms']):
            failures.append('tail-threshold-or-sample-floor')
            break
    if (len(result['streams']) != threshold['streams'] or
            any(stream['coveredTemplates'] != len(work['queries']) or
                max(stream['startOffsetSeconds'], stream['endGapSeconds'], stream['maxInterTemplateGapSeconds']) >
                threshold['maxClientGapSeconds'] for stream in result['streams'].values())):
        failures.append('stream-coverage-or-continuity')
    result.update(status='passed-observed-scope' if not failures else 'failed', failures=failures,
                  resourceSamples=len(resources), resourcePeaks=resource_peaks,
                  measurementScope='persistent-client-typed-template',
                  physicalResourceDrain='unverified')
    return result


def run_round(plan, phase_name, env, work, expected, binding, evidence, factory=connect):
    timeout = plan['thresholds']['queryTimeoutSeconds']
    with contextlib.closing(factory(env)) as client:
        before = snapshot_receipt(client, env, binding, timeout)
        for query in work['queries']:
            required(execute_template(client, query, Path(plan['workload']).parent, expected, timeout,
                                      phase_name, 0, evidence)['status'] == 'passed',
                     'typed transition workload failed')
        after = snapshot_receipt(client, env, binding, timeout)
    return {'before': before, 'after': after}


def await_phase(plan, name, output, evidence_name=None):
    phase = plan['phases'][name]
    threshold = plan['thresholds']
    deadline = time.monotonic()+threshold['transitionTimeoutSeconds']
    while time.monotonic() < deadline:
        try:
            topology = attest(plan['platform'], phase, plan['deploymentId'], plan['minimumWorkerHosts'])
            write_json(output / f'{evidence_name or name}-topology.json', topology)
            return topology
        except PhaseNotReady:
            # Mixed old/new phases or temporarily absent roles are not success.
            # Command transport or authentication errors are not proof of transition.
            time.sleep(threshold['pollSeconds'])
    raise ValueError(f'operator phase {name} was not observed before deadline')


def check_resources(plan, phase, topology, evidence):
    receipt = resource_sample(plan['platform'], phase, plan['deploymentId'], topology)
    evidence.sample(receipt)
    threshold = plan['thresholds']
    required(all(node['cpuFraction'] <= threshold['maxCpuFraction']
                 and node['memoryFraction'] <= threshold['maxMemoryFraction']
                 for node in receipt['nodes']), 'observed process resource budget exceeded')


def upgrade_rollback(plan, work, expected, binding, evidence, output):
    results = []
    previous = None
    for name in ('baseline', 'upgraded', 'rollback'):
        print(f'Awaiting exact {name} topology in approved disposable deployment; operator owns transition.',
              flush=True)
        observed_start = time.monotonic()
        topology = await_phase(plan, name, output)
        waited = time.monotonic()-observed_start
        if previous:
            old = {node['name']: node for node in previous['nodes']}
            required(all(node['container'] != old[node['name']]['container'] for node in topology['nodes']),
                     'version transition requires independently observed replacement role identities')
        phase = plan['phases'][name]
        env = actual_environment(phase, topology, output, name)
        check_resources(plan, phase, topology, evidence)
        snapshots = run_round(plan, name, env, work, expected, binding, evidence)
        check_resources(plan, phase, topology, evidence)
        results.append({'phase': name, 'snapshots': snapshots,
                        'observerWaitSeconds': waited})
        previous = topology
    return {'status': 'passed-observed-scope', 'phases': results,
            'scope': 'observed exact version transitions and typed read correctness',
            'duringTransitionAvailability': 'unverified', 'writeCommitAndRollbackCompatibility': 'unverified'}


def lease_holder(observer):
    """Query only the documented leader lease using an operator's read-only PostgreSQL service."""
    service = os.environ.get(observer['serviceEnv'])
    required(service, 'lease observer service environment variable unavailable')
    schema = observer['schema']
    required(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', schema), 'invalid lease observer schema')
    sql = (f'SELECT current_database(), holder_id, epoch, expires_at > clock_timestamp() '
           f"FROM \"{schema}\".distributed_lease WHERE lease_key = 'coordinator_leader'")
    env = {**os.environ, 'PGSERVICE': service, 'PGOPTIONS': '-c default_transaction_read_only=on'}
    completed = subprocess.run(['psql', '-X', '-w', '-v', 'ON_ERROR_STOP=1', '-t', '-A', '-F', '\t',
                                '-c', sql], env=env, text=True, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=15, check=True)
    rows = completed.stdout.strip().splitlines()
    if not rows:
        return None
    required(len(rows) == 1, 'leader lease must have one authoritative row')
    values = rows[0].split('\t')
    required(len(values) == 4 and values[0] == observer['database'],
             'leader lease observer is not the approved database')
    epoch = int(values[2])
    required(epoch > 0 and values[1] and values[3] in ('t', 'f'), 'invalid authoritative lease receipt')
    return {'holder': values[1], 'epoch': epoch, 'live': values[3] == 't',
            'observedAtNs': time.time_ns()}


def failover(plan, work, expected, binding, evidence, output):
    phase = plan['phases']['baseline']
    topology = await_phase(plan, 'baseline', output)
    env = actual_environment(phase, topology, output, 'baseline')
    before = run_round(plan, 'baseline', env, work, expected, binding, evidence)
    check_resources(plan, phase, topology, evidence)
    target = next(n for n in phase['nodes'] if n['name'] == plan['faultTarget'])
    original = next(n for n in topology['nodes'] if n['name'] == target['name'])
    threshold = plan['thresholds']
    recovery_role = next(n for n in phase['nodes'] if n['name'] == plan['recoveryCoordinator'])
    baseline_lease = None
    if target['role'] == 'coordinator':
        baseline_lease = lease_holder(plan['leaseObserver'])
        required(baseline_lease and baseline_lease['live'] and baseline_lease['holder'] == target['coordinatorId'],
                 'approved fault target is not the observed active leader')
        write_json(output / 'leader-before.json', baseline_lease)
    recovery_query = [q for q in work['queries'] if q['id'] == plan['recoveryTemplate']]
    required(len(recovery_query) == 1 and len(recovery_query[0]['steps']) == 1,
             'recovery template must be an agreed single-step catalog-backed query')
    # The observer does not inject a fault. The operator owns the previously
    # approved scenario and restoration. Only actual target absence/stopped
    # state establishes the interval; a transport error is not loss evidence.
    recovery_env = actual_environment(phase, topology, output, 'recover',
                                      override_coordinator=plan['recoveryCoordinator'])
    print(f'Baseline passed; waiting to observe loss of approved role {target["name"]}.', flush=True)
    deadline = time.monotonic()+threshold['transitionTimeoutSeconds']
    last_running = None
    while time.monotonic() < deadline:
        observed_begin = time.monotonic()
        current = observe_node(plan['platform'], target, plan['deploymentId'], missing=True)
        if current.get('present') is False or current.get('running') is False:
            required(last_running is not None, 'target loss was not bracketed by an observed running sample')
            write_json(output / 'observed-target-loss.json', current)
            break
        required(current['container'] == original['container'] and current.get('process') == original['process'],
                 'target changed identity without observed loss')
        # The previous observation began before it returned "running"; use
        # that earlier boundary for a conservative upper bound.
        last_running = observed_begin
        time.sleep(threshold['pollSeconds'])
    else:
        raise ValueError('actual target loss was not observed')
    rto_deadline = last_running + threshold['maxRecoverySeconds']
    recovered = None
    lease_after = None
    while time.monotonic() < rto_deadline:
        probe_started = time.monotonic()
        try:
            if baseline_lease is not None:
                lease_after = lease_holder(plan['leaseObserver'])
                if not (lease_after and lease_after['live']
                        and lease_after['holder'] == recovery_role['coordinatorId']
                        and lease_after['epoch'] > baseline_lease['epoch']):
                    time.sleep(threshold['pollSeconds'])
                    continue
            with contextlib.closing(connect(recovery_env)) as client:
                receipt = execute_template(client, recovery_query[0], Path(plan['workload']).parent,
                                           expected, max(1, min(threshold['queryTimeoutSeconds'],
                                                                int(rto_deadline-time.monotonic()))),
                                           'recovery-probe', 0, evidence)
                if receipt['status'] == 'passed':
                    if baseline_lease is not None:
                        current_lease = lease_holder(plan['leaseObserver'])
                        required(current_lease and current_lease['live']
                                 and current_lease['holder'] == lease_after['holder']
                                 and current_lease['epoch'] == lease_after['epoch'],
                                 'leader changed while consuming recovery query')
                        lease_after = current_lease
                    recovered = time.monotonic()
                    break
                required(receipt['failureKind'] == 'query-failure',
                         'recovery returned an invalid/partial/wrong result')
        except (QueryFailure, OSError):
            # No retryable result claim: record an explicit connection error.
            evidence.record({'phase': 'recovery-probe', 'template': recovery_query[0]['id'], 'stream': 0,
                             'status': 'failed', 'errorType': 'connection-failed',
                             'elapsedMs': max((time.monotonic()-probe_started)*1000, 1e-9),
                             'steps': [], 'finishedAtNs': time.time_ns()})
        time.sleep(threshold['pollSeconds'])
    required(recovered is not None and recovered <= rto_deadline,
             'no verified consumed result within conservative recovery bound')
    # Require restoration, not simply a surviving query.
    if lease_after is not None:
        write_json(output / 'leader-after.json', lease_after)
    restored = await_phase(plan, 'baseline', output, 'restored')
    replacement = next(n for n in restored['nodes'] if n['name'] == target['name'])
    required(any(replacement.get(field) != original.get(field)
                 for field in ('container', 'process', 'restartCount')),
             'restored target lacks independently observed replacement/restart identity')
    restored_env = actual_environment(phase, restored, output, 'restored')
    after = run_round(plan, 'restored', restored_env, work, expected, binding, evidence)
    check_resources(plan, phase, restored, evidence)
    return {'status': 'passed-observed-scope', 'conservativeRecoverySeconds': recovered-last_running,
            'before': before, 'after': after, 'scope': 'observed target loss to correct consumed read result',
            'leaderTransitionVerified': baseline_lease is not None,
            'inFlightWriteAndPhysicalDrain': 'unverified'}


def run(plan_path, output, confirmed):
    plan = inputs(plan_path, confirmed)
    output.mkdir(parents=True, exist_ok=False)
    evidence = Evidence(output)
    result = {'status': 'failed', 'productionReady': False, 'mode': plan['mode'],
              'unverifiedReleaseEvidence': ['independent physical host inventory', 'SQL tenant isolation',
                                            'write commit uniqueness and physical drain',
                                            'scale efficiency and baseline comparison',
                                            'object-store lifecycle and external writer correctness',
                                            '7-day shadow/canary', 'signed release provenance and sign-off']}
    if plan['mode'] != 'soak':
        result['unverifiedReleaseEvidence'].append('72-hour soak')
    try:
        initial = attest(plan['platform'], plan['phases']['baseline'], plan['deploymentId'],
                         plan['minimumWorkerHosts'])
        write_json(output / 'initial-topology.json', initial)
        result['planSha256'] = file_digest(plan_path)
        result['harnessSha256'] = {name: file_digest(Path(__file__).with_name(name)) for name in (
            'run_production_acceptance.py', 'production_topology.py', 'run_tpc_suite.py', 'tpc_clients.py',
            'tpc_contract.py', 'tpc_catalog.py', 'tpc_results.py')}
        work = workload(Path(plan['workload']))
        data = qualify_generated_dataset(dataset(Path(plan['dataset'])))
        binding = catalog(Path(plan['binding']), data)
        expected = reference(Path(plan['reference']), work, data, binding)
        verifier = SimpleNamespace(dataset=Path(plan['dataset']), binding=Path(plan['binding']),
                                   catalog_verifier=Path(plan['catalogVerifier']))
        verify_catalog_process(verifier)
        mode = plan['mode']
        if mode in ('sustain', 'soak'):
            phase = plan['phases']['baseline']
            topology = attest(plan['platform'], phase, plan['deploymentId'], plan['minimumWorkerHosts'])
            write_json(output / 'baseline-topology.json', topology)
            env = actual_environment(phase, topology, output, 'baseline')
            result.update(steady(plan, phase, topology, env, work, expected, binding, evidence, output))
        elif mode == 'upgrade-rollback':
            result.update(upgrade_rollback(plan, work, expected, binding, evidence, output))
        else:
            result.update(failover(plan, work, expected, binding, evidence, output))
        verify_catalog_process(verifier)
        result['externalSnapshotsVerifiedBeforeAndAfter'] = True
        result['workloadId'] = work['workloadId']
        result['referenceId'] = expected['referenceId']
        result['bindingId'] = binding['bindingId']
        result['datasetId'] = data['datasetId']
    except Exception as error:
        result.update(status='failed', errorType=type(error).__name__)
        # Only validation messages generated here are exposed. Avoid arbitrary
        # subprocess/provider exception text in the evidence output.
        print(f'Acceptance stopped: {type(error).__name__}', file=sys.stderr)
    finally:
        evidence.close()
        write_json(output / 'acceptance-result.json', result)
    return 0 if result['status'] == 'passed-observed-scope' else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--confirm-disposable', required=True, help='exact deploymentId, never a default context')
    args = parser.parse_args()
    return run(args.plan, args.output_dir, args.confirm_disposable)


if __name__ == '__main__':
    sys.exit(main())
