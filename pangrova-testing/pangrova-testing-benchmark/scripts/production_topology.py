"""Read-only acceptance observations for explicitly owned Docker/Kubernetes fixtures."""
import hashlib
import json
import math
import re
import subprocess
import time
from urllib.parse import urlsplit


def command(args):
    # No shell interpolation and no mutation commands. Do not copy arbitrary
    # command stderr into evidence (provider diagnostics can contain secrets).
    return subprocess.run(args, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, timeout=30).stdout.strip()


def document(run, args):
    return json.loads(run(args))


def require(value, message):
    if not value:
        raise ValueError(message)


class PhaseNotReady(ValueError):
    """An approved role is genuinely absent, unready, or on a different version."""


def pending(value, message):
    if not value:
        raise PhaseNotReady(message)


def sha_identity(value):
    require(isinstance(value, str) and value, 'missing observed identity')
    return hashlib.sha256(value.encode()).hexdigest()


def digest_id(value):
    require(isinstance(value, str) and re.fullmatch(r'sha256:[0-9a-f]{64}', value),
            'an immutable SHA256 image identity is required')
    return value


def integer(value, field):
    require(type(value) is int and value > 0, f'{field} must be a positive integer')
    return value


def endpoint(value):
    address = urlsplit(value)
    require(address.scheme in ('http', 'https') and address.hostname and address.port
            and not address.username and not address.password and not address.path
            and not address.query and not address.fragment,
            'endpoint must be an explicit HTTP(S) host and port without credentials')
    return address


def quantity(value, cpu=False):
    """Kubernetes resource quantity subset; only exact positive integral limits."""
    parsed = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([A-Za-z]*)', str(value))
    require(parsed is not None, 'unrecognized resource quantity')
    number, unit = parsed.groups()
    factor = ({'': 1e9, 'm': 1e6, 'u': 1e3, 'n': 1}
              if cpu else {'': 1, 'K': 1000, 'M': 1000**2, 'G': 1000**3, 'T': 1000**4,
                           'Ki': 1024, 'Mi': 1024**2, 'Gi': 1024**3, 'Ti': 1024**4})
    require(unit in factor, 'unsupported resource unit')
    from decimal import Decimal
    result = Decimal(number) * Decimal(str(factor[unit]))
    require(result == result.to_integral_value() and result >= 0, 'non-integral resource quantity')
    return int(result)


def docker_usage(value):
    parsed = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([KMGTP]i?B|B)', value.strip())
    require(parsed is not None, 'unrecognized Docker memory statistic')
    number, unit = parsed.groups()
    exponent = ('KMGTP'.index(unit[0]) + 1) if unit != 'B' else 0
    return int(float(number) * (1024 if 'i' in unit else 1000) ** exponent)


def context_name(value):
    return isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_./:@-]{0,255}', value)


def resource_name(value):
    return isinstance(value, str) and re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', value)


def docker_base(node):
    require(context_name(node.get('context')) and node['context'] != 'default',
            'explicit non-default Docker context required')
    require(context_name(node.get('service')), 'invalid approved Compose service')
    return ['docker', '--context', node['context']]


def kube_base(node):
    require(context_name(node.get('context')) and resource_name(node.get('namespace'))
            and node.get('namespaceUid') and resource_name(node.get('pod'))
            and resource_name(node.get('container')),
            'explicit Kubernetes context, namespace, namespace UID, Pod and container required')
    return ['kubectl', '--context', node['context']]


def docker_node(node, deployment, run, missing=False):
    base = docker_base(node)
    info = document(run, base + ['info', '--format', '{{json .}}'])
    require(info['ID'] == node['daemonId'], 'Docker daemon identity differs from the approved context')
    require(info['Name'] and info['NCPU'] > 0 and info['MemTotal'] > 0, 'missing Docker host inventory')
    # Resolve only the exact approved project's service. Never inspect unrelated
    # containers or enumerate a fleet.
    found = run(base + ['ps', '-a', '--no-trunc', '--format', '{{.ID}}', '--filter',
                        f'label=com.docker.compose.project={deployment}', '--filter',
                        f"label=com.docker.compose.service={node['service']}"]).splitlines()
    if missing and not found:
        return {'name': node['name'], 'present': False, 'observedAtNs': time.time_ns()}
    pending(found, 'approved Docker service is absent')
    require(len(found) == 1 and re.fullmatch(r'[0-9a-f]{64}', found[0]),
            'expected exactly one full container identity for approved service')
    container = document(run, base + ['inspect', found[0]])[0]
    labels = container['Config'].get('Labels') or {}
    require(labels.get('com.docker.compose.project') == deployment
            and labels.get('com.docker.compose.service') == node['service'],
            'container does not belong to the approved disposable service')
    require(container['Id'] == found[0], 'Docker container identity changed during inspection')
    state = container['State']
    running = state['Running'] is True and state['Pid'] > 0
    result = {
        'name': node['name'], 'role': node['role'], 'present': True, 'container': found[0],
        'host': info['Name'], 'hostIdentity': sha_identity(info['ID']),
        'machineIdentity': None, 'process': state['Pid'], 'running': running,
        'healthy': running and state.get('Health', {}).get('Status') == 'healthy',
        'restartCount': container.get('RestartCount'), 'oomKilled': state.get('OOMKilled', False),
        'imageDigest': container['Image'], 'endpoint': node['endpoint'],
        'cpuLimitNanos': container['HostConfig']['NanoCpus'],
        'memoryLimitBytes': container['HostConfig']['Memory'],
        'hostCpu': info['NCPU'], 'hostMemoryBytes': info['MemTotal'],
        'observedAtNs': time.time_ns(),
    }
    if missing:
        return result
    require(not result['oomKilled'], 'observed Docker container OOM')
    pending(result['healthy'], 'approved Docker role is not ready')
    image = document(run, base + ['image', 'inspect', digest_id(result['imageDigest'])])[0]
    require(image['Id'] == result['imageDigest'], 'Docker image identity changed')
    result['sourceRevision'] = image['Config'].get('Labels', {}).get('org.opencontainers.image.revision')
    result['sourceScope'] = 'observed-image-revision-label'
    require(container['Config'].get('Cmd', [])[:2] == ['start', node['role']],
            'container command does not identify the expected role')
    address = endpoint(node['endpoint'])
    role_port = '8080/tcp' if node['role'] == 'coordinator' else '8081/tcp'
    mappings = container['NetworkSettings']['Ports'].get(role_port) or []
    require(any(int(mapping['HostPort']) == address.port for mapping in mappings),
            'declared endpoint port is not published by the observed container')
    return result


def kube_node(node, deployment, run, missing=False):
    base = kube_base(node)
    namespace = document(run, base + ['get', 'namespace', node['namespace'], '-o', 'json'])
    require(namespace['metadata']['uid'] == node['namespaceUid']
            and namespace['metadata'].get('labels', {}).get('pangrova.io/acceptance-deployment') == deployment,
            'Kubernetes namespace does not have the approved disposable identity')
    scoped = base + ['-n', node['namespace']]
    raw = run(scoped + ['get', 'pod', node['pod'], '--ignore-not-found', '-o', 'json'])
    if missing and not raw:
        return {'name': node['name'], 'present': False, 'observedAtNs': time.time_ns()}
    pending(raw, 'approved Kubernetes Pod is absent')
    pod = json.loads(raw)
    require(pod['metadata']['name'] == node['pod']
            and pod['metadata'].get('labels', {}).get('component') == node['role'],
            'Kubernetes Pod role differs from manifest')
    status = pod['status']
    definitions = [c for c in pod['spec']['containers'] if c['name'] == node['container']]
    containers = [c for c in status.get('containerStatuses', []) if c['name'] == node['container']]
    require(len(definitions) == 1, 'missing approved Kubernetes role container')
    if missing and not containers:
        return {'name': node['name'], 'present': True, 'running': False,
                'container': pod['metadata']['uid'], 'observedAtNs': time.time_ns()}
    pending(containers, 'approved Kubernetes role container not started')
    require(len(containers) == 1, 'ambiguous observed Kubernetes role container')
    definition, observed = definitions[0], containers[0]
    limits = definition['resources']['limits']
    host = pod['spec'].get('nodeName')
    running = ('running' in observed['state'] and not pod['metadata'].get('deletionTimestamp'))
    result = {
        'name': node['name'], 'role': node['role'], 'present': True,
        'container': observed.get('containerID'), 'podUid': pod['metadata']['uid'],
        'process': observed.get('containerID'), 'running': running,
        'healthy': running and observed['ready'] is True,
        'restartCount': observed['restartCount'],
        'oomKilled': any(value.get('terminated', {}).get('reason') == 'OOMKilled'
                         for value in (observed.get('state', {}), observed.get('lastState', {}))),
        'imageDigest': observed.get('imageID', '').rsplit('@', 1)[-1],
        'endpoint': node['endpoint'], 'cpuLimitNanos': quantity(limits['cpu'], True),
        'memoryLimitBytes': quantity(limits['memory']), 'host': host,
        'observedAtNs': time.time_ns(),
    }
    if missing:
        return result
    require(not result['oomKilled'], 'observed Kubernetes container OOM')
    pending(result['healthy'], 'approved Kubernetes role is not ready')
    require('@' in definition['image'] and definition['image'].rsplit('@', 1)[-1] == result['imageDigest'],
            'Kubernetes role must use the observed immutable image digest, not a mutable tag')
    require(resource_name(host), 'invalid observed Kubernetes node name')
    machine = document(run, base + ['get', 'node', host, '-o', 'json'])
    require(machine['metadata']['uid'] == node['nodeUid'], 'Kubernetes Pod node UID differs from approved inventory')
    machine_id = machine['status'].get('nodeInfo', {}).get('machineID')
    require(machine_id, 'Kubernetes node did not report machine identity')
    result['hostIdentity'] = sha_identity(machine['metadata']['uid'])
    result['machineIdentity'] = sha_identity(machine_id)
    result['hostCpu'] = quantity(machine['status']['capacity']['cpu'], True) / 1e9
    result['hostMemoryBytes'] = quantity(machine['status']['capacity']['memory'])
    # Kubernetes reports immutable image IDs, not the OCI revision label.
    # The approved input binds this digest to source via its supplied release receipt.
    result['sourceRevision'] = node['sourceRevision']
    result['sourceScope'] = 'observed-pod-image-digest-declared-source-binding'
    return result


def observe_node(platform, node, deployment, run=command, missing=False):
    if platform == 'docker':
        return docker_node(node, deployment, run, missing)
    if platform == 'kubernetes':
        return kube_node(node, deployment, run, missing)
    raise ValueError('unsupported acceptance topology platform')


def attest(platform, phase, deployment, minimum_hosts, run=command):
    source = phase['sourceRevision']
    require(re.fullmatch(r'[0-9a-f]{40}', source), 'phase requires exact source commit')
    image = digest_id(phase['imageDigest'])
    nodes = phase['nodes']
    require(nodes and all(resource_name(n['name']) for n in nodes)
            and len({n['name'] for n in nodes}) == len(nodes), 'invalid node names')
    require(len({n['endpoint'] for n in nodes}) == len(nodes), 'role endpoints must be distinct')
    observed = []
    for node in nodes:
        require(node['role'] in ('coordinator', 'worker'), 'unknown acceptance role')
        endpoint(node['endpoint'])
        actual = observe_node(platform, node, deployment, run)
        require(actual['restartCount'] is not None and not actual['oomKilled'],
                'unobserved role restart state or OOM')
        pending(actual['healthy'], 'approved role is not ready')
        pending(actual['imageDigest'] == image and actual['sourceRevision'] == source,
                'role image or source differs from exact acceptance phase')
        for field in ('cpuLimitNanos', 'memoryLimitBytes'):
            require(actual[field] == integer(node[field], field), 'observed role resource limit mismatch')
        require(actual['process'] and actual['container'], 'missing role process identity')
        actual['declaredPhysicalHost'] = sha_identity(node['physicalHostId'])
        observed.append(actual)
    require(len({n['container'] for n in observed}) == len(observed), 'reused container identity')
    require(len({(n['hostIdentity'], n['process']) for n in observed}) == len(observed),
            'multiple roles share one observed process identity')
    workers = [n for n in observed if n['role'] == 'worker']
    require(workers and any(n['role'] == 'coordinator' for n in observed), 'both workers and coordinators required')
    require(len({n['hostIdentity'] for n in workers}) >= minimum_hosts
            and len({n['host'] for n in workers}) >= minimum_hosts
            and len({n['declaredPhysicalHost'] for n in workers}) >= minimum_hosts,
            'too few independently observed hosts or declared host identities')
    if platform == 'kubernetes':
        require(len({n['machineIdentity'] for n in workers}) >= minimum_hosts,
                'too few independently observed Kubernetes machine identities')
    # Reserve per-host aggregate limits and detect inconsistent inventories.
    for host in {n['hostIdentity'] for n in observed}:
        group = [n for n in observed if n['hostIdentity'] == host]
        require(len({n['declaredPhysicalHost'] for n in group}) == 1
                and len({(n['hostCpu'], n['hostMemoryBytes']) for n in group}) == 1,
                'one observed host maps to inconsistent inventory')
        require(sum(n['cpuLimitNanos'] for n in group) <= group[0]['hostCpu'] * 1e9
                and sum(n['memoryLimitBytes'] for n in group) <= group[0]['hostMemoryBytes'],
                'observed role resource limits exceed host capacity')
    return {'platform': platform, 'sourceRevision': source, 'imageDigest': image,
            'observedWorkerHosts': len({n['hostIdentity'] for n in workers}),
            'physicalHostScope': 'operator-declared-not-independently-verified',
            'nodes': observed, 'observedAtNs': time.time_ns()}


def resource_sample(platform, phase, deployment, initial, run=command):
    current = attest(platform, phase, deployment, initial['observedWorkerHosts'], run)
    first = {node['name']: node for node in initial['nodes']}
    definitions = {node['name']: node for node in phase['nodes']}
    for node in current['nodes']:
        old = first[node['name']]
        require(all(node.get(field) == old.get(field) for field in
                    ('container', 'podUid', 'process', 'hostIdentity', 'restartCount')),
                'role identity or restart count changed during steady workload')
        definition = definitions[node['name']]
        if platform == 'docker':
            stats = document(run, docker_base(definition) +
                             ['stats', '--no-stream', '--no-trunc', '--format', '{{json .}}', node['container']])
            require(stats['ID'] == node['container'], 'Docker stats identity mismatch')
            cpu = float(stats['CPUPerc'].rstrip('%')) / 100
            memory = docker_usage(stats['MemUsage'].split('/', 1)[0])
        else:
            row = run(kube_base(definition) + ['-n', definition['namespace'], 'top', 'pod',
                       definition['pod'], '--containers', '--no-headers']).splitlines()
            fields = [line.split() for line in row]
            matches = [p for p in fields if len(p) == 4 and p[0] == definition['pod']
                       and p[1] == definition['container']]
            require(len(matches) == 1, 'missing exact Kubernetes container resource metric')
            cpu = quantity(matches[0][2], True) / 1e9
            memory = quantity(matches[0][3])
        require(math.isfinite(cpu) and cpu >= 0 and memory >= 0, 'invalid resource sample')
        node.update(cpuUsedCores=cpu, memoryUsedBytes=memory,
                    cpuFraction=cpu / (node['cpuLimitNanos'] / 1e9),
                    memoryFraction=memory / node['memoryLimitBytes'])
    return current


def copy_client(platform, definition, observed, jar_in_image, output, run=command):
    """Read the packaged CLI from one attested role; no arbitrary remote file paths."""
    require(re.fullmatch(r'/opt/pangrova/cli/pangrova-client-cli-[A-Za-z0-9._-]+-exec\.jar',
                         jar_in_image), 'expected canonical packaged CLI path')
    output = output.resolve()
    require(not output.exists(), 'packaged CLI evidence file must be new')
    if platform == 'docker':
        run(docker_base(definition) + ['cp', f"{observed['container']}:{jar_in_image}", str(output)])
    elif platform == 'kubernetes':
        base = kube_base(definition) + ['-n', definition['namespace']]
        def uid():
            return document(run, base + ['get', 'pod', definition['pod'], '-o', 'json'])['metadata']['uid']
        require(uid() == observed['podUid'], 'Kubernetes role changed before reading packaged CLI')
        run(base + ['cp', '-c', definition['container'], f"{definition['pod']}:{jar_in_image}", str(output)])
        require(uid() == observed['podUid'], 'Kubernetes role changed while reading packaged CLI')
    else:
        raise ValueError('unsupported packaged client platform')
    require(output.is_file() and not output.is_symlink(), 'packaged CLI was not copied')
