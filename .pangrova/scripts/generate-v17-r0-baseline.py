#!/usr/bin/env python3
"""Generate a reproducible V17 S01 source inventory from an immutable Git commit.

This explicitly does NOT query a running database, resolve dependencies, classify
field ownership, or qualify a new storage engine. Neither reads nor writes a live
authority. Run the corresponding R0 physical/semantic checks separately.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS = 'pangrova-metastore/pangrova-metastore-migrations/src/main/resources/'
REGISTRY = MIGRATIONS + 'META-INF/pangrova/schema-migrations.tsv'
PERSISTENCE = MIGRATIONS + 'META-INF/pangrova/persistence-state.tsv'
SHUFFLE_MIGRATIONS = MIGRATIONS + 'org/pangrova/shuffle/migration/'
XML_NS = {'m': 'http://maven.apache.org/POM/4.0.0'}
ENTRY_NAME = re.compile(
    r'Authorization|TransactionFence|Execution|Lease|Registry|Registration|Membership|Heartbeat|Authority|Ownership|'
    r'Catalog|Metadata|SystemTable|Snapshot|Publication|Receipt|Materialization|StreamDdl|'
    r'WorkerManager|TaskManager|Bootstrap|Flight|FileSpace|StageImport|Dataset|Shuffle|OriginalInput|OriginalArrowInput|BlobExtent')


def git(repo, *args):
    return subprocess.check_output(['git', '-C', str(repo), *args])


def git_tree(repo, commit):
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError('Pass an exact 40-character Git commit, not a moving ref.')
    if git(repo, 'rev-parse', commit + '^{commit}').decode().strip() != commit:
        raise ValueError('Expected an exact commit.')
    entries = {}
    for entry in git(repo, 'ls-tree', '-r', '-z', commit).split(b'\0'):
        if not entry:
            continue
        metadata, raw_path = entry.split(b'\t', 1)
        mode, kind, sha = metadata.decode('ascii').split()
        path = raw_path.decode('utf-8')
        if path in entries:
            raise ValueError('Repeated Git tree path: ' + path)
        entries[path] = {'mode': mode, 'kind': kind, 'blob': sha}
    return git(repo, 'rev-parse', commit + '^{tree}').decode().strip(), entries


def blob(repo, entries, path):
    if entries[path]['kind'] != 'blob' or entries[path]['mode'] not in {'100644', '100755'}:
        raise ValueError('Expected a regular Git blob: ' + path)
    return git(repo, 'cat-file', 'blob', entries[path]['blob'])


def tsv_rows(raw, width):
    result = []
    for line in raw.decode('utf-8').splitlines():
        if not line or line.startswith('#'):
            continue
        fields = line.split('\t')
        if len(fields) != width or any(not field for field in fields):
            raise ValueError('Malformed registry row: ' + line)
        result.append(fields)
    return result


def migration_records(repo, entries):
    rows = tsv_rows(blob(repo, entries, REGISTRY), 3)
    version_set, paths, result = set(), set(), []
    for version, checksum, resource in rows:
        number = int(version)
        if number <= 0 or number in version_set or not re.fullmatch(r'[0-9a-f]{64}', checksum):
            raise ValueError('Invalid or repeated migration version: ' + version)
        if not re.fullmatch(r'db/migration/V' + str(number) + r'__[^/]+\.sql', resource):
            raise ValueError('Migration resource does not match its version: ' + resource)
        version_set.add(number)
        path = MIGRATIONS + resource
        if path not in entries or path in paths:
            raise ValueError('Missing or duplicate original migration: ' + path)
        paths.add(path)
        actual = hashlib.sha256(blob(repo, entries, path)).hexdigest()
        if actual != checksum:
            raise ValueError('Original SQL checksum mismatch: ' + path)
        result.append({'version': number, 'path': path, 'sha256': actual, 'blob': entries[path]['blob']})
    canonical = {p for p in entries if p.startswith(MIGRATIONS + 'db/migration/') and p.endswith('.sql')}
    if paths != canonical:
        raise ValueError('Unregistered canonical SQL migration(s): ' + str(sorted(canonical - paths)))
    return sorted(result, key=lambda row: row['version'])


def shuffle_migration_records(repo, entries):
    # Shuffle's own Flyway version space is independent of canonical main.
    result, versions = [], set()
    for path, item in entries.items():
        if not path.startswith(SHUFFLE_MIGRATIONS) or not path.endswith('.sql'):
            continue
        match = re.fullmatch(r'V([1-9][0-9]*)__[^/]+[.]sql', path.removeprefix(SHUFFLE_MIGRATIONS))
        if not match or int(match[1]) in versions:
            raise ValueError('Invalid or repeated shuffle migration: ' + path)
        version = int(match[1])
        versions.add(version)
        result.append({'version': version, 'path': path, 'blob': item['blob'],
                       'sha256': hashlib.sha256(blob(repo, entries, path)).hexdigest()})
    if not result:
        raise ValueError('Expected the independently versioned shuffle migrations.')
    return sorted(result, key=lambda row: row['version'])


def persistence_rows(raw):
    result, seen = [], set()
    for schema, relation, kind, owner, disposition in tsv_rows(raw, 5):
        key = (schema, relation)
        if key in seen or kind not in {'table', 'view'}:
            raise ValueError('Duplicate or unknown physical registry item: ' + '.'.join(key))
        seen.add(key)
        result.append(dict(schema=schema, relation=relation, kind=kind, owner=owner, disposition=disposition))
    return sorted(result, key=lambda row: (row['schema'], row['relation']))


def pom_record(raw, path, sha):
    root = ET.fromstring(raw)
    def first(name):
        return root.findtext('m:' + name, default=None, namespaces=XML_NS)
    packaging = first('packaging') or 'jar'
    artifact = first('artifactId')
    if not artifact:
        raise ValueError('POM missing artifactId: ' + path)
    children = [node.text.strip() for node in root.findall('m:modules/m:module', XML_NS) if node.text]
    return {'path': path, 'blob': sha, 'artifact': artifact, 'packaging': packaging, 'modules': children}


def asset_list(entries, predicate):
    return [{'path': path, 'blob': item['blob']}
            for path, item in sorted(entries.items()) if item['kind'] == 'blob' and predicate(path)]


def selected_source(path):
    if '/src/main/' not in path or not path.endswith(('.java', '.proto', '.rs', '.xml', '.yml', '.yaml')):
        return False
    if path.startswith('pangrova-metastore/'):
        return True
    if path.startswith(('pangrova-connector/', 'pangrova-coordination/', 'pangrova-server/',
                        'pangrova-transport/', 'pangrova-metadata/', 'pangrova-security/',
                        'pangrova-generation/', 'pangrova-materialization/', 'pangrova-streaming/',
                        'pangrova-shuffle/', 'pangrova-worker/', 'pangrova-file/', 'pangrova-query/',
                        'pangrova-execution/', 'pangrova-protocol/', 'pangrova-scheduler/')):
        return ENTRY_NAME.search(Path(path).name) is not None
    return False


def generate(repo, commit):
    tree, entries = git_tree(repo, commit)
    poms = [pom_record(blob(repo, entries, p), p, e['blob']) for p, e in sorted(entries.items())
            if p == 'pom.xml' or p.endswith('/pom.xml')]
    root = ET.fromstring(blob(repo, entries, 'pom.xml'))
    versions = {child.tag.split('}')[-1]: child.text.strip() for child in root.findall('m:properties/*', XML_NS)
                if child.text and child.tag.split('}')[-1].endswith('.version')}
    migrations = migration_records(repo, entries)
    shuffle = shuffle_migration_records(repo, entries)
    relations = persistence_rows(blob(repo, entries, PERSISTENCE))
    cargo = tomllib.loads(blob(repo, entries, 'pangrova-lance/Cargo.toml').decode('utf-8'))
    cargo_lock = tomllib.loads(blob(repo, entries, 'pangrova-lance/Cargo.lock').decode('utf-8'))
    rust_versions = {name: sorted({p['version'] for p in cargo_lock['package'] if p['name'] == name})
                     for name in ('lance', 'prost', 'sha2', 'tokio', 'tonic', 'openraft', 'rocksdb')}
    assets = {
        'protocol': asset_list(entries, lambda p: p.endswith('.proto') and '/src/main/proto/' in p
                               or p.startswith('.pangrova/scripts/proto-descriptors/')),
        'rust_build': asset_list(entries, lambda p: Path(p).name in ('Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml')),
        'deployment_and_ci': asset_list(entries, lambda p: p.startswith(('deploy/', 'bin/', 'etc/', 'conf/',
                                                                         '.github/workflows/', '.github/actions/'))),
        'authority_and_system_table_source_candidates': asset_list(entries, selected_source),
        'native_contract_source': asset_list(entries, lambda p: p.startswith(('pangrova-lance/src/',
            'pangrova-lance/include/', 'pangrova-lance/bin/', 'pangrova-velox/src/', 'pangrova-velox/include/',
            'pangrova-velox/bin/', 'pangrova-filesystem/pangrova-filesystem-native/src/'))),
        'client_surfaces': asset_list(entries, lambda p: p.startswith('pangrova-client/') and
                                      ('/src/main/' in p or p.endswith(('.py', '.proto', 'pyproject.toml')))),
        'public_metadata_docs_and_ui_candidates': asset_list(entries, lambda p:
            p.startswith(('docs/sql-reference/', 'website/src/')) or
            p in ('docs/architecture/metadata.md', 'docs/architecture/distributed-writes.md',
                  'docs/architecture/security.md', 'docs/architecture/streaming.md')),
        'other_migration_sources': asset_list(entries, lambda p:
            '/src/main/resources/' in p and '/migration/' in p and p.endswith('.sql')
            and not p.startswith((MIGRATIONS + 'db/migration/', SHUFFLE_MIGRATIONS))),
        'source_catalog_manifests': asset_list(entries, lambda p: p in (REGISTRY, PERSISTENCE,
            '.pangrova/modules.yaml', '.pangrova/module-baseline.yaml', 'pom.xml')),
    }
    return {
        'schema': 1, 'scope': 'S01 committed-source inventory only',
        'commit': commit, 'tree': tree, 'tracked_entries': len(entries),
        'reactor': {'poms': poms, 'count': len(poms),
                    'metastore_count_including_aggregator': sum(p['path'].startswith('pangrova-metastore/') for p in poms),
                    'declared_root_version_properties': dict(sorted(versions.items()))},
        'main_schema_registry': {
            'registry': REGISTRY, 'persistence_registry': PERSISTENCE,
            'migration_count': len(migrations), 'last_migration': migrations[-1]['version'],
            'migration_checksums': migrations, 'registered_relation_count': len(relations),
            'registered_relation_kinds': dict(sorted(Counter(item['kind'] for item in relations).items())),
            'registered_relations': relations},
        'shuffle_schema_migrations': {'count': len(shuffle), 'last_migration': shuffle[-1]['version'],
                                      'source_checksums': shuffle},
        'existing_lance_rust': {'edition': cargo['package']['edition'],
                                'cargo_lock_versions': rust_versions,
                                'toolchain': tomllib.loads(blob(repo, entries, 'pangrova-lance/rust-toolchain.toml')
                                                           .decode('utf-8'))},
        'asset_counts': {name: len(values) for name, values in sorted(assets.items())},
        'assets': assets,
        'not_proven': [
            'Installed PostgreSQL/SDK-created relations, all columns, keys, sequences, triggers, views, grants and runtime writers',
            'Field-level authority mapping and original transaction / public behavior equivalence (S01/S02/S06)',
            'Resolved Maven dependency tree and native/Rust release qualification (S01/S03)',
            'Production migration, cutover, changed authority, or new Meta implementation',
        ],
    }


def normalize_maven_tree(raw, expected_artifacts):
    """Normalize an actual successful whole-reactor dependency:tree log, not POM guesses."""
    lines = raw.splitlines()
    if '[INFO] BUILD SUCCESS' not in lines:
        raise ValueError('Maven dependency:tree did not succeed.')
    header = re.compile(r'^\[INFO\] --- dependency:[^:]+:tree \(default-cli\) @ ([^ ]+) ---$')
    root = re.compile(r'^\[INFO\] ([^:\s]+:[^:\s]+:[^:\s]+:[^:\s]+)$')
    edge = re.compile(r'^\[INFO\] ((?:\|  |   )*)(?:\+-|\\-) (\S+(?: [^\t\r\n]+)?)$')
    artifact = None
    result = {}
    for line in lines:
        match = header.fullmatch(line)
        if match:
            artifact = match[1]
            if artifact in result:
                raise ValueError('Repeated dependency tree module: ' + artifact)
            result[artifact] = []
            continue
        if artifact is None:
            continue
        records = result[artifact]
        tree_root = root.fullmatch(line)
        if tree_root and not records:
            coordinate = tree_root[1]
            if coordinate.split(':')[1] != artifact:
                raise ValueError('Dependency tree root does not match module: ' + artifact)
            records.append((0, coordinate))
            continue
        child = edge.fullmatch(line)
        if child:
            depth = len(child[1]) // 3 + 1
            if not records or depth > records[-1][0] + 1:
                raise ValueError('Incomplete dependency tree: ' + artifact)
            records.append((depth, child[2]))
    if set(result) != set(expected_artifacts) or any(not rows for rows in result.values()):
        raise ValueError('Dependency tree is not the complete expected reactor.')
    return 'module\tdepth\tresolved_coordinate\n' + ''.join(
        f'{name}\t{depth}\t{coordinate}\n' for name, records in sorted(result.items())
        for depth, coordinate in records)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--commit', required=True, help='Exact 40-hex commit')
    parser.add_argument('--check', type=Path, help='Verify the existing snapshot byte-for-byte')
    parser.add_argument('--maven-tree-log', type=Path, help='Normalize an actual full successful Maven dependency:tree log instead of source JSON')
    args = parser.parse_args()
    data = generate(ROOT, args.commit)
    if args.maven_tree_log:
        result = normalize_maven_tree(args.maven_tree_log.read_text(encoding='utf-8'),
                                      {item['artifact'] for item in data['reactor']['poms']})
    else:
        result = json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + '\n'
    if args.check:
        if args.check.read_text(encoding='utf-8') != result:
            raise SystemExit('S01 source inventory differs from committed Git objects.')
        print('PASS: V17 S01 committed-source inventory matches exactly.')
    else:
        sys.stdout.write(result)


if __name__ == '__main__':
    main()
