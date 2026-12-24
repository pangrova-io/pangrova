"""Bounded deterministic V17 contract oracle; not a production state machine, IDL, storage or consensus implementation."""
from __future__ import annotations
import copy
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import unittest
from dataclasses import dataclass

BASE = '21d5bdfc80b46f3a6c75f0af0f29e894badd2674'
DATA = Path(__file__).resolve().parent


def reject(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def ledger():
    with (DATA / 'atomic-closure-edges.tsv').open() as f:
        return list(csv.DictReader(f, delimiter='\t'))


def require_atomic_projection(contract, placements, independently_proven=frozenset()):
    """Check one reviewed lower-bound relation hyperedge. Not full row-level placement authorization."""
    row = next(r for r in ledger() if r['contract'] == contract)
    members = row['members'].split(';')
    covered = all(m in placements for m in members)
    reject(covered, 'scope closure incomplete')
    if len({placements[m] for m in members}) > 1:
        reject(contract in independently_proven, 'unproved cross-group atomicity/retention')
    return True


def require_coverage(parent, children):
    reject(parent[0] < parent[1] and children, 'invalid coverage')
    ordered = sorted(children)
    reject(ordered[0][0] == parent[0] and ordered[-1][1] == parent[1], 'coverage boundary mismatch')
    reject(all(a < b for a, b in ordered), 'empty child')
    reject(all(left[1] == right[0] for left, right in zip(ordered, ordered[1:])), 'hole or overlap')


def require_merge(children):
    reject(bool(children), 'no source groups')
    ordered = sorted(children, key=lambda c: c[0])
    require_coverage((ordered[0][0][0], ordered[-1][0][1]), [c[0] for c in ordered])
    reject(len({(c[1], c[2]) for c in ordered}) == 1, 'different tenant or authority')
    reject(all(c[3] for c in ordered), 'source not frozen with complete proof')


def split_directory(parent_range, old_epoch, current_epoch, frozen, children):
    """Model outcome only: an atomic directory replacement is permitted after every child proof."""
    reject(old_epoch == current_epoch and frozen, 'source epoch/freeze mismatch')
    require_coverage(parent_range, [child[0] for child in children])
    reject(all(child[1] == old_epoch + 1 and child[2] for child in children), 'missing or wrong child install proof')
    return tuple(sorted(children))


def merge_receipts(source_receipts):
    merged={}
    for source in source_receipts:
        for op, checksum in source.items():
            reject(op not in merged or merged[op] == checksum,'original operation receipt collision')
            merged[op]=checksum
    return merged


@dataclass(frozen=True)
class Committed:
    sequence: int
    operation: str
    changes: tuple[tuple[str, str | None], ...]

    @property
    def canonical(self):
        return digest((self.operation, self.changes))


class TransferOracle:
    """Test-side observable state only: no durable, peer, wire, permission or native provider implementation."""
    def __init__(self):
        self.source = {'head': 'native-v1', 'acl': 'allowed', 'hold': 'native-v1', 'name': 'stable-name'}
        self.source_receipts = {}
        self.source_epoch = 7
        self.target_epoch = 8
        self.directory = ('source', 7, 1)
        self.transfer_id = 'transfer-fixture'
        self.state = 'ACTIVE_SOURCE'
        self.sequence = 0
        self.applied = 0
        self.log = []
        self.external_obligation_resolved = True
        self.target = None
        self.target_receipts = None
        self.install_marker = None
        self.final_revision = None
        self.readable_history = {'native-v1'}

    def source_write(self, epoch, group, operation, changes):
        reject(self.directory[:2] == (group, epoch) and group == 'source', 'stale route')
        reject(self.state in ('ACTIVE_SOURCE', 'COPYING'), 'source frozen')
        event = Committed(self.sequence + 1, operation, tuple(changes))
        old = self.source_receipts.get(operation)
        if old:
            reject(old[1] == event.canonical, 'same operation changed digest')
            return
        replacement = dict(self.source)
        for key, value in changes:
            if value is None:
                replacement.pop(key, None)
            else:
                replacement[key] = value
        self.source = replacement
        self.source_receipts[operation] = (event.sequence,event.canonical)
        self.log.append(event)
        self.sequence += 1

    def begin(self, transfer_id):
        reject(self.state == 'ACTIVE_SOURCE' and transfer_id == self.transfer_id, 'concurrent or wrong transfer')
        self.state = 'COPYING'
        self.applied = self.sequence
        self.target = dict(self.source)
        self.target_receipts = dict(self.source_receipts)

    def replay(self, event):
        reject(self.state in ('COPYING', 'FROZEN'), 'not replayable')
        if event.sequence <= self.applied:
            reject(self.target_receipts.get(event.operation) == (event.sequence,event.canonical), 'conflicting replay')
            return
        reject(event.sequence == self.applied + 1, 'gap in committed transaction groups')
        reject(event.operation not in self.target_receipts, 'operation reused at new position')
        replacement = dict(self.target)
        for key, value in event.changes:
            if value is None:
                replacement.pop(key, None)
            else:
                replacement[key] = value
        self.target = replacement
        self.target_receipts[event.operation] = (event.sequence,event.canonical)
        self.applied = event.sequence

    def freeze(self):
        reject(self.state == 'COPYING' and self.external_obligation_resolved, 'unresolved original external operation/drain')
        self.state = 'FROZEN'
        self.final_revision = self.sequence

    def install(self):
        reject(self.state == 'FROZEN' and self.applied == self.final_revision, 'incomplete target catch-up')
        reject(self.target == self.source and self.target_receipts == self.source_receipts, 'target digest/receipt mismatch')
        self.install_marker = (self.transfer_id, self.source_epoch, self.final_revision,
                               digest((self.target, self.target_receipts)))
        self.state = 'INSTALLED'

    def switch_directory(self, expected):
        reject(self.state == 'INSTALLED' and self.install_marker is not None, 'missing durable install')
        reject(expected == self.directory and expected[:2] == ('source', self.source_epoch), 'directory CAS mismatch')
        self.directory = ('target', self.target_epoch, expected[2] + 1)
        self.state = 'SWITCHED'

    def activate(self):
        reject(self.state == 'SWITCHED' and self.directory[:2] == ('target', self.target_epoch), 'uncommitted directory')
        self.state = 'ACTIVE_TARGET'

    def current_read(self, group, epoch):
        reject((group, epoch) == self.directory[:2], 'stale route')
        reject(self.state == 'ACTIVE_TARGET' and group == 'target' or
               self.state in ('ACTIVE_SOURCE', 'COPYING') and group == 'source', 'no active ordinary owner')
        state = self.target if group == 'target' else self.source
        reject(state['acl'] == 'allowed', 'current permission denied')
        return state['head']

    def original_receipt(self, operation, expected):
        reject(self.state == 'ACTIVE_TARGET', 'target not active')
        receipt=self.target_receipts.get(operation)
        reject(receipt is not None and receipt[1] == expected, 'different or absent receipt')
        return receipt[1]


class ClosureTests(unittest.TestCase):
    def test_ledger_exact_baseline_source(self):
        # Current checkout supplies committed baseline source, no private paths or live data.
        repo = Path.cwd()
        for row in ledger():
            blob = subprocess.check_output(['git', '-C', str(repo), 'rev-parse', BASE + ':' + row['source_path']], text=True).strip()
            self.assertEqual(blob, row['source_blob'])
        with (DATA/'cross-owner-closure.tsv').open() as stream:
            cross = list(csv.DictReader(stream, delimiter='\t'))
        evidence = repo/'.pangrova/metastore-v17/ownership'
        with (evidence/'relation-ownership-draft.tsv').open() as stream:
            original_relations = {x['relation'] for x in csv.DictReader(stream, delimiter='\t')}
        for row in ledger():
            self.assertTrue(all(m in original_relations or m == 'sdk:iceberg_tables' for m in row['members'].split(';')))
        with (evidence/'foreign-key-owner-edges.tsv').open() as stream:
            original_cross = {(x['source_relation'],x['target_relation'],x['constraint']) for x in csv.DictReader(stream,delimiter='\t') if x['cross_owner']=='true'}
        self.assertEqual({(x['source_relation'],x['target_relation'],x['constraint']) for x in cross}, original_cross)
        self.assertEqual(len(cross), 17)
        self.assertEqual(len({(x['source_relation'],x['target_relation'],x['constraint']) for x in cross}), 17)

    def test_original_global_auth_and_cdc_and_mv_not_naive_shards(self):
        for contract in ('AUTH-01', 'CDC-01', 'CDC-02', 'MV-01', 'MV-02', 'ICEBERG-01', 'PAIMON-01', 'LANCE-01'):
            row = next(r for r in ledger() if r['contract'] == contract)
            members = row['members'].split(';')
            self.assertTrue(require_atomic_projection(contract, {m:'A' for m in members}))
            with self.assertRaises(ValueError): require_atomic_projection(contract, {m:('B' if i==0 else 'A') for i,m in enumerate(members)})
            with self.assertRaises(ValueError): require_atomic_projection(contract, {m:'A' for m in members[1:]})

    def test_immutable_receipt_does_not_eliminate_current_hold(self):
        row = next(r for r in ledger() if r['contract']=='LANCE-02')
        placement = {m:('archive' if 'objects' in m else 'A') for m in row['members'].split(';')}
        with self.assertRaises(ValueError): require_atomic_projection('LANCE-02', placement)

    def test_split_coverage(self):
        require_coverage((0,100),[(50,100),(0,50)])
        for children in ([(0,50),(51,100)],[(0,60),(50,100)],[(1,100)],[(0,100),(100,100)]):
            with self.assertRaises(ValueError):require_coverage((0,100),children)

    def test_merge_compatible_sources(self):
        require_merge([((0,10),'tenant','auth',True),((10,20),'tenant','auth',True)])
        for children in ([((0,10),'tenant','auth',True),((10,20),'other','auth',True)],
                         [((0,10),'tenant','auth',True),((11,20),'tenant','auth',True)],
                         [((0,10),'tenant','auth',True),((10,20),'tenant','auth',False)]):
            with self.assertRaises(ValueError):require_merge(children)


    def test_split_requires_all_children_in_one_directory_decision(self):
        self.assertEqual(len(split_directory((0,100),7,7,True,[((0,50),8,True),((50,100),8,True)])),2)
        for children in ([((0,50),8,True),((50,100),8,False)], [((0,50),8,True),((50,100),9,True)]):
            with self.assertRaises(ValueError): split_directory((0,100),7,7,True,children)
        with self.assertRaises(ValueError):split_directory((0,100),7,8,True,[((0,100),8,True)])

    def test_merge_preserves_exact_operation_receipts(self):
        self.assertEqual(merge_receipts([{'a':'x'},{'a':'x','b':'y'}]), {'a':'x','b':'y'})
        with self.assertRaises(ValueError):merge_receipts([{'a':'x'},{'a':'other'}])


class TransferTests(unittest.TestCase):
    def setUp(self): self.m=TransferOracle(); self.m.begin(self.m.transfer_id)

    def test_preactivation_target_cannot_read(self):
        self.assertEqual(self.m.current_read('source',7),'native-v1')
        with self.assertRaises(ValueError):self.m.current_read('target',8)

    def test_exact_replay_and_gap(self):
        self.m.source_write(7,'source','c1',[('head','native-v2'),('receipt','known')]);event=self.m.log[-1]
        self.m.source_write(7,'source','c2',[('acl','denied'),('name','renamed')]);later=self.m.log[-1]
        with self.assertRaises(ValueError):self.m.replay(later)
        self.m.replay(event);self.m.replay(event);self.m.replay(later)
        with self.assertRaises(ValueError):self.m.replay(Committed(1,'c1',(('head','wrong'),)))
        with self.assertRaises(ValueError):self.m.replay(Committed(1,'c2',later.changes))
        self.assertEqual(self.m.target,self.m.source)

    def test_unknown_physical_operation_blocks_freeze(self):
        self.m.external_obligation_resolved=False
        with self.assertRaises(ValueError): self.m.freeze()
        self.assertEqual(self.m.current_read('source',7),'native-v1')

    def test_freeze_does_not_authorize_incomplete_install(self):
        self.m.source_write(7,'source','op',[('head','native-v2')]); self.m.freeze()
        with self.assertRaises(ValueError): self.m.install()
        with self.assertRaises(ValueError): self.m.source_write(7,'source','late',[('head','wrong')])
        self.m.replay(self.m.log[-1]);self.m.install()
        with self.assertRaises(ValueError): self.m.current_read('target',8)

    def test_corrupt_target_reference_cannot_install(self):
        self.m.freeze();self.m.target['hold']='wrong-native-version'
        with self.assertRaises(ValueError):self.m.install()

    def test_directory_ack_unknown_and_recovery(self):
        self.m.freeze();self.m.install(); previous=self.m.directory
        self.m.switch_directory(previous)
        after_restart=copy.deepcopy(self.m) # model of committed state only, not real persistence.
        with self.assertRaises(ValueError): after_restart.switch_directory(previous)
        with self.assertRaises(ValueError): after_restart.current_read('source',7)
        with self.assertRaises(ValueError): after_restart.current_read('target',8)
        after_restart.activate();self.assertEqual(after_restart.current_read('target',8),'native-v1')

    def test_revocation_during_copy_and_original_receipt(self):
        self.m.source_write(7,'source','revoke',[('acl','denied')]);event=self.m.log[-1]
        self.m.replay(event);self.m.freeze();self.m.install();self.m.switch_directory(self.m.directory);self.m.activate()
        with self.assertRaises(ValueError):self.m.current_read('target',8)
        self.assertEqual(self.m.original_receipt('revoke',event.canonical),event.canonical)
        with self.assertRaises(ValueError):self.m.original_receipt('revoke','different')
        self.assertIn('native-v1',self.m.readable_history) # retained version not authority to read after revoke.

    def test_concurrent_transfer_and_duplicate_operation(self):
        with self.assertRaises(ValueError):self.m.begin('other')
        self.m.source_write(7,'source','once',[('name','next')]);self.m.source_write(7,'source','once',[('name','next')]);
        self.assertEqual(self.m.sequence,1)
        with self.assertRaises(ValueError):self.m.source_write(7,'source','once',[('name','different')])


if __name__ == '__main__': unittest.main(verbosity=2)
