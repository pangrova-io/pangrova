"""Directed offline durable-spool tests. All paths are newly allocated local synthetic fixtures."""
import dataclasses
import os
import shutil
import concurrent.futures
import threading
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from spool import Checkpoint, Event, MigrationSpool, SourceIdentity, SourceObservation, SpoolRejected

SOURCE=SourceIdentity('10000000000000000001','1','fixture_slot','test_decoding',
                      '12345678-1234-5678-1234-567812345678','0/100','1'*64)

def observation(confirmed='0/100',restart='0/F0',identity=SOURCE):
    return SourceObservation(identity,confirmed,restart,True)


def group(xid,begin,row,commit,name='value'):
    return (Event(begin,xid,'BEGIN '+xid),Event(row,xid,'table public.fixture: INSERT: name[text]:\''+name+'\''),
            Event(commit,xid,'COMMIT '+xid))

FIRST=group('21','0/120','0/130','0/140')
SECOND=group('22','0/150','0/160','0/170')


class SpoolTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.path=Path(self.temp.name)/'spool.db'
    def tearDown(self): self.temp.cleanup()

    def open(self,create=False,**kw): return MigrationSpool(self.path,SOURCE,create=create,**kw)

    def test_new_atomic_spool_frontier_and_exact_readback(self):
        with self.open(create=True) as spool:
            base=spool.checkpoint(); self.assertEqual(base.through_lsn,'0/100')
            first=spool.append(observation(),'0/100','0/145',FIRST)
            repeated=spool.append(observation(),'0/100','0/145',FIRST)
            self.assertEqual(first,repeated)
            self.assertEqual(first.batch_no,1)
            txs,final=spool.replay(base,observation());self.assertEqual(final,first)
            self.assertEqual(tuple(t.events for t in txs),(FIRST,))
        with self.open() as reopened:self.assertEqual(reopened.checkpoint(),first)

    def test_lsn_order_is_commit_group_order_not_global_row_order(self):
        # Transaction 31 began before 32 but commits after it; its earlier row LSN
        # can be before the previous emitted commit and even before the batch start.
        earlier=group('32','0/120','0/130','0/140')
        later=group('31','0/F1','0/F2','0/160')
        with self.open(create=True) as spool:
            end=spool.append(observation(),'0/100','0/165',earlier+later)
            txs,_=spool.replay(spool.base,observation())
            self.assertEqual([(t.xid,t.commit_lsn) for t in txs],[('32','0/140'),('31','0/160')])
            self.assertEqual(end.through_lsn,'0/165')

    def test_partial_nested_and_mixed_xid_rejected_without_frontier_change(self):
        mixed=(FIRST[0],Event('0/130','22','table public.fixture: INSERT: v[text]:\'x\''),FIRST[2])
        nested=(FIRST[0],SECOND[0],SECOND[1],SECOND[2])
        for bad in (FIRST[:-1],mixed,nested,(FIRST[1],FIRST[2]),FIRST+(FIRST[0],),tuple(reversed(FIRST))):
            with self.subTest(bad=bad):
                if not self.path.exists():
                    with self.open(create=True):pass
                with self.open() as spool:
                    with self.assertRaises(SpoolRejected):spool.append(observation(),'0/100','0/200',bad)
                    self.assertEqual(spool.checkpoint(),spool.base)

    def test_gap_overlap_and_divergent_duplicate_rejection(self):
        with self.open(create=True) as spool:
            c=spool.append(observation(),'0/100','0/145',FIRST)
            for start,end in [('0/146','0/180'),('0/140','0/180')]:
                with self.assertRaises(SpoolRejected):spool.append(observation(),start,end,SECOND)
            with self.assertRaises(SpoolRejected):spool.append(observation(),'0/100','0/145',group('21','0/120','0/130','0/140','changed'))
            self.assertEqual(spool.checkpoint(),c)

    def test_empty_observed_interval_preserves_exact_cut(self):
        with self.open(create=True) as spool:
            c=spool.append(observation(),'0/100','0/110',())
            self.assertEqual(spool.replay(spool.base,observation()),((),c))
            self.assertNotEqual(spool.base.chain_sha256,c.chain_sha256)

    def test_exact_old_target_resume_after_source_feedback(self):
        with self.open(create=True) as spool:
            one=spool.append(observation(),'0/100','0/145',FIRST)
            spool.acknowledge_observed(observation('0/145'))
            two=spool.append(observation('0/145'),'0/145','0/180',SECOND)
            spool.acknowledge_observed(observation('0/180','0/120'))
        with self.open() as spool:
            all_txs,checkpoint=spool.replay(spool.base,observation('0/180','0/140'))
            self.assertEqual(checkpoint,two);self.assertEqual(len(all_txs),2)
            tail,_=spool.replay(one,observation('0/180','0/140'));self.assertEqual(len(tail),1)
            self.assertEqual(all_txs[1],tail[0]);self.assertNotEqual(all_txs[0].operation_id,tail[0].operation_id)
            self.assertEqual(spool.replay(two,observation('0/180','0/140')),((),two))

    def test_source_ahead_or_regressed_or_changed_refuses(self):
        with self.open(create=True) as spool:
            first=spool.append(observation(),'0/100','0/145',FIRST)
            spool.acknowledge_observed(observation('0/145'))
            for bad in (observation('0/146'),observation('0/140'),
                        dataclasses.replace(observation('0/145'),continuity_verified=False),
                        observation(identity=dataclasses.replace(SOURCE,slot='replacement'))):
                with self.assertRaises(SpoolRejected):spool.replay(spool.base,bad)
            with self.assertRaises(SpoolRejected):spool.acknowledge_observed(observation('0/146'))
            self.assertEqual(spool.checkpoint(),first)

    def test_old_target_checkpoint_hash_or_partial_lsn_refuses(self):
        with self.open(create=True) as spool:
            checkpoint=spool.append(observation(),'0/100','0/145',FIRST)
            for bad in (dataclasses.replace(checkpoint,through_lsn='0/140'),
                        dataclasses.replace(checkpoint,chain_sha256='2'*64),
                        dataclasses.replace(checkpoint,source_sha256='3'*64),
                        dataclasses.replace(checkpoint,batch_no=99)):
                with self.assertRaises(SpoolRejected):spool.replay(bad,observation())

    def test_capacity_never_evicts_existing_receipt(self):
        with self.open(create=True,max_batches=1,max_events=3,max_event_bytes=256,max_bytes=500) as spool:
            first=spool.append(observation(),'0/100','0/145',FIRST)
            with self.assertRaises(SpoolRejected):spool.append(observation(),'0/145','0/180',SECOND)
            self.assertEqual(spool.checkpoint(),first)
            self.assertEqual(len(spool.replay(spool.base,observation())[0]),1)
        with self.assertRaises(SpoolRejected):self.open(max_batches=2,max_events=3,max_event_bytes=256,max_bytes=500)

    def test_bounded_input_iterator_and_payload(self):
        with self.open(create=True,max_events=3,max_event_bytes=256) as spool:
            count=0
            def more():
                nonlocal count
                while True:
                    count+=1;yield FIRST[0]
            with self.assertRaises(SpoolRejected):spool.append(observation(),'0/100','0/145',more())
            self.assertEqual(count,4)
            with self.assertRaises(SpoolRejected):spool.append(observation(),'0/100','0/145',group('21','0/120','0/130','0/140','x'*1000))
            self.assertEqual(spool.checkpoint(),spool.base)

    def test_no_reuse_or_missing_spool(self):
        with self.assertRaises(SpoolRejected):self.open()
        with self.open(create=True):pass
        with self.assertRaises(FileExistsError):self.open(create=True)
        with self.assertRaises(SpoolRejected):MigrationSpool(self.path,dataclasses.replace(SOURCE,export_id='22345678-1234-5678-1234-567812345678'))

    def test_detects_corrupt_payload_index_frontier_source_confirmation(self):
        statements=["UPDATE batch SET payload=X'00'", "DELETE FROM tx_index", "UPDATE frontier SET through_lsn='0/140'",
                    "UPDATE manifest SET source_confirmed='0/120'", "UPDATE batch SET tx_count=0",
                    "UPDATE manifest SET source_sha='bad'", "DROP TABLE frontier"]
        for statement in statements:
            with self.subTest(statement=statement), tempfile.TemporaryDirectory() as tmp:
                path=Path(tmp)/'spool.db'
                with MigrationSpool(path,SOURCE,create=True) as spool:spool.append(observation(),'0/100','0/145',FIRST)
                with sqlite3.connect(path) as db:db.execute(statement)
                with self.assertRaises(SpoolRejected):MigrationSpool(path,SOURCE)

    def _crash(self, phase):
        # Abrupt process exit without destructors/rollback, a real local restart.
        script='''from test_spool import *\nfrom spool import MigrationSpool\nfrom pathlib import Path\nimport os,sys\ns=MigrationSpool(Path(sys.argv[1]),SOURCE)\ns.append(observation(), '0/100','0/145',FIRST,fault=lambda phase:os._exit(73) if phase==sys.argv[2] else None)\nos._exit(0)'''
        result=subprocess.run([sys.executable,'-c',script,str(self.path),phase],cwd=Path(__file__).parent,
                              env={**os.environ,'PYTHONDONTWRITEBYTECODE':'1'},capture_output=True,timeout=20)
        self.assertEqual(result.returncode,73,result.stderr)

    def test_real_process_crash_before_local_commit_rolls_back(self):
        with self.open(create=True):pass
        self._crash('before_commit')
        with self.open() as spool:
            self.assertEqual(spool.checkpoint(),spool.base)
            self.assertEqual(spool.append(observation(),'0/100','0/145',FIRST).batch_no,1)

    def test_real_process_crash_after_local_commit_before_source_feedback(self):
        with self.open(create=True):pass
        self._crash('after_commit')
        with self.open() as spool:
            committed=spool.checkpoint()
            self.assertEqual(committed.batch_no,1)
            self.assertEqual(spool.append(observation(),'0/100','0/145',FIRST),committed)
            spool.acknowledge_observed(observation('0/145'))
            self.assertEqual(len(spool.replay(spool.base,observation('0/145'))[0]),1)

    def test_total_input_bound_checked_while_consuming_iterator(self):
        with self.open(create=True,max_bytes=300,max_event_bytes=256) as spool:
            count=0
            def many():
                nonlocal count
                while True:
                    count+=1
                    yield Event('0/120','21','table public.fixture: INSERT: value[text]:\''+'x'*100+'\'')
            with self.assertRaises(SpoolRejected):spool.append(observation(),'0/100','0/145',many())
            self.assertLess(count,4)
            self.assertEqual(spool.checkpoint(),spool.base)

    def test_fresh_append_returns_own_receipt_even_if_peer_advances_after_commit(self):
        with self.open(create=True) as original:
            peer_receipts=[]
            def peer_after_commit(phase):
                if phase=='after_commit':
                    with self.open() as peer:
                        peer_receipts.append(peer.append(observation(),'0/145','0/180',SECOND))
            first=original.append(observation(),'0/100','0/145',FIRST,fault=peer_after_commit)
            self.assertEqual(first.batch_no,1)
            self.assertEqual(first.through_lsn,'0/145')
            self.assertEqual(original.checkpoint(),peer_receipts[0])
            self.assertEqual(original.checkpoint().batch_no,2)
            self.assertEqual(original.append(observation(),'0/100','0/145',FIRST),first)

    def test_restored_older_spool_copy_refuses_source_confirmed_ahead(self):
        with self.open(create=True) as spool:
            spool.append(observation(),'0/100','0/145',FIRST)
            spool.acknowledge_observed(observation('0/145'))
        restored=Path(self.temp.name)/'older-durable-spool.db'
        shutil.copyfile(self.path,restored)
        with self.open() as spool:
            spool.append(observation('0/145'),'0/145','0/180',SECOND)
            spool.acknowledge_observed(observation('0/180'))
        with MigrationSpool(restored,SOURCE) as older:
            with self.assertRaises(SpoolRejected):older.replay(older.base,observation('0/180','0/140'))
        with self.open() as intact:
            self.assertEqual(len(intact.replay(intact.base,observation('0/180'))[0]),2)

    def test_atomic_local_competing_writers_cannot_create_two_frontiers(self):
        with self.open(create=True):pass
        barrier=threading.Barrier(2)
        different=group('21','0/120','0/130','0/140','conflicting bytes')
        def stage(events):
            with self.open() as spool:
                barrier.wait(timeout=5)
                try: return spool.append(observation(),'0/100','0/145',events)
                except SpoolRejected:return None
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            a=executor.submit(stage,FIRST);b=executor.submit(stage,different)
            outcomes=[a.result(timeout=10),b.result(timeout=10)]
        self.assertEqual(sum(outcome is not None for outcome in outcomes),1)
        with self.open() as spool:
            self.assertEqual(spool.checkpoint().batch_no,1)
            self.assertEqual(len(spool.replay(spool.base,observation())[0]),1)

    def test_ack_lost_then_observe_only_exact_covered_position(self):
        with self.open(create=True) as spool:checkpoint=spool.append(observation(),'0/100','0/145',FIRST)
        # Source ack happened externally; local observed ACK not yet recorded. Durable
        # spool covers exact source confirmation, so original operation can be replayed.
        with self.open() as spool:
            self.assertEqual(spool.replay(spool.base,observation('0/145'))[1],checkpoint)
            spool.acknowledge_observed(observation('0/145'))
            with self.assertRaises(SpoolRejected):spool.replay(spool.base,observation('0/146'))


if __name__=='__main__': unittest.main(verbosity=2)
