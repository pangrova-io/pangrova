"""Directed test-only target apply checks using disposable synthetic files."""
import dataclasses
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from spool import Event, MigrationSpool, SourceIdentity, SourceObservation, SpoolRejected, sha
from target_oracle import TargetOracle

RAW=b'state:1:baseline\nstate:9:delete_me\n'
SOURCE=SourceIdentity('10000000000000000001','1','fixture_slot','test_decoding',
    '12345678-1234-5678-1234-567812345678','0/100',sha(RAW))
OBS=SourceObservation(SOURCE,'0/100','0/F0',True)
FIRST=(Event('0/0','1','BEGIN 1'),
       Event('0/110','1',"table public.scope_state: UPDATE: id[integer]:1 head[text]:'changed'"),
       Event('0/120','1',"table public.scope_receipt: INSERT: id[integer]:1 decision[text]:'accepted'"),
       Event('0/130','1','COMMIT 1'))
SECOND=(Event('0/0','2','BEGIN 2'),
        Event('0/140','2','table public.scope_state: DELETE: id[integer]:9'),
        Event('0/150','2','COMMIT 2'))


class TargetTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.d=Path(self.tmp.name)
        self.source=self.d/'spool.db';self.target=self.d/'target.db'
        with MigrationSpool(self.source,SOURCE,create=True) as s:
            self.base=s.base;self.first=s.append(OBS,'0/100','0/130',FIRST)
        with self.open(create=True) as t:self.snapshot=t.inspect()

    def tearDown(self):self.tmp.cleanup()
    def open(self,create=False):return TargetOracle(self.target,SOURCE,RAW,create=create)

    def test_successive_exact_source_groups_and_empty_interval(self):
        with MigrationSpool(self.source,SOURCE) as s,self.open() as t:
            self.assertEqual(t.migrate(s,OBS,self.base),self.first)
            self.assertEqual(t.inspect()[1],b'state:1:changed\nstate:9:delete_me\nreceipt:1:accepted\n')
            middle=s.append(OBS,'0/130','0/135',())
            self.assertEqual(t.migrate(s,OBS,self.first),middle)
            end=s.append(OBS,'0/135','0/150',SECOND)
            self.assertEqual(t.migrate(s,OBS,middle),end)
            final=t.inspect()
            self.assertEqual(final[1],b'state:1:changed\nreceipt:1:accepted\n')
            self.assertEqual(len(final[2]),2)
            self.assertEqual(t.migrate(s,OBS,end),end)
            self.assertEqual(t.inspect(),final)

    def test_group_or_checkpoint_interrupt_rolls_back_everything(self):
        with MigrationSpool(self.source,SOURCE) as s,self.open() as t:
            s.append(OBS,'0/130','0/150',SECOND)
            for phase in ('after_group','before_commit'):
                def fault(actual):
                    if actual==phase:raise RuntimeError('interrupt')
                with self.assertRaises(RuntimeError):t.migrate(s,OBS,self.base,fault=fault)
                self.assertEqual(t.inspect(),self.snapshot)

    def test_actual_process_death_before_and_after_commit(self):
        code="""from pathlib import Path
import os,sys
from test_target import SOURCE,RAW,OBS
from target_oracle import TargetOracle
from spool import MigrationSpool
p=Path(sys.argv[1]);phase=sys.argv[2]
with MigrationSpool(p/'spool.db',SOURCE) as s,TargetOracle(p/'target.db',SOURCE,RAW) as t:
    def fault(stage):
        if stage==phase:os._exit(73)
    t.migrate(s,OBS,s.base,fault=fault)
"""
        for phase in ('before_commit','after_commit'):
            self.assertEqual(subprocess.run([sys.executable,'-c',code,str(self.d),phase],
                            env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1')).returncode,73)
            with self.open() as t,MigrationSpool(self.source,SOURCE) as s:
                if phase=='before_commit':self.assertEqual(t.inspect(),self.snapshot)
                else:
                    self.assertEqual(t.checkpoint(),self.first)
                    with self.assertRaises(SpoolRejected):t.migrate(s,OBS,self.base)
                    self.assertEqual(t.migrate(s,OBS,self.first),self.first)
                    self.assertEqual(len(t.inspect()[2]),1)

    def test_unknown_old_restored_target_after_ack(self):
        old=self.d/'old.db';shutil.copyfile(self.target,old)
        with self.open() as t,MigrationSpool(self.source,SOURCE) as s:
            end=s.append(OBS,'0/130','0/150',SECOND);ack=SourceObservation(SOURCE,'0/150','0/110',True)
            s.acknowledge_observed(ack)
            self.assertEqual(t.migrate(s,ack,self.base),end);final=t.inspect()
        with TargetOracle(old,SOURCE,RAW) as t,MigrationSpool(self.source,SOURCE) as s:
            self.assertEqual(t.migrate(s,ack,self.base),end);self.assertEqual(t.inspect(),final)

    def test_target_state_and_receipt_divergence_disallow_replay(self):
        with self.open() as t,MigrationSpool(self.source,SOURCE) as s:
            t.db.execute("UPDATE state SET value='wrong' WHERE key=1")
            with self.assertRaises(SpoolRejected):t.migrate(s,OBS,self.base)
            t.db.execute("UPDATE state SET value='baseline' WHERE key=1")
            t.migrate(s,OBS,self.base);t.db.execute("DELETE FROM receipt")
            with self.assertRaises(SpoolRejected):t.migrate(s,OBS,self.first)

    def test_wrong_target_checkpoint_and_foreign_export(self):
        with self.open() as t,MigrationSpool(self.source,SOURCE) as s:
            t.db.execute("UPDATE checkpoint SET chain_sha=?",('0'*64,))
            with self.assertRaises(SpoolRejected):t.migrate(s,OBS,t.checkpoint())
        with self.assertRaises(SpoolRejected):TargetOracle(self.target,dataclasses.replace(SOURCE,database_oid='2'),RAW)
        with self.assertRaises(SpoolRejected):TargetOracle(self.d/'new.db',SOURCE,b'wrong',create=True)
        self.assertFalse((self.d/'new.db').exists())

    def test_manifest_change_after_open_rejected(self):
        with self.open() as t,MigrationSpool(self.source,SOURCE) as s:
            t.db.execute("UPDATE manifest SET baseline=?",(b'changed',))
            with self.assertRaises(SpoolRejected):t.migrate(s,OBS,self.base)
            self.assertEqual(t.inspect(),self.snapshot)

    def test_unsupported_original_change_rolls_back_entire_interval(self):
        bad=(Event('0/0','3','BEGIN 3'),Event('0/140','3',"table public.other: INSERT: id[integer]:2 name[text]:'bad'"),Event('0/150','3','COMMIT 3'))
        with self.open() as t,MigrationSpool(self.source,SOURCE) as s:
            s.append(OBS,'0/130','0/150',bad)
            with self.assertRaises(SpoolRejected):t.migrate(s,OBS,self.base)
            self.assertEqual(t.inspect(),self.snapshot)

    def test_original_missing_row_disallows_partial_effects(self):
        bad=(Event('0/0','3','BEGIN 3'),Event('0/140','3',"table public.scope_state: DELETE: id[integer]:99"),Event('0/150','3','COMMIT 3'))
        with self.open() as t,MigrationSpool(self.source,SOURCE) as s:
            s.append(OBS,'0/130','0/150',bad)
            with self.assertRaises(SpoolRejected):t.migrate(s,OBS,self.base)
            self.assertEqual(t.inspect(),self.snapshot)


if __name__=='__main__':unittest.main(verbosity=2)
