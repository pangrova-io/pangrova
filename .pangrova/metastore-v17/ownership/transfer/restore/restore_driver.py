"""Test-only restoration matrix on actual synthetic source/spool/target copies.

Invoke only through the sealed S39 disposable Java source fixture. No source connections,
feedback, production authority, remote backup, or destructive recovery.
"""
from pathlib import Path
import os
import shutil
import sys
from spool import MigrationSpool, SpoolRejected, require
from spool_driver import source, observe
from target_driver import stage, check
from target_oracle import TargetOracle


def copy_exclusive(old, new):
    # Source is a closed exact local fixture file, no committed rollback journal pending.
    require(not Path(str(old)+'-journal').exists(), 'unresolved fixture journal before copy')
    require(old.stat().st_size <= 64*1024*1024, 'local fixture backup exceeds bound')
    with old.open('rb') as src,new.open('xb') as dst:
        shutil.copyfileobj(src,dst)
        dst.flush();os.fsync(dst.fileno())
    parent=os.open(new.parent,os.O_RDONLY)
    try: os.fsync(parent)
    finally: os.close(parent)


def save_first(path):
    identity=source(path); obs=observe(path,identity,'before1.tsv')
    require((path/'baseline.txt').stat().st_size <= 256*1024, 'fixture baseline exceeds bound')
    raw=(path/'baseline.txt').read_bytes()
    first=path/'first-target.sqlite'
    with MigrationSpool(path/'migration-staging.sqlite',identity) as spool:
        with TargetOracle(first,identity,raw,create=True) as target:
            applied=target.migrate(spool,obs,spool.base)
            require(applied.batch_no==1 and target.inspect()[0]==applied,'first exact target apply missing')
    # This is an actual first-boundary copy made before the later source commit/feedback,
    # not reconstructed from current state by truncating tables.
    copy_exclusive(path/'migration-staging.sqlite',path/'first-spool.sqlite')
    copy_exclusive(first,path/'first-target-copy.sqlite')
    print('ACTUAL_FIRST_BOUNDARY_CLOSED_SOURCE_SPOOL_AND_TARGET_BACKUP=PASS')


def rejected(target, spool, observation):
    before=target.inspect()
    try: target.migrate(spool,observation,before[0])
    except SpoolRejected as error:
        require('source ahead of complete recoverable spool' in str(error),
                'unexpected reason for restored old spool rejection')
    else: raise AssertionError('source-ahead old spool was accepted')
    require(target.inspect()==before,'refused restore mutated target')


def restore_matrix(path):
    identity=source(path); obs=observe(path,identity,'after2.tsv')
    require((path/'baseline.txt').stat().st_size <= 256*1024, 'fixture baseline exceeds bound')
    raw=(path/'baseline.txt').read_bytes()
    old_spool=path/'first-spool.sqlite'; new_spool=path/'migration-staging.sqlite'
    old_target=path/'first-target-copy.sqlite'; new_target=path/'target.sqlite'
    copy_exclusive(old_target,path/'pair-old-target.sqlite')
    copy_exclusive(new_target,path/'pair-new-target.sqlite')
    with MigrationSpool(old_spool,identity) as spool:
        require(spool.checkpoint().batch_no==1,'not actual earlier spool boundary')
        with TargetOracle(path/'pair-old-target.sqlite',identity,raw) as target:
            require(target.checkpoint().batch_no==1,'not actual earlier target boundary')
            rejected(target,spool,obs)
        with TargetOracle(path/'pair-new-target.sqlite',identity,raw) as target:
            require(target.checkpoint().batch_no==2,'not actual later target boundary')
            rejected(target,spool,obs)
    print('ACTUAL_OLD_SPOOL_WITH_EITHER_TARGET_REFUSES_SOURCE_AHEAD_NO_WRITES=PASS')

    with MigrationSpool(new_spool,identity) as spool,TargetOracle(new_target,identity,raw) as current:
        exact=current.inspect()
        with TargetOracle(path/'pair-old-target.sqlite',identity,raw) as restored:
            first=restored.inspect()
            require(first[0].batch_no==1 and len(first[2])==4,'first exact source receipt prefix missing')
            end=restored.migrate(spool,obs,first[0])
            final=restored.inspect()
            require(end==exact[0] and final==exact and final[2][:len(first[2])]==first[2],
                    'restored target did not retain original committed receipt prefix and exact final state')
        with TargetOracle(path/'pair-new-target.sqlite',identity,raw) as restored:
            require(restored.inspect()==exact and restored.migrate(spool,obs,exact[0])==exact[0]
                    and restored.inspect()==exact,'complete restored pair changed on replay')
    print('ACTUAL_CURRENT_SPOOL_REPAIRS_OLD_TARGET_AND_EXACT_CURRENT_PAIR_IDEMPOTENT=PASS')


def main():
    path,mode=sys.argv[1:]; path=Path(path)
    if mode=='verify_target':
        check(path);restore_matrix(path)
    else:
        stage([str(path),mode])
        if mode=='stage1':save_first(path)


if __name__=='__main__':main()
