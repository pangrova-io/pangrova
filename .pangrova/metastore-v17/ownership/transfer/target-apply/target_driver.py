"""Actual source fixture bridge, scoped entirely to disposable local test files."""
from pathlib import Path
import shutil
import sys
from spool import MigrationSpool, SpoolRejected, require
from spool_driver import main as stage, source, observe
from target_oracle import TargetOracle


def check(path):
    identity=source(path); obs=observe(path,identity,'after2.tsv')
    require((path/'baseline.txt').stat().st_size<=256*1024 and
            (path/'final-state.txt').stat().st_size<=256*1024,'synthetic source projection exceeds bound')
    raw=(path/'baseline.txt').read_bytes()
    oracle=path/'target.sqlite'; old=path/'old-target.sqlite'
    with MigrationSpool(path/'migration-staging.sqlite',identity) as spool:
        with TargetOracle(oracle,identity,raw,create=True) as target:
            base=target.inspect()
        with oracle.open("rb") as src,old.open("xb") as dst:
            shutil.copyfileobj(src,dst)
        with TargetOracle(oracle,identity,raw) as target:
            def abort(stage):
                if stage=='after_group': raise RuntimeError('synthetic interruption')
            try: target.migrate(spool,obs,base[0],fault=abort)
            except RuntimeError: pass
            else: raise AssertionError('interruption not observed')
            require(target.inspect()==base,'partial original transaction escaped target rollback')
            end=target.migrate(spool,obs,base[0])
            require(end==spool.checkpoint(),'actual target checkpoint differs from spool')
        with TargetOracle(oracle,identity,raw) as target:
            applied=target.inspect()
            require(applied[1]==(path/'final-state.txt').read_bytes() and len(applied[2])==5,
                    'actual target differs from independent exact source SQL projection or receipt count')
            require(target.migrate(spool,obs,end)==end and target.inspect()==applied,'current replay changed target')
            try: target.migrate(spool,obs,base[0])
            except SpoolRejected: pass
            else: raise AssertionError('stale target CAS accepted')
        with TargetOracle(old,identity,raw) as restored:
            require(restored.inspect()==base,'old target baseline not exact')
            require(restored.migrate(spool,obs,base[0])==end and restored.inspect()==applied,
                    'old target restore does not reproduce exact source/receipts/checkpoint')
    print('ACTUAL_TARGET_ATOMIC_ROLLBACK_AND_EXACT_SQL_STATE_RECEIPTS_CHECKPOINT=PASS')
    print('ACTUAL_TARGET_EXACT_REPLAY_AND_OLD_RESTORE_AFTER_SOURCE_CONFIRMATION=PASS')


if __name__=='__main__':
    path,mode=sys.argv[1:]
    if mode=='verify_target': check(Path(path))
    else: stage([path,mode])
