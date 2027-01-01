"""Test-only bridge from an independently observed synthetic PG fixture to the offline spool.
No source connection, source feedback or target side effects. Raw input TSV is only synthetic fixture data.
"""
from pathlib import Path
import sys
from spool import Event, MigrationSpool, SourceIdentity, SourceObservation, require


def fields(path):
    require(path.stat().st_size<=4096,'fixture metadata exceeds bound')
    result={}
    for line in path.read_text().splitlines():
        key,value=line.split('\t',1)
        require(key not in result,'duplicate fixture metadata field')
        result[key]=value
    return result


def source(path):
    return SourceIdentity(**fields(path/'source.tsv'))


def observe(path, identity, name):
    observed=fields(path/name)
    require(observed.pop('continuity', None)=='exclusive-synthetic-export', 'source continuity unproved')
    return SourceObservation(identity,continuity_verified=True,**observed)


def events(path):
    require(path.stat().st_size<=4*1024*1024,'synthetic input file exceeds bound')
    result=[]
    with path.open() as stream:
        for line in stream:
            position,xid,raw=line.rstrip('\n').split('\t',2)
            result.append(Event(position,xid,raw))
            require(len(result)<=1024,'fixture input bound exceeded')
    return tuple(result)


def main(args):
    require(len(args)==2,'usage: spool_driver.py OUTPUT mode')
    path=Path(args[0]); mode=args[1];identity=source(path)
    db=path/'migration-staging.sqlite'
    if mode=='stage1':
        current=observe(path,identity,'before1.tsv');first=events(path/'events1.tsv')
        with MigrationSpool(db,identity,create=True) as spool:
            cp=spool.append(current,identity.base_lsn,first[-1].lsn,first)
        with MigrationSpool(db,identity) as reopened:
            require(reopened.checkpoint()==cp,'durable reopen did not retain staged first commit boundary')
            require(reopened.append(current,identity.base_lsn,first[-1].lsn,first)==cp,'exact replay changed first receipt')
            txs,through=reopened.replay(reopened.base,current)
            require(through==cp and tuple(e for t in txs for e in t.events)==first,'first exact transaction spool readback mismatch')
        print('ACTUAL_FIRST_INTERVAL_ATOMIC_SPOOL_READBACK_BEFORE_FEEDBACK=PASS')
    elif mode=='observe1':
        current=observe(path,identity,'after1.tsv');first=events(path/'events1.tsv')
        with MigrationSpool(db,identity) as spool:
            txs,cp=spool.replay(spool.base,current)
            require(tuple(e for t in txs for e in t.events)==first and cp.through_lsn==first[-1].lsn,
                    'first source-confirmed old-target replay mismatch')
            spool.acknowledge_observed(current)
        print('ACTUAL_SOURCE_CONFIRMED_FIRST_INTERVAL_COVERED_BY_DURABLE_SPOOL=PASS')
    elif mode=='stage2':
        current=observe(path,identity,'before2.tsv');second=events(path/'events2.tsv')
        with MigrationSpool(db,identity) as spool:
            previous=spool.checkpoint()
            cp=spool.append(current,previous.through_lsn,second[-1].lsn,second)
        with MigrationSpool(db,identity) as reopened:
            require(reopened.checkpoint()==cp,'second durable reopen checkpoint differs')
            tail,through=reopened.replay(previous,current)
            require(through==cp and tuple(e for t in tail for e in t.events)==second,'second exact ordered group differs')
        print('ACTUAL_CONTIGUOUS_SECOND_INTERVAL_DURABLE_BEFORE_FEEDBACK=PASS')
    elif mode=='observe2':
        current=observe(path,identity,'after2.tsv');first=events(path/'events1.tsv');second=events(path/'events2.tsv')
        with MigrationSpool(db,identity) as spool:
            all_tx,cp=spool.replay(spool.base,current)
            require(tuple(e for t in all_tx for e in t.events)==first+second,'restored base exact replay differs')
            spool.acknowledge_observed(current)
            require(spool.replay(cp,current)==((),cp),'complete target checkpoint unexpectedly replayed')
        print('ACTUAL_RESTORED_OLD_TARGET_REPLAY_AFTER_SECOND_FEEDBACK=PASS')
    else: raise ValueError('unsupported synthetic bridge operation')


if __name__=='__main__':main(sys.argv[1:])
