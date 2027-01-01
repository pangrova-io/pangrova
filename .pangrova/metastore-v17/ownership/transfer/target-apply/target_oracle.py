"""Disposable local target atomicity oracle for the S38 synthetic source fixture only.

No production command format, authentication, network, provider or Raft implementation.
"""
from __future__ import annotations
import os
import re
import sqlite3
from pathlib import Path
from spool import Checkpoint, canonical, lsn, require, sha, SourceIdentity, SpoolRejected

LIMIT = 4096
ROW = re.compile(r"(state|receipt):([1-9][0-9]{0,8}):([A-Za-z_]{1,64})\n")
CHANGE = re.compile(r"table public.scope_(state|receipt): (INSERT|UPDATE|DELETE): id\[integer\]:([1-9][0-9]{0,8})(?: (head|decision)\[text\]:'([A-Za-z_]{1,64})')?")


def projection(rows):
    return ''.join(f'{kind}:{key}:{value}\n' for (kind,key),value in
                   sorted(rows.items(), key=lambda item: (item[0][0] != 'state', item[0][1]))).encode()


def baseline(identity, raw):
    require(isinstance(raw, bytes) and len(raw)<=256*1024
            and sha(raw)==identity.snapshot_sha256, 'baseline differs from exact exported snapshot')
    result={}
    for line in raw.decode('ascii').splitlines(keepends=True):
        match=ROW.fullmatch(line)
        require(match is not None, 'unsupported synthetic baseline row')
        kind,key,value=match.groups(); k=(kind,int(key))
        require(k not in result and len(result)<LIMIT, 'duplicate or over-capacity baseline')
        result[k]=value
    require(projection(result)==raw, 'baseline encoding not exact canonical fixture projection')
    return result


def apply_group(rows, tx):
    for e in tx.events[1:-1]:
        match=CHANGE.fullmatch(e.data)
        require(match is not None, 'unsupported synthetic original relation/change')
        kind,operation,key,field,value=match.groups(); k=(kind,int(key))
        if operation=='DELETE':
            require(field is None and k in rows, 'original delete has no exact target row')
            del rows[k]
        else:
            require(field==('head' if kind=='state' else 'decision') and value is not None,
                    'original row schema mismatch')
            require((k in rows)==(operation=='UPDATE'), 'original mutation has wrong target row existence')
            require(k in rows or len(rows)<LIMIT, 'target fixture row limit exceeded')
            rows[k]=value


def expected(rows, txs, cutoff):
    result=dict(rows); receipts=[]
    for tx in txs:
        if lsn(tx.commit_lsn)>lsn(cutoff.through_lsn):
            break
        require(len(receipts)<LIMIT, 'target fixture receipt limit exceeded')
        apply_group(result,tx)
        receipts.append((len(receipts)+1,tx.operation_id,tx.commit_lsn,tx.payload_sha256))
    return result,receipts


class TargetOracle:
    """One disposable target file; atomic all observed complete groups plus frontier.

    Full bounded source parity on each operation is intentionally an oracle, not a scalable target.
    """
    def __init__(self, path, identity: SourceIdentity, exact_baseline, *, create=False):
        self.path=Path(path);self.identity=identity
        self.initial=baseline(identity,exact_baseline)
        require(self.path.parent.is_dir() and not self.path.is_symlink(), 'invalid target path')
        if create:
            fd=os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
        else:
            require(self.path.is_file(), 'target missing; explicit baseline install required')
        self.db=sqlite3.connect(self.path.resolve().as_uri()+'?mode=rw',uri=True,isolation_level=None,timeout=5)
        try:
            db=self.db
            require(db.execute('PRAGMA journal_mode').fetchone()[0]=='delete','unexpected target journal')
            db.execute('PRAGMA synchronous=FULL')
            if create:
                db.executescript("""BEGIN IMMEDIATE;
                CREATE TABLE manifest(id INTEGER PRIMARY KEY CHECK(id=1), identity BLOB NOT NULL, baseline BLOB NOT NULL);
                CREATE TABLE state(kind TEXT, key INTEGER, value TEXT, PRIMARY KEY(kind,key));
                CREATE TABLE receipt(ordinal INTEGER PRIMARY KEY, op TEXT UNIQUE NOT NULL, commit_lsn TEXT UNIQUE NOT NULL, payload TEXT NOT NULL);
                CREATE TABLE checkpoint(id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL, through_lsn TEXT NOT NULL, chain_sha TEXT NOT NULL);""")
                db.execute('INSERT INTO manifest VALUES(1,?,?)',(identity.sha256,exact_baseline))
                db.executemany('INSERT INTO state VALUES(?,?,?)',[(k,i,v) for (k,i),v in self.initial.items()])
                db.execute('INSERT INTO checkpoint VALUES(1,0,?,?)',(identity.base_lsn,sha(canonical(['baseline',identity.sha256,identity.base_lsn]))))
                db.execute('COMMIT')
                parent=os.open(self.path.parent,os.O_RDONLY)
                try: os.fsync(parent)
                finally: os.close(parent)
            require(db.execute('PRAGMA page_count').fetchone()[0]<=4096, 'target physical bound exceeded')
            db.execute('PRAGMA max_page_count=4096')
            require(db.execute('SELECT identity,baseline FROM manifest WHERE id=1').fetchone()==
                    (identity.sha256,exact_baseline),'target belongs to different exact export')
        except BaseException:
            self.db.close();raise

    def close(self): self.db.close()
    def __enter__(self): return self
    def __exit__(self,*_): self.close()

    def _current(self):
        row=self.db.execute('SELECT seq,through_lsn,chain_sha FROM checkpoint WHERE id=1').fetchone()
        require(row is not None,'missing target checkpoint')
        return Checkpoint(self.identity.sha256,*row)

    def _rows(self):
        require(self.db.execute('SELECT count(*) FROM state').fetchone()[0]<=LIMIT,'target row bound exceeded')
        return {(k,i):v for k,i,v in self.db.execute('SELECT kind,key,value FROM state')}

    def _receipts(self):
        require(self.db.execute('SELECT count(*) FROM receipt').fetchone()[0]<=LIMIT,'target receipt bound exceeded')
        return list(self.db.execute('SELECT ordinal,op,commit_lsn,payload FROM receipt ORDER BY ordinal'))

    def migrate(self, spool, observation, expected_checkpoint, *, fault=None):
        """Source replay is verified; no source feedback or external side effect.

        Existing target must equal its exact predecessor state and original receipts. Compare
        target CAS before applying; a retry with the same acknowledged exact checkpoint is safe.
        The returned boundary is this durable apply, never another peer's later target frontier.
        """
        require(spool.identity==self.identity,'source identity differs from target')
        db=self.db;db.execute('BEGIN IMMEDIATE');committed=False
        try:
            require(db.execute('SELECT identity,baseline FROM manifest WHERE id=1').fetchone()==
                    (self.identity.sha256,projection(self.initial)),'target belongs to different exact export')
            current=self._current()
            require(current==expected_checkpoint,'target checkpoint CAS mismatch; observe durable result')
            all_tx,frontier=spool.replay(spool.base,observation)
            tail,through=spool.replay(current,observation)
            require(through==frontier,'source advanced during consistent replay; observe then retry')
            before,before_receipts=expected(self.initial,all_tx,current)
            require(self._rows()==before and self._receipts()==before_receipts,
                    'target rows/receipts diverge from exact source predecessor')
            require(tuple(t for t in all_tx if lsn(t.commit_lsn)>lsn(current.through_lsn))==tail,
                    'target tail does not match complete committed source groups')
            after,after_receipts=expected(self.initial,all_tx,frontier)
            for index,tx in enumerate(tail,start=len(before_receipts)+1):
                # Execute complete original group before appending its receipt within same txn.
                old=dict(before);apply_group(before,tx)
                for k in old.keys()-before.keys():
                    db.execute('DELETE FROM state WHERE kind=? AND key=?',k)
                for (kind,key),value in before.items():
                    if old.get((kind,key))!=value:
                        db.execute('INSERT INTO state VALUES(?,?,?) ON CONFLICT(kind,key) DO UPDATE SET value=excluded.value',(kind,key,value))
                db.execute('INSERT INTO receipt VALUES(?,?,?,?)',(index,tx.operation_id,tx.commit_lsn,tx.payload_sha256))
                if fault: fault('after_group')
            require(self._rows()==after and self._receipts()==after_receipts,'target apply parity mismatch')
            db.execute('UPDATE checkpoint SET seq=?,through_lsn=?,chain_sha=? WHERE id=1',
                       (frontier.batch_no,frontier.through_lsn,frontier.chain_sha256))
            if fault: fault('before_commit')
            db.execute('COMMIT');committed=True
            if fault: fault('after_commit')
            return frontier
        finally:
            if not committed: db.execute('ROLLBACK')

    def checkpoint(self):
        return self._current()

    def inspect(self):
        """Consistent target snapshot; only a test observation, not authority."""
        self.db.execute('BEGIN')
        try: return self._current(),projection(self._rows()),tuple(self._receipts())
        finally: self.db.execute('ROLLBACK')
