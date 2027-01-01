"""Bounded offline migration evidence spool, not a production Meta backend or replication daemon.

The caller must be the independently verified source exporter. A complete source interval is
an observation claim from that exporter, not inferable from adjacent PostgreSQL WAL byte offsets.
No source acknowledgements, live writes, network access, or target authority are performed here.
"""
from __future__ import annotations
import dataclasses
import hashlib
import json
import os
import re
import sqlite3
import uuid
from pathlib import Path
from typing import Iterable


class SpoolRejected(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise SpoolRejected(reason)


def lsn(text: str) -> int:
    require(isinstance(text, str) and bool(re.fullmatch(r'[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}', text)), 'invalid PostgreSQL LSN')
    hi, lo = text.split('/')
    return (int(hi, 16) << 32) | int(lo, 16)


def canonical_lsn(text: str) -> str:
    n = lsn(text)
    return f'{n >> 32:X}/{n & 0xffffffff:X}'


def canonical(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode('utf-8')


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha_valid(value):
    return isinstance(value, str) and bool(re.fullmatch(r'[a-f0-9]{64}', value))


@dataclasses.dataclass(frozen=True)
class SourceIdentity:
    cluster_system_id: str
    database_oid: str
    slot: str
    plugin: str
    export_id: str
    base_lsn: str
    snapshot_sha256: str

    def __post_init__(self):
        require(bool(re.fullmatch(r'[0-9]{1,20}', self.cluster_system_id)), 'invalid cluster system identity')
        require(bool(re.fullmatch(r'[0-9]{1,10}', self.database_oid)), 'invalid database identity')
        require(bool(re.fullmatch(r'[a-z0-9_]{1,63}', self.slot)), 'invalid slot name')
        require(self.plugin == 'test_decoding', 'this isolated adapter handles only the test_decoding fixture')
        try: require(str(uuid.UUID(self.export_id))==self.export_id, 'invalid immutable export identity')
        except (ValueError,TypeError,AttributeError) as exc: raise SpoolRejected('invalid immutable export identity') from exc
        require(sha_valid(self.snapshot_sha256), 'invalid actual exported snapshot digest')
        object.__setattr__(self, 'base_lsn', canonical_lsn(self.base_lsn))

    @property
    def sha256(self):
        return sha(canonical(dataclasses.asdict(self)))


@dataclasses.dataclass(frozen=True)
class SourceObservation:
    identity: SourceIdentity
    confirmed_lsn: str
    restart_lsn: str
    continuity_verified: bool

    def __post_init__(self):
        require(type(self.continuity_verified) is bool, 'missing independent source continuity observation')
        object.__setattr__(self, 'confirmed_lsn', canonical_lsn(self.confirmed_lsn))
        object.__setattr__(self, 'restart_lsn', canonical_lsn(self.restart_lsn))
        require(lsn(self.restart_lsn) <= lsn(self.confirmed_lsn), 'source restart exceeds confirmed LSN')
        require(lsn(self.confirmed_lsn) >= lsn(self.identity.base_lsn), 'source confirmation predates baseline')


@dataclasses.dataclass(frozen=True)
class Checkpoint:
    source_sha256: str
    batch_no: int
    through_lsn: str
    chain_sha256: str

    def __post_init__(self):
        require(sha_valid(self.source_sha256) and sha_valid(self.chain_sha256), 'invalid checkpoint digest')
        require(type(self.batch_no) is int and self.batch_no >= 0, 'invalid checkpoint position')
        object.__setattr__(self, 'through_lsn', canonical_lsn(self.through_lsn))


@dataclasses.dataclass(frozen=True)
class Event:
    lsn: str
    xid: str
    data: str

    def __post_init__(self):
        object.__setattr__(self, 'lsn', canonical_lsn(self.lsn))
        require(isinstance(self.xid, str) and bool(re.fullmatch(r'[0-9]{1,10}', self.xid)), 'invalid transaction id')
        require(isinstance(self.data, str) and bool(self.data), 'empty event')


@dataclasses.dataclass(frozen=True)
class Transaction:
    commit_lsn: str
    xid: str
    operation_id: str
    payload_sha256: str
    events: tuple[Event, ...]


def transactions(identity: SourceIdentity, events: Iterable[Event], start: str, end: str,
                 max_events: int, max_event_bytes: int) -> tuple[Transaction, ...]:
    """Strict test_decoding fixture framing; no generic WAL or pgoutput parser claim."""
    result = []
    active = []
    cursor = None
    old_commit = lsn(start)
    count = 0
    for event in events:
        require(isinstance(event, Event), 'noncanonical event')
        count += 1
        require(count <= max_events and len(event.data) <= max_event_bytes
                and len(canonical(dataclasses.asdict(event))) <= max_event_bytes, 'event capacity exceeded')
        n = lsn(event.lsn)
        require(n <= lsn(end), 'event exceeds observed source interval')
        if event.data == 'BEGIN ' + event.xid:
            require(not active, 'nested logical transaction')
            cursor = n
            active.append(event)
        elif event.data == 'COMMIT ' + event.xid:
            require(active and active[0].xid == event.xid and len(active) >= 2, 'commit without complete transaction')
            require(cursor is not None and n>=cursor, 'commit before its own row event')
            require(n > old_commit, 'commit LSN not strictly increasing')
            active.append(event)
            payload = canonical([dataclasses.asdict(x) for x in active])
            op = sha(canonical([identity.sha256, event.lsn, event.xid]))
            result.append(Transaction(event.lsn, event.xid, op, sha(payload), tuple(active)))
            old_commit = n
            active = []
            cursor = None
        else:
            require(active and active[0].xid == event.xid and event.data.startswith('table '), 'event outside original transaction')
            require(cursor is not None and n>=cursor, 'row order within transaction regressed')
            cursor=n
            active.append(event)
    require(not active, 'unterminated transaction at source interval end')
    return tuple(result)


class MigrationSpool:
    """One bounded local SQLite staging file, atomic full-sync batches and verified index.

    It is deliberately not a Meta state machine, target database, source writer, credential owner,
    or persisted product format. No automatic pruning: quota exhaustion rejects and requires a
    separately designed durable archive/target-checkpoint lifecycle. Method entry validates the
    small bounded complete chain to expose corruption rather than silently healing it.
    """
    FORMAT = 1
    def __init__(self, path: Path, identity: SourceIdentity, *, create=False,
                 max_bytes=4 * 1024 * 1024, max_batches=256, max_events=1024, max_event_bytes=65536):
        self.path = Path(path)
        self.identity = identity
        require(all(type(v) is int and v > 0 for v in (max_bytes,max_batches,max_events,max_event_bytes)), 'invalid spool bounds')
        require(max_bytes <= 16*1024*1024 and max_batches <= 4096 and max_events <= 4096 and max_event_bytes <= 1024*1024,
                'spool hard bound exceeded')
        self.limits = dict(max_bytes=max_bytes,max_batches=max_batches,max_events=max_events,max_event_bytes=max_event_bytes)
        require(self.path.parent.is_dir() and not self.path.is_symlink(), 'spool parent absent or symlink path')
        if create:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
        else:
            require(self.path.is_file(), 'spool absent; cannot reconstruct discarded checkpoint')
        self.db = sqlite3.connect(self.path.resolve().as_uri()+'?mode=rw', uri=True, isolation_level=None, timeout=5)
        try:
            if create:
                self.db.execute('PRAGMA journal_mode=DELETE')
            else:
                require(self.db.execute('PRAGMA journal_mode').fetchone()[0]=='delete', 'unexpected spool journal mode')
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA foreign_keys=ON')
            self.page_size=self.db.execute('PRAGMA page_size').fetchone()[0]
            self.physical_pages=max(256,(max_bytes*5 + max_batches*4096 + 1048576 + self.page_size-1)//self.page_size)
            if create:
                self._initialize()
                # SQLite FULL protects committed file; directory fsync publishes creation of the staging file.
                parent = os.open(self.path.parent, os.O_RDONLY)
                try: os.fsync(parent)
                finally: os.close(parent)
            self.checkpoint()
            self.db.execute(f'PRAGMA max_page_count={self.physical_pages}')
        except sqlite3.DatabaseError as exc:
            self.db.close()
            raise SpoolRejected('invalid or corrupt offline spool database') from exc
        except BaseException:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def __enter__(self): return self
    def __exit__(self, *_): self.close()

    def _initialize(self):
        self.db.executescript('''BEGIN IMMEDIATE;
            CREATE TABLE manifest(id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL, source BLOB NOT NULL,
                source_sha TEXT NOT NULL, limits BLOB NOT NULL, source_confirmed TEXT NOT NULL, source_confirmed_sha TEXT NOT NULL);
            CREATE TABLE batch(seq INTEGER PRIMARY KEY, from_lsn TEXT NOT NULL, through_lsn TEXT NOT NULL UNIQUE,
                previous_sha TEXT NOT NULL, batch_sha TEXT NOT NULL UNIQUE, payload BLOB NOT NULL, payload_sha TEXT NOT NULL,
                tx_count INTEGER NOT NULL CHECK(tx_count>=0));
            CREATE TABLE tx_index(operation_id TEXT PRIMARY KEY, batch_seq INTEGER NOT NULL REFERENCES batch(seq),
                ordinal INTEGER NOT NULL, commit_lsn TEXT NOT NULL UNIQUE, xid TEXT NOT NULL, payload_sha TEXT NOT NULL,
                UNIQUE(batch_seq,ordinal));
            CREATE TABLE frontier(id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL, through_lsn TEXT NOT NULL,
                chain_sha TEXT NOT NULL);
        ''')
        base = self.base
        self.db.execute('INSERT INTO manifest VALUES(1,?,?,?,?,?,?)',(self.FORMAT,canonical(dataclasses.asdict(self.identity)),
                       self.identity.sha256,canonical(self.limits),self.identity.base_lsn,
                       self._confirmation_sha(self.identity.base_lsn)))
        self.db.execute('INSERT INTO frontier VALUES(1,?,?,?)',(base.batch_no,base.through_lsn,base.chain_sha256))
        self.db.execute('COMMIT')

    @property
    def base(self):
        return Checkpoint(self.identity.sha256, 0, self.identity.base_lsn,
                          sha(canonical(['baseline',self.identity.sha256,self.identity.base_lsn])))

    def _bounded_events(self, events):
        # Check cumulative encoded envelope before retaining further event objects. The final
        # canonical array adds only brackets and comma delimiters to individual encodings.
        result=[]
        size=2
        for event in events:
            require(isinstance(event,Event),'noncanonical event')
            require(len(result)<self.limits['max_events'] and len(event.data)<=self.limits['max_event_bytes'],
                    'event capacity exceeded')
            encoded=len(canonical(dataclasses.asdict(event)))
            require(encoded<=self.limits['max_event_bytes'],'event capacity exceeded')
            size+=encoded+(1 if result else 0)
            require(size<=self.limits['max_bytes'],'batch capacity exceeded')
            result.append(event)
        return tuple(result)

    def _make_batch(self, start, end, previous_sha, events):
        start,end=canonical_lsn(start),canonical_lsn(end)
        require(lsn(end)>lsn(start), 'empty or backwards interval')
        require(sha_valid(previous_sha), 'invalid previous chain')
        events=self._bounded_events(events)
        txs=transactions(self.identity,events,start,end,self.limits['max_events'],self.limits['max_event_bytes'])
        payload=canonical([dataclasses.asdict(e) for e in events])
        require(len(payload)<=self.limits['max_bytes'], 'batch capacity exceeded')
        payload_sha=sha(payload)
        batch_sha=sha(canonical([self.identity.sha256,start,end,previous_sha,payload_sha,len(txs)]))
        return payload,payload_sha,batch_sha,txs

    def _verify(self):
        # Run under a consistent local transaction if a writer is performing a mutation.
        row=self.db.execute('SELECT version,source,source_sha,limits,source_confirmed,source_confirmed_sha FROM manifest WHERE id=1').fetchone()
        require(row is not None and row[:4]==(self.FORMAT,canonical(dataclasses.asdict(self.identity)),self.identity.sha256,
                                            canonical(self.limits)), 'spool source/format/limits mismatch')
        require(row[5]==self._confirmation_sha(row[4]),'stored source confirmation digest mismatch')
        confirmed=lsn(row[4])
        require(self.db.execute('PRAGMA page_count').fetchone()[0]<=self.physical_pages,'spool page bound exceeded')
        sizes=self.db.execute('SELECT count(*),coalesce(sum(length(payload)),0) FROM batch').fetchone()
        require(sizes[0]<=self.limits['max_batches'] and sizes[1]<=self.limits['max_bytes'],'spool bounds exceeded')
        current=self.base
        all_txs=[]
        checkpoints=[current]
        for seq,start,end,prev,batch_sha,payload,payload_sha,count in self.db.execute(
                'SELECT seq,from_lsn,through_lsn,previous_sha,batch_sha,payload,payload_sha,tx_count FROM batch ORDER BY seq'):
            require(seq==current.batch_no+1 and start==current.through_lsn and prev==current.chain_sha256,
                    'missing or noncontiguous source interval')
            require(sha(payload)==payload_sha, 'stored batch payload digest mismatch')
            try: events=tuple(Event(**e) for e in json.loads(payload))
            except (TypeError,ValueError,KeyError) as exc: raise SpoolRejected('invalid stored event encoding') from exc
            expected=self._make_batch(start,end,prev,events)
            require((payload,payload_sha,batch_sha,count)==(expected[0],expected[1],expected[2],len(expected[3])),
                    'batch chain or framing mismatch')
            txs=expected[3]
            idx=list(self.db.execute('SELECT operation_id,ordinal,commit_lsn,xid,payload_sha FROM tx_index WHERE batch_seq=? ORDER BY ordinal',(seq,)))
            require(idx==[(t.operation_id,i,t.commit_lsn,t.xid,t.payload_sha256) for i,t in enumerate(txs)],
                    'transaction index does not match complete ordered group')
            all_txs.extend((seq,t) for t in txs)
            current=Checkpoint(self.identity.sha256,seq,end,batch_sha); checkpoints.append(current)
        require(self.db.execute('SELECT count(*) FROM tx_index').fetchone()[0]==len(all_txs), 'unexpected transaction index')
        require(self.db.execute('SELECT seq,through_lsn,chain_sha FROM frontier WHERE id=1').fetchone()==
                (current.batch_no,current.through_lsn,current.chain_sha256), 'spool frontier differs from chain')
        require(lsn(self.identity.base_lsn)<=confirmed<=lsn(current.through_lsn),'source confirmation exceeds durable spool')
        return current,checkpoints,all_txs,row[4]

    def checkpoint(self):
        self.db.execute('BEGIN')
        try: return self._verify()[0]
        finally: self.db.execute('ROLLBACK')

    def append(self, observation: SourceObservation, start: str, end: str, events: Iterable[Event], *, fault=None):
        """Append one completely observed committed interval, atomic payload/index/frontier. Never ACK source.

        `fault` is test-only injection after staging but before commit, or after durable commit.
        """
        reject_source = observation.identity != self.identity
        require(not reject_source,'source identity mismatch')
        start,end=canonical_lsn(start),canonical_lsn(end)
        events=self._bounded_events(events)
        db=self.db;db.execute('BEGIN IMMEDIATE')
        committed=False
        try:
            current,checkpoints,_,stored_confirmed=self._verify()
            self._require_source(observation,current,stored_confirmed)
            existing=db.execute('SELECT seq,previous_sha,batch_sha,payload_sha,payload FROM batch WHERE from_lsn=? AND through_lsn=?',(start,end)).fetchone()
            if existing:
                seq,prev,batch_sha,payload_sha,payload=existing
                expected=self._make_batch(start,end,prev,events)
                require((payload,payload_sha,batch_sha)==expected[:3], 'duplicate interval changed content')
                db.execute('COMMIT');committed=True
                return checkpoints[seq]
            require(start==current.through_lsn,'source interval gap or overlap')
            payload,payload_sha,batch_sha,txs=self._make_batch(start,end,current.chain_sha256,events)
            used=db.execute('SELECT count(*),coalesce(sum(length(payload)),0) FROM batch').fetchone()
            require(used[0]+1<=self.limits['max_batches'] and used[1]+len(payload)<=self.limits['max_bytes'],
                    'bounded spool full; preserve original receipts and stop source consumption')
            seq=current.batch_no+1
            db.execute('INSERT INTO batch VALUES(?,?,?,?,?,?,?,?)',(seq,start,end,current.chain_sha256,batch_sha,payload,payload_sha,len(txs)))
            try:
                db.executemany('INSERT INTO tx_index VALUES(?,?,?,?,?,?)',[(t.operation_id,seq,i,t.commit_lsn,t.xid,t.payload_sha256) for i,t in enumerate(txs)])
            except sqlite3.IntegrityError as exc: raise SpoolRejected('original transaction id or committed LSN reused') from exc
            db.execute('UPDATE frontier SET seq=?,through_lsn=?,chain_sha=? WHERE id=1',(seq,end,batch_sha))
            if fault: fault('before_commit')
            db.execute('COMMIT');committed=True
            if fault: fault('after_commit')
            own=Checkpoint(self.identity.sha256,seq,end,batch_sha)
            # The returned receipt is this commit, not a later peer's frontier.
            db.execute('BEGIN')
            try:
                require(own in self._verify()[1],'committed interval receipt absent on durable readback')
                return own
            finally:
                db.execute('ROLLBACK')
        finally:
            if not committed: db.execute('ROLLBACK')

    def _confirmation_sha(self, position):
        return sha(canonical([self.identity.sha256,canonical_lsn(position)]))

    def _require_source(self, observation, current, stored_confirmed):
        require(observation.identity==self.identity,'source identity mismatch')
        require(observation.continuity_verified,'same slot name is not incarnation proof; independently prove continuity or reseed')
        require(lsn(observation.confirmed_lsn)>=lsn(stored_confirmed),'source confirmation regressed; explicit source continuity proof/reseed required')
        require(lsn(observation.confirmed_lsn)<=lsn(current.through_lsn) and lsn(observation.restart_lsn)<=lsn(current.through_lsn),
                'source ahead of complete recoverable spool; refuse resume/reseed required')

    def acknowledge_observed(self, observation: SourceObservation):
        """Record actual externally observed source confirmation only after durable spool coverage.
        Does not send feedback. If ACK was lost, observe original slot before recording it.
        """
        db=self.db;db.execute('BEGIN IMMEDIATE')
        try:
            current,_,_,previous=self._verify()
            self._require_source(observation,current,previous)
            db.execute('UPDATE manifest SET source_confirmed=?,source_confirmed_sha=? WHERE id=1',
                       (observation.confirmed_lsn,self._confirmation_sha(observation.confirmed_lsn)))
            db.execute('COMMIT')
        except BaseException:
            db.execute('ROLLBACK');raise

    def replay(self, target: Checkpoint, observation: SourceObservation):
        """Return exact complete source transactions after a verified target batch checkpoint.
        The returned checkpoint is not a persisted target apply or a source ACK.
        """
        db=self.db;db.execute('BEGIN')
        try:
            current,checkpoints,txs,stored_confirmed=self._verify()
            self._require_source(observation,current,stored_confirmed)
            require(target in checkpoints,'target checkpoint absent, partial, changed, or from another source')
            return tuple(t for seq,t in txs if seq>target.batch_no), current
        finally:
            db.execute('ROLLBACK')
