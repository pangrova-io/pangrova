"""Persist assignments and commit output together with public Dataset checkpoints.

Use a published snapshot whose server advertises physical reads. A dispatcher
enumerates bounded metadata pages. Each consumer reopens its assigned members
from the last confirmed position. The SQLite database belongs to one local
application with explicit worker generations. It never stores read credentials.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256
import json
import sqlite3

from pangrova.dataset_physical import (
    PhysicalDatasetCheckpoint, PhysicalDatasetMetadataCursor,
    consume_physical_dataset_member, iter_physical_dataset_members,
)
from pangrova.dataset import SnapshotDatasetManifest


class PhysicalDatasetDispatch:
    """Fenced worker assignments, exact manifest identity and local durable progress.

    Each instance reopens the same consumer database using fresh connections.
    The caller provisions worker identities and manages scheduling/restarts.
    No read ticket, credential or server receipt is stored. The output callback
    must use the supplied SQLite transaction; external side effects are not
    made atomic by this example.
    """

    def __init__(self, database, manifest, expected_schema, worker_count, *, generation=0):
        if (not isinstance(manifest, SnapshotDatasetManifest) or manifest.physical_read is None
                or type(generation) is not int or generation < 0
                or type(worker_count) is not int or not 0 < worker_count <= 1024):
            raise ValueError("A qualified snapshot, generation and positive worker count are required")
        self.database = database
        self.manifest = manifest
        self.expected_schema = expected_schema
        self.worker_count = worker_count
        self.generation = generation
        identity = {
            "layout": "physical-dataset-dispatch-v2",
            "generation": generation,
            "manifest": asdict(manifest),
            "schema": sha256(expected_schema.serialize().to_pybytes()).hexdigest(),
            "workers": worker_count,
        }
        encoded = self._encoded_identity(identity)
        with self._transaction(write=True, initialize=True) as connection:
            connection.execute("""CREATE TABLE IF NOT EXISTS dispatch_metadata (
                id INTEGER PRIMARY KEY CHECK (id = 1), identity TEXT NOT NULL,
                plan TEXT, cursor TEXT, ordinal INTEGER NOT NULL, complete INTEGER NOT NULL)""")
            connection.execute("""CREATE TABLE IF NOT EXISTS dispatch_members (
                member TEXT PRIMARY KEY, worker INTEGER NOT NULL, ordinal INTEGER NOT NULL UNIQUE,
                token TEXT NOT NULL, complete INTEGER NOT NULL)""")
            connection.execute("""CREATE INDEX IF NOT EXISTS dispatch_pending
                ON dispatch_members (worker, complete, ordinal)""")
            connection.execute("""CREATE INDEX IF NOT EXISTS dispatch_unfinished
                ON dispatch_members (complete) WHERE complete = 0""")
            if generation == 0:
                connection.execute("INSERT OR IGNORE INTO dispatch_metadata VALUES (1, ?, NULL, NULL, 0, 0)",
                                   (encoded,))
            current = connection.execute("SELECT identity, plan FROM dispatch_metadata WHERE id = 1").fetchone()
            if current is None:
                raise ValueError("A new dispatcher must start at generation zero")
            previous, original_plan = current
            if previous != encoded and not self._same_after_preparation(previous, identity, original_plan):
                raise ValueError("Consumer database belongs to a different exact Dataset or worker layout")
            self._identity = previous

    @staticmethod
    def _encoded_identity(identity):
        return json.dumps(identity, sort_keys=True, separators=(",", ":"))

    @classmethod
    def _same_after_preparation(cls, previous, current, original_plan):
        manifest = current["manifest"]
        physical = manifest["physical_read"]
        if original_plan is None or physical is None or physical["plan_sha256"] != original_plan:
            return False
        # GET can expose the plan this dispatcher already sealed and persisted. Only the single
        # previously absent digest may differ; leave the original assignment and cursor intact.
        unprepared = {**manifest, "physical_read": {**physical, "plan_sha256": None}}
        return cls._encoded_identity({**current, "manifest": unprepared}) == previous

    @contextmanager
    def _transaction(self, *, write=False, initialize=False):
        connection = sqlite3.connect(self.database)
        try:
            with connection:
                # Compare under the same lock as the checkpoint update, even for an unchanged worker number.
                connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                if not initialize and connection.execute(
                        "SELECT identity FROM dispatch_metadata WHERE id = 1").fetchone() != (self._identity,):
                    raise RuntimeError("Assignment generation changed; reopen the durable dispatcher state")
                yield connection
        finally:
            connection.close()

    @staticmethod
    def _metadata(connection):
        return connection.execute(
            "SELECT plan, cursor, ordinal, complete FROM dispatch_metadata WHERE id = 1").fetchone()

    def complete(self):
        """True only after metadata exhaustion and every assignment is confirmed."""
        with self._transaction() as connection:
            return bool(connection.execute("""SELECT complete AND NOT EXISTS (
                SELECT 1 FROM dispatch_members WHERE complete = 0)
                FROM dispatch_metadata WHERE id = 1""").fetchone()[0])

    def reassign(self, worker_count):
        """Move unfinished work to a fresh generation and invalidate all prior consumers.

        The application owns the cutover. Enumeration must have finished. In-flight reads may
        still drain but cannot enter the output callback after this transaction commits.
        """
        if type(worker_count) is not int or not 0 < worker_count <= 1024:
            raise ValueError("A positive bounded worker count is required")
        generation = self.generation + 1
        with self._transaction(write=True) as connection:
            if not self._metadata(connection)[3]:
                raise RuntimeError("Finish member enumeration before reassignment")
            identity = json.loads(self._identity)
            identity.update(workers=worker_count, generation=generation)
            connection.execute("UPDATE dispatch_members SET worker = ordinal % ? WHERE complete = 0",
                               (worker_count,))
            connection.execute("UPDATE dispatch_metadata SET identity = ? WHERE id = 1",
                               (self._encoded_identity(identity),))
        return generation

    def discover_page(self, client_factory, *, limit=256):
        """Persist one metadata page and its continuation atomically.

        Returns False once enumeration is finished. A short page may still
        have a successor, and an empty final page still commits completion.
        No transaction is held across the network call.
        """
        with self._transaction() as connection:
            before = self._metadata(connection)
        plan, last, ordinal, complete = before
        if complete:
            return False
        cursor = None if last is None else PhysicalDatasetMetadataCursor(plan, last)
        pages = iter_physical_dataset_members(client_factory, self.manifest, cursor, limit=limit)
        try:
            page = next(pages)
        finally:
            pages.close()
        with self._transaction(write=True) as connection:
            if self._metadata(connection) != before:
                raise RuntimeError("Metadata progress changed; reopen the durable dispatcher state")
            for start in page.starts:
                connection.execute("INSERT INTO dispatch_members VALUES (?, ?, ?, ?, 0)",
                                   (start.member_id, ordinal % self.worker_count, ordinal, start.to_token()))
                ordinal += 1
            connection.execute("""UPDATE dispatch_metadata SET plan = ?, cursor = ?, ordinal = ?, complete = ?
                WHERE id = 1""", (page.plan_sha256, None if page.next is None else page.next.last_member_id,
                                  ordinal, int(page.next is None)))
        return True

    def consume_member(self, client_factory, worker, write_output, *, max_rows, max_bytes, max_pages):
        """Consume at most the requested page budget for one pending member.

        Returns None when this worker has no pending assignment. That alone
        does not mean metadata enumeration or the whole Dataset is complete.
        The callback writes only application data using the SQLite connection;
        its output and the exact checkpoint (including empty exhaustion) share
        one transaction. Callback failure leaves both at their prior state.
        """
        if type(worker) is not int or not 0 <= worker < self.worker_count:
            raise ValueError("Worker must belong to the fixed external assignment")
        with self._transaction() as connection:
            row = connection.execute("""SELECT token FROM dispatch_members
                WHERE worker = ? AND complete = 0 ORDER BY ordinal LIMIT 1""", (worker,)).fetchone()
        if row is None:
            return None
        checkpoint = PhysicalDatasetCheckpoint.from_token(row[0])

        def commit(previous, batches, candidate):
            with self._transaction(write=True) as connection:
                changed = connection.execute("""UPDATE dispatch_members SET token = ?, complete = ?
                    WHERE member = ? AND worker = ? AND token = ? AND complete = 0""",
                    (candidate.to_token(), int(candidate.exhausted), previous.member_id, worker,
                     previous.to_token())).rowcount
                if changed != 1:
                    raise RuntimeError("Application checkpoint changed; reopen the durable member")
                write_output(connection, previous, batches, candidate)

        return consume_physical_dataset_member(
            client_factory, self.manifest, checkpoint, self.expected_schema,
            max_rows=max_rows, max_bytes=max_bytes, max_pages=max_pages, commit=commit)
