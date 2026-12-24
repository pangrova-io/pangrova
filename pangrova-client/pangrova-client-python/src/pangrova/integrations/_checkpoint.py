"""Application-confirmed progress on the original exact ordered/physical cursor.

An application storage transaction is the commit authority, not the SDK, Ray,
Flight EOF or a training worker. This small SQLite reference is intended for
local applications/testing; distributed deployments implement the same CAS
and co-commit with their own authoritative store. It is not a server ledger.
"""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass, replace
from pathlib import Path
import json
import re
import sqlite3
from typing import Callable

from ..dataset import DatasetRangeCheckpoint, DatasetReadError
from ..dataset_physical import PhysicalDatasetCheckpoint
from ._input import InputShard, PhysicalInputShard, _identity

Cursor = DatasetRangeCheckpoint | PhysicalDatasetCheckpoint


def _sha(value):
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _encode(cursor):
    if isinstance(cursor, DatasetRangeCheckpoint):
        return {"mode": "MATERIALIZED", "value": cursor.to_dict()}
    if isinstance(cursor, PhysicalDatasetCheckpoint):
        return {"mode": "PHYSICAL", "value": cursor.to_token()}
    raise ValueError("Only original ordered or qualified physical checkpoints can be persisted")


def _decode(payload):
    if type(payload) is not dict or set(payload) != {"mode", "value"}:
        raise ValueError("Malformed original checkpoint")
    if payload["mode"] == "MATERIALIZED":
        return DatasetRangeCheckpoint.from_dict(payload["value"])
    if payload["mode"] == "PHYSICAL":
        return PhysicalDatasetCheckpoint.from_token(payload["value"])
    raise ValueError("Unknown original checkpoint mode")


@dataclass(frozen=True, slots=True)
class ApplicationCheckpoint:
    selection_digest: str
    shard_id: str
    owner: str
    generation: int
    cursor: Cursor
    epoch: int
    model_state_sha256: str | None = None
    random_state_sha256: str | None = None
    output_key: str | None = None

    def __post_init__(self):
        if (not _sha(self.selection_digest) or not _sha(self.shard_id)
                or type(self.owner) is not str or not self.owner or len(self.owner.encode("utf-8")) > 256
                or any(ord(c) < 32 for c in self.owner)
                or type(self.generation) is not int or not 0 <= self.generation < (1 << 63)
                or type(self.epoch) is not int or not 0 <= self.epoch < (1 << 63)):
            raise ValueError("Invalid exact application checkpoint identity")
        _encode(self.cursor)
        for value in (self.model_state_sha256, self.random_state_sha256, self.output_key):
            if value is not None and not _sha(value):
                raise ValueError("Application receipt references must be canonical digests")

    @classmethod
    def begin(cls, shard, owner: str, *, epoch=0):
        if isinstance(shard, InputShard) and shard.request is not None:
            cursor = DatasetRangeCheckpoint.begin(shard.request)
        elif isinstance(shard, PhysicalInputShard):
            cursor = shard.start
        else:
            raise ValueError("Unordered snapshot cannot claim resumable application ordinals")
        return cls(shard.selection.selection_digest, shard.shard_id, owner, 0, cursor, epoch)

    def require_shard(self, shard):
        if (self.selection_digest != shard.selection.selection_digest or self.shard_id != shard.shard_id):
            raise DatasetReadError("Checkpoint differs from the exact application shard")
        if isinstance(self.cursor, DatasetRangeCheckpoint):
            self.cursor.remaining_request(shard.request)
        elif (not isinstance(shard, PhysicalInputShard) or self.cursor.plan_sha256 != shard.start.plan_sha256
              or self.cursor.member_id != shard.start.member_id):
            raise DatasetReadError("Checkpoint differs from the exact physical member")

    def next(self, cursor: Cursor, *, model_state_sha256=None, random_state_sha256=None):
        """Construct a candidate after application work; does not itself acknowledge anything."""
        prior = self.cursor
        if isinstance(prior, DatasetRangeCheckpoint):
            if not isinstance(cursor, DatasetRangeCheckpoint) or prior.request != cursor.request:
                raise DatasetReadError("Candidate differs from the original range")
            prior.advance(prior.next_position, cursor.next_position)
        elif (not isinstance(cursor, PhysicalDatasetCheckpoint) or prior.exhausted
              or prior.plan_sha256 != cursor.plan_sha256 or prior.member_id != cursor.member_id
              or cursor.confirmed_position < prior.confirmed_position
              or (cursor.confirmed_position == prior.confirmed_position and not cursor.exhausted)):
            raise DatasetReadError("Candidate differs from the original physical progression")
        # Exclude worker/generation so a fenced replacement can use the same
        # idempotence key for the same input interval and epoch.
        key = _identity("pangrova.application-output.v1", self.selection_digest, self.shard_id, self.epoch,
                        _encode(prior), _encode(cursor))
        return replace(self, cursor=cursor, output_key=key, model_state_sha256=model_state_sha256,
                       random_state_sha256=random_state_sha256)

    def wire(self) -> str:
        return json.dumps({"version": 1, "selection_digest": self.selection_digest, "shard_id": self.shard_id,
                           "owner": self.owner, "generation": self.generation, "epoch": self.epoch,
                           "cursor": _encode(self.cursor), "model_state_sha256": self.model_state_sha256,
                           "random_state_sha256": self.random_state_sha256, "output_key": self.output_key},
                          ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)

    @classmethod
    def from_wire(cls, wire: str):
        payload = json.loads(wire)
        expected = {"version", "selection_digest", "shard_id", "owner", "generation", "epoch",
                    "cursor", "model_state_sha256", "random_state_sha256", "output_key"}
        if (type(payload) is not dict or set(payload) != expected or type(payload["version"]) is not int
                or payload["version"] != 1):
            raise ValueError("Unknown application checkpoint format")
        del payload["version"]
        payload["cursor"] = _decode(payload["cursor"])
        value = cls(**payload)
        if value.wire() != wire:
            raise ValueError("Application checkpoint must be canonical")
        return value


class LocalCheckpointStore:
    """Reference same-transaction application output/position CAS and fencing.

    Caller exclusively owns the database path and schema of its output.
    Callback must not commit/rollback, start a second transaction or perform
    irreversible external side effects. A distributed implementation uses
    the application's durable transactional authority instead of local SQLite.
    """
    def __init__(self, database: Path):
        if not isinstance(database, Path):
            raise TypeError("Application checkpoint database must be a local Path")
        self.database = database
        with closing(sqlite3.connect(database)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            con.execute("""CREATE TABLE IF NOT EXISTS main.pangrova_application_checkpoint (
                        selection TEXT NOT NULL, shard TEXT NOT NULL, epoch INTEGER NOT NULL, wire TEXT NOT NULL,
                        pending_stage_output TEXT, PRIMARY KEY(selection, shard, epoch))""")
            # The original four-column owner may be upgraded transactionally.
            # Never silently adopt a differently keyed application table.
            legacy = self._require_owner_schema(con, allow_legacy=True)
            if legacy:
                con.execute("ALTER TABLE main.pangrova_application_checkpoint ADD COLUMN pending_stage_output TEXT")
            self._require_owner_schema(con)

    @staticmethod
    def _key(checkpoint):
        return checkpoint.selection_digest, checkpoint.shard_id, checkpoint.epoch

    @staticmethod
    def _require_owner_schema(con, *, allow_legacy=False):
        columns = tuple((row[1], row[2].upper(), row[3], row[4], row[5])
                        for row in con.execute("PRAGMA main.table_info(pangrova_application_checkpoint)"))
        legacy = (("selection", "TEXT", 1, None, 1), ("shard", "TEXT", 1, None, 2),
                  ("epoch", "INTEGER", 1, None, 3), ("wire", "TEXT", 1, None, 0))
        current = legacy + (("pending_stage_output", "TEXT", 0, None, 0),)
        if columns != current and not (allow_legacy and columns == legacy):
            raise DatasetReadError("Unexpected original application checkpoint control schema")
        owner = con.execute("""SELECT type FROM main.sqlite_schema
                             WHERE name='pangrova_application_checkpoint' COLLATE NOCASE""").fetchone()
        if owner != ("table",):
            raise DatasetReadError("Original application checkpoint must be its authoritative table")
        # Application output tables can use their own triggers. The original
        # control table has one mutation owner, never application triggers.
        if con.execute("""SELECT 1 FROM main.sqlite_schema WHERE type='trigger'
                       AND tbl_name='pangrova_application_checkpoint' COLLATE NOCASE LIMIT 1""").fetchone():
            raise DatasetReadError("Application checkpoint control-table triggers are not supported")
        return columns == legacy

    def _begin_mutation(self, con):
        con.execute("BEGIN IMMEDIATE")
        self._require_owner_schema(con)

    @staticmethod
    def _lookup(con, identity):
        return con.execute("""SELECT wire, pending_stage_output FROM main.pangrova_application_checkpoint
                            WHERE selection=? AND shard=? AND epoch=?""", identity).fetchone()

    def _require_exact_write(self, con, changed, identity, expected):
        if changed.rowcount != 1 or self._lookup(con, identity) != expected:
            raise DatasetReadError("Original application checkpoint compare-and-swap did not persist exact progress")

    def enroll(self, initial: ApplicationCheckpoint):
        if initial.generation != 0 or initial.output_key is not None:
            raise ValueError("Enrollment requires original generation-zero start")
        if isinstance(initial.cursor, DatasetRangeCheckpoint):
            at_start = initial.cursor.next_position == initial.cursor.request.start
        else:
            at_start = initial.cursor.confirmed_position == -1 and not initial.cursor.exhausted
        if not at_start:
            raise ValueError("Enrollment cannot invent confirmed progress")
        identity = self._key(initial)
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            expected = (initial.wire(), None)
            changed = con.execute("""INSERT INTO main.pangrova_application_checkpoint
                                   (selection, shard, epoch, wire) VALUES (?, ?, ?, ?)""",
                                  (*identity, expected[0]))
            self._require_exact_write(con, changed, identity, expected)

    def read(self, key: ApplicationCheckpoint) -> ApplicationCheckpoint:
        identity = self._key(key)
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("BEGIN")
            self._require_owner_schema(con)
            row = self._lookup(con, identity)
        if row is None:
            raise DatasetReadError("Unknown application checkpoint")
        actual = ApplicationCheckpoint.from_wire(row[0])
        if self._key(actual) != identity:
            raise DatasetReadError("Stored application checkpoint differs from its original row identity")
        return actual

    def _change(self, previous, candidate, write, *, expected_pending=None):
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity = self._key(previous)
            row = self._lookup(con, identity)
            if row is None or row[0] != previous.wire():
                raise DatasetReadError("Application progress changed or original owner was fenced")
            if write is not None:
                if row[1] != expected_pending:
                    raise DatasetReadError("Pending Stage output must be exactly reconciled before confirming progress")

                # Preserve the original transaction and protect its control
                # table from accidental application callback writes, including
                # indirect trigger actions and temp-schema shadowing. This is
                # a trusted application callback, not a hostile-code sandbox.
                def owner_table(name):
                    return type(name) is str and name.casefold() == "pangrova_application_checkpoint"

                def preserve_transaction(action, first, second, _database, _trigger):
                    if action in (sqlite3.SQLITE_TRANSACTION, sqlite3.SQLITE_SAVEPOINT,
                                  sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
                        return sqlite3.SQLITE_DENY
                    if action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE,
                                  sqlite3.SQLITE_CREATE_TABLE, sqlite3.SQLITE_CREATE_TEMP_TABLE,
                                  sqlite3.SQLITE_DROP_TABLE, sqlite3.SQLITE_DROP_TEMP_TABLE,
                                  sqlite3.SQLITE_CREATE_VIEW, sqlite3.SQLITE_CREATE_TEMP_VIEW,
                                  sqlite3.SQLITE_DROP_VIEW, sqlite3.SQLITE_DROP_TEMP_VIEW,
                                  sqlite3.SQLITE_CREATE_VTABLE, sqlite3.SQLITE_DROP_VTABLE):
                        if owner_table(first):
                            return sqlite3.SQLITE_DENY
                    if action in (sqlite3.SQLITE_ALTER_TABLE,
                                  sqlite3.SQLITE_CREATE_TRIGGER, sqlite3.SQLITE_CREATE_TEMP_TRIGGER,
                                  sqlite3.SQLITE_DROP_TRIGGER, sqlite3.SQLITE_DROP_TEMP_TRIGGER,
                                  sqlite3.SQLITE_CREATE_INDEX, sqlite3.SQLITE_CREATE_TEMP_INDEX,
                                  sqlite3.SQLITE_DROP_INDEX, sqlite3.SQLITE_DROP_TEMP_INDEX):
                        if owner_table(second):
                            return sqlite3.SQLITE_DENY
                    if action == sqlite3.SQLITE_PRAGMA and type(first) is str and first.casefold() == "writable_schema":
                        return sqlite3.SQLITE_DENY
                    return sqlite3.SQLITE_OK

                con.set_authorizer(preserve_transaction)
                try:
                    write(con, candidate.output_key)
                finally:
                    # Python 3.10 accepts None but does not reliably remove its
                    # authorizer. Restore trusted internal SQL only after the
                    # callback; this connection is owned and closed by us.
                    con.set_authorizer(lambda *_: sqlite3.SQLITE_OK)
                if not con.in_transaction:
                    raise DatasetReadError("Application callback must preserve its original transaction")
                if self._lookup(con, identity) != row:
                    raise DatasetReadError("Original application checkpoint changed during its receipt callback")

            # The original compare-and-swap is explicit at the actual write.
            # Inspect its effect as well: even a pre-existing application
            # trigger must not silently suppress or change the owner update.
            expected = (candidate.wire(), row[1] if write is None else None)
            if write is None:
                changed = con.execute("""UPDATE main.pangrova_application_checkpoint SET wire=?
                                       WHERE selection=? AND shard=? AND epoch=? AND wire=?
                                       AND pending_stage_output IS ?""",
                                      (expected[0], *identity, *row))
            else:
                changed = con.execute("""UPDATE main.pangrova_application_checkpoint
                                       SET wire=?, pending_stage_output=NULL
                                       WHERE selection=? AND shard=? AND epoch=? AND wire=?
                                       AND pending_stage_output IS ?""",
                                      (expected[0], *identity, *row))
            self._require_exact_write(con, changed, identity, expected)
        return candidate

    def handoff(self, previous: ApplicationCheckpoint, new_owner: str):
        if new_owner == previous.owner:
            raise ValueError("Handoff needs a distinct new owner")
        return self._change(previous, replace(previous, owner=new_owner, generation=previous.generation + 1), None)

    def acknowledge(self, previous: ApplicationCheckpoint, candidate: ApplicationCheckpoint,
                    write: Callable[[sqlite3.Connection, str], None]):
        if not callable(write) or candidate != previous.next(candidate.cursor,
                model_state_sha256=candidate.model_state_sha256, random_state_sha256=candidate.random_state_sha256):
            raise ValueError("Candidate must be exact application-confirmed original progress")
        return self._change(previous, candidate, write)

    @staticmethod
    def _intent_wire(intent):
        from ._output import StageOutputIntent
        if not isinstance(intent, StageOutputIntent):
            raise TypeError("Exact original Stage output intent required")
        return json.dumps(intent.wire(), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)

    @staticmethod
    def _intent_candidate(previous, intent):
        original = intent.candidate
        candidate = previous.next(original.cursor, model_state_sha256=original.model_state_sha256,
                                  random_state_sha256=original.random_state_sha256)
        # A fenced replacement may observe the original saved attempt, never
        # replace its input, transform, output receipt or idempotence key.
        if candidate != replace(original, owner=previous.owner, generation=previous.generation):
            raise DatasetReadError("Stage output intent differs from exact current application progression")
        return candidate

    @staticmethod
    def _file_attempt_wire(attempt):
        return json.dumps(attempt.wire(), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)

    def _replace_pending(self, con, identity, row, encoded):
        changed = con.execute("""UPDATE main.pangrova_application_checkpoint SET pending_stage_output=?
                              WHERE selection=? AND shard=? AND epoch=? AND wire=? AND pending_stage_output IS ?""",
                              (encoded, *identity, *row))
        self._require_exact_write(con, changed, identity, (row[0], encoded))

    def _owned_pending(self, con, previous):
        identity = self._key(previous)
        row = self._lookup(con, identity)
        if row is None or row[0] != previous.wire():
            raise DatasetReadError("Application progress changed or original owner was fenced")
        return identity, row

    def pending_file_output(self, previous: ApplicationCheckpoint):
        """Read the exact application-owned FILE attempt, not a proof of provider outcome."""
        from ._output import FileOutputAttempt, StageOutputIntent
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("BEGIN")
            self._require_owner_schema(con)
            _, row = self._owned_pending(con, previous)
        if row[1] is None:
            return None
        value = json.loads(row[1])
        if type(value) is not dict:
            raise DatasetReadError("Stored pending output is not a canonical application attempt")
        if type(value.get("version")) is not int:
            raise DatasetReadError("Stored pending output has no supported application version")
        if value["version"] == 1:
            # Existing Stage v1 stays the exact historical submission contract.
            stage = StageOutputIntent.from_wire(value)
            self._intent_candidate(previous, stage)
            if self._intent_wire(stage) != row[1]:
                raise DatasetReadError("Stored Stage intent differs from exact canonical attempt")
            return None
        if value["version"] == 3:
            raise DatasetReadError("Original bounded FILE roster is pending")
        if value["version"] != 2:
            raise DatasetReadError("Stored pending output has no supported application version")
        attempt = FileOutputAttempt.from_wire(value)
        self._intent_candidate(previous, attempt.intent)
        if self._file_attempt_wire(attempt) != row[1]:
            raise DatasetReadError("Stored FILE attempt differs from exact saved evidence")
        return attempt

    def _reserve_file_output(self, previous, intent, *, allow_first=True):
        from ._output import FileOutputAttempt, FileOutputOutcomeUncertain
        fresh = FileOutputAttempt(intent)
        candidate = self._intent_candidate(previous, intent)
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if row[1] is not None:
                value = json.loads(row[1])
                if type(value) is not dict:
                    raise DatasetReadError("Stored pending output is not a canonical application attempt")
                if value.get("version") != 2:
                    raise DatasetReadError("Use the exact saved Stage attempt; no FILE write is admitted")
                saved = FileOutputAttempt.from_wire(value)
                if self._file_attempt_wire(saved) != row[1] or saved.intent != intent:
                    raise DatasetReadError("Changed original durable FILE output attempt")
                if saved.acknowledged is None:
                    raise FileOutputOutcomeUncertain(saved)
                if candidate != intent.candidate:
                    raise DatasetReadError("Drain the previous FILE owner; replacement may not start publication")
                return saved, False
            if candidate != intent.candidate:
                raise DatasetReadError("Only the current original owner may reserve a fresh FILE output")
            if not allow_first:
                raise DatasetReadError("Read-only FILE recovery requires an exact durable positive ACK")
            self._replace_pending(con, identity, row, self._file_attempt_wire(fresh))
        return fresh, True

    def _record_file_ack(self, previous, unacknowledged, ack):
        from ._output import FileOutputAttempt
        saved = FileOutputAttempt(unacknowledged.intent, ack)
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if (unacknowledged.acknowledged is not None or
                    row[1] != self._file_attempt_wire(unacknowledged)
                    or self._intent_candidate(previous, saved.intent) != saved.intent.candidate):
                raise DatasetReadError("Exact current first FILE attempt required to save its actual ACK")
            self._replace_pending(con, identity, row, self._file_attempt_wire(saved))
        return saved

    def _transition_file_to_stage(self, previous, saved, stage_intent):
        # Only called after the existing conditional full read verifies the
        # original saved actual ACK and frozen bytes. It reserves the original
        # v1 Stage POST before dispatch, preserving GET-only crash recovery.
        if saved.acknowledged is None:
            raise DatasetReadError("An actual durable FILE ACK is required")
        intent = saved.intent
        if (stage_intent.candidate != intent.candidate or stage_intent.transform_sha256 != intent.transform_sha256
                or stage_intent.stage_id != intent.stage_id or stage_intent.destination_table_id != intent.destination_table_id
                or len(stage_intent.artifacts) != 1):
            raise DatasetReadError("Stage request differs from the saved bounded FILE attempt")
        self._require_exact_stage_artifact(intent, saved.acknowledged, stage_intent.artifacts[0])
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if (row[1] != self._file_attempt_wire(saved)
                    or self._intent_candidate(previous, intent) != intent.candidate):
                raise DatasetReadError("Exact current original FILE owner and durable ACK required")
            self._replace_pending(con, identity, row, self._intent_wire(stage_intent))
        return True

    def submit_file_output(self, previous, files, stage, intent, payload, *, verification_timeout=60,
                           window_bytes=64 * 1024 * 1024):
        """One bounded driver-owned single PUT then original Stage submission.

        Only a dedicated application output namespace and the same original
        authenticated client may be used. Crash/unknown before ACK persistence
        never authorizes a repeated PUT; a saved known ACK can only be read
        and verified, never replaced. Pass payload=None solely to recover a
        saved actual ACK without reconstructing the original payload. No
        missing-payload call can reserve or dispatch a new PUT. The external
        write is not transactional with the application DB. Drain old
        owners before takeover.
        """
        from io import BytesIO
        from math import isfinite
        from ..files import FileClient
        from ..stage import StageClient
        from ._output import (FileOutputIntent, FileOutputOutcomeUncertain, StageOutputIntent,
                              submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
        if (not isinstance(files, FileClient) or not isinstance(stage, StageClient)
                or files._client is not stage._client or not isinstance(intent, FileOutputIntent)
                or type(verification_timeout) not in (int, float) or not isfinite(verification_timeout)
                or not 0 < verification_timeout <= 600
                or type(window_bytes) is not int or not 1 <= window_bytes <= 64 * 1024 * 1024):
            raise ValueError("Use one original authenticated client, exact FILE intent and bounded verification")
        if payload is not None:
            intent.require_payload(payload)
        attempt, first = self._reserve_file_output(previous, intent, allow_first=payload is not None)
        if first:
            # Refence after durable reservation before the original PUT.
            if self.pending_file_output(previous) != attempt:
                raise DatasetReadError("Original FILE attempt changed before dispatch")
            try:
                ack = files.put_file(intent.location, BytesIO(payload), size=intent.size)
                attempt = self._record_file_ack(previous, attempt, ack)
            except Exception as failure:
                # A lost socket or local ACK persistence error must not
                # authorize a HEAD-based guess, clear, or repeat.
                raise FileOutputOutcomeUncertain(attempt) from failure
        artifact = verify_acknowledged_stage_artifact(
            files, attempt.acknowledged, intent.content_sha256, "application/octet-stream",
            max_bytes=intent.size, timeout=verification_timeout, window_bytes=window_bytes)
        stage_intent = StageOutputIntent(intent.candidate, intent.transform_sha256, intent.stage_id,
                                         intent.destination_table_id, (artifact,))

        def mark(value):
            exact = StageOutputIntent.from_wire(value)
            first_stage = self._transition_file_to_stage(previous, attempt, exact)
            if self.pending_stage_output(previous) != exact:
                raise DatasetReadError("Original Stage attempt changed before dispatch")
            return first_stage

        return stage_intent, submit_or_observe_stage_output(stage, stage_intent, mark)

    def pending_file_roster_output(self, previous: ApplicationCheckpoint):
        """Read the exact current application-owned roster; never infer a provider outcome."""
        from ._output import FileOutputRosterAttempt, StageOutputIntent
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("BEGIN")
            self._require_owner_schema(con)
            _, row = self._owned_pending(con, previous)
        if row[1] is None:
            return None
        value = json.loads(row[1])
        if type(value) is not dict:
            raise DatasetReadError("Stored pending output is not canonical application evidence")
        if value.get("version") == 1:
            stage = StageOutputIntent.from_wire(value)
            self._intent_candidate(previous, stage)
            if self._intent_wire(stage) != row[1]:
                raise DatasetReadError("Stored Stage intent differs from exact canonical attempt")
            return None
        if value.get("version") != 3:
            raise DatasetReadError("Original bounded FILE roster attempt required")
        attempt = FileOutputRosterAttempt.from_wire(value)
        self._intent_candidate(previous, attempt.intent)
        if self._file_attempt_wire(attempt) != row[1]:
            raise DatasetReadError("Stored FILE roster differs from exact saved evidence")
        return attempt

    def _claim_file_roster_next(self, previous, intent, payloads):
        from ._output import FileOutputRosterAttempt, FileOutputOutcomeUncertain
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if row[1] is None:
                saved = FileOutputRosterAttempt(intent)
            else:
                value = json.loads(row[1])
                if type(value) is not dict or value.get("version") != 3:
                    raise DatasetReadError("Use the exact saved output attempt; no new FILE write is admitted")
                saved = FileOutputRosterAttempt.from_wire(value)
                if self._file_attempt_wire(saved) != row[1] or saved.intent != intent:
                    raise DatasetReadError("Changed original durable FILE roster")
                if saved.entered:
                    raise FileOutputOutcomeUncertain(saved)
            if self._intent_candidate(previous, intent) != intent.candidate:
                raise DatasetReadError("Drain the previous FILE owner; replacement may not start publication")
            if saved.complete:
                return saved, None
            remaining = intent.outputs[len(saved.acknowledged):]
            if any(item.location.path not in payloads for item in remaining):
                raise DatasetReadError("Every unentered FILE requires its original bounded payload")
            # All supplied immutable bytes were verified before entering the CAS.
            # Only constant-size roster identities are changed inside this transaction.
            claimed = replace(saved, entered=True)
            self._replace_pending(con, identity, row, self._file_attempt_wire(claimed))
            return claimed, remaining[0]

    def _record_file_roster_ack(self, previous, claimed, ack):
        if not claimed.entered or claimed.complete:
            raise DatasetReadError("Exact entered FILE roster member required to save ACK")
        saved = replace(claimed, acknowledged=claimed.acknowledged + (ack,), entered=False)
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if row[1] != self._file_attempt_wire(claimed) or (
                    self._intent_candidate(previous, saved.intent) != saved.intent.candidate):
                raise DatasetReadError("Exact current FILE roster owner required to save original ACK")
            self._replace_pending(con, identity, row, self._file_attempt_wire(saved))
        return saved

    @staticmethod
    def _require_exact_stage_artifact(intent, ack, artifact):
        location = intent.location
        if ((artifact.space.kind, artifact.space.catalog, artifact.space.schema, artifact.space.space)
                != (location.kind, location.catalog, location.schema, location.space)
                or artifact.source.relative_path != location.path
                or artifact.source.immutable_version_id != ack.version
                or artifact.source.size_bytes != intent.size or artifact.content_sha256 != intent.content_sha256
                or artifact.mime_type != "application/octet-stream"):
            raise DatasetReadError("Stage artifact differs from the exact verified saved FILE ACK")

    def _transition_file_roster_to_stage(self, previous, saved, stage_intent):
        if saved.entered or not saved.complete:
            raise DatasetReadError("Every original FILE must have its actual durable ACK")
        intent = saved.intent
        first = intent.outputs[0]
        if (stage_intent.candidate, stage_intent.transform_sha256, stage_intent.stage_id,
                stage_intent.destination_table_id, len(stage_intent.artifacts)) != (
                first.candidate, first.transform_sha256, first.stage_id, first.destination_table_id, len(intent.outputs)):
            raise DatasetReadError("Stage request differs from the exact original FILE roster")
        for original, ack, artifact in zip(intent.outputs, saved.acknowledged, stage_intent.artifacts):
            self._require_exact_stage_artifact(original, ack, artifact)
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if (row[1] != self._file_attempt_wire(saved)
                    or self._intent_candidate(previous, intent) != intent.candidate):
                raise DatasetReadError("Exact original FILE roster owner and durable ACKs required")
            self._replace_pending(con, identity, row, self._intent_wire(stage_intent))
        return True

    def submit_file_outputs(self, previous, files, stage, intent, payloads=None, *, verification_timeout=60,
                            window_bytes=64 * 1024 * 1024):
        """Submit an exact bounded driver roster through the original FILE and Stage owners.

        `payloads` maps original relative paths to immutable bytes, only for
        unentered files. Already acknowledged members are reopened and fully
        verified without a new PUT. An entered member without a durable ACK
        permanently blocks the roster; do not retry, clear or infer success.
        All members must pass conditional readback before one original Stage
        POST; recovery after that admission is the original GET-only path.
        This remains application-owned local CAS, not distributed exactly-once.
        """
        from io import BytesIO
        from math import isfinite
        from time import monotonic
        from ..files import FileClient
        from ..stage import StageClient
        from ._output import (FileOutputRosterIntent, FileOutputOutcomeUncertain, StageOutputIntent,
                              submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
        if (not isinstance(files, FileClient) or not isinstance(stage, StageClient)
                or files._client is not stage._client or not isinstance(intent, FileOutputRosterIntent)
                or type(verification_timeout) not in (int, float) or not isfinite(verification_timeout)
                or not 0 < verification_timeout <= 600
                or type(window_bytes) is not int or not 1 <= window_bytes <= 64 * 1024 * 1024
                or (payloads is not None and type(payloads) is not dict)):
            raise ValueError("Use one original authenticated client, exact bounded FILE roster and verification")
        supplied = {} if payloads is None else dict(payloads)
        originals = {item.location.path: item for item in intent.outputs}
        if not originals.keys() >= supplied.keys():
            raise ValueError("Unexpected FILE payload outside the frozen roster")
        for path, payload in supplied.items():
            originals[path].require_payload(payload)
        while True:
            attempt, original = self._claim_file_roster_next(previous, intent, supplied)
            if original is None:
                break
            if self.pending_file_roster_output(previous) != attempt:
                raise DatasetReadError("Original FILE roster changed before dispatch")
            try:
                ack = files.put_file(original.location, BytesIO(supplied[original.location.path]), size=original.size)
                self._record_file_roster_ack(previous, attempt, ack)
            except Exception as failure:
                raise FileOutputOutcomeUncertain(attempt) from failure
        deadline = monotonic() + verification_timeout
        artifacts = []
        for original, ack in zip(intent.outputs, attempt.acknowledged):
            if self.pending_file_roster_output(previous) != attempt:
                raise DatasetReadError("Original FILE roster changed before verification")
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("FILE roster verification deadline exceeded")
            artifacts.append(verify_acknowledged_stage_artifact(
                files, ack, original.content_sha256, "application/octet-stream", max_bytes=original.size,
                timeout=remaining, window_bytes=window_bytes))
        first = intent.outputs[0]
        stage_intent = StageOutputIntent(first.candidate, first.transform_sha256, first.stage_id,
                                         first.destination_table_id, tuple(artifacts))

        def mark(value):
            exact = StageOutputIntent.from_wire(value)
            reserved = self._transition_file_roster_to_stage(previous, attempt, exact)
            if self.pending_stage_output(previous) != exact:
                raise DatasetReadError("Original Stage roster changed before dispatch")
            return reserved

        if monotonic() >= deadline:
            raise TimeoutError("FILE roster verification deadline exceeded")
        return stage_intent, submit_or_observe_stage_output(stage, stage_intent, mark)

    def pending_multipart_file_output(self, previous: ApplicationCheckpoint):
        """Retrieve only the saved original multipart session and immutable ACK."""
        from ._output import MultipartFileOutputAttempt
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("BEGIN")
            self._require_owner_schema(con)
            _, row = self._owned_pending(con, previous)
        if row[1] is None:
            return None
        value = json.loads(row[1])
        if type(value) is not dict:
            raise DatasetReadError("Stored pending output is not a canonical application attempt")
        if value.get("version") == 1:
            from ._output import StageOutputIntent
            stage = StageOutputIntent.from_wire(value)
            self._intent_candidate(previous, stage)
            if self._intent_wire(stage) != row[1]:
                raise DatasetReadError("Stored Stage intent differs from exact canonical attempt")
            return None
        if value.get("version") != 4:
            raise DatasetReadError("Original multipart FILE attempt required")
        attempt = MultipartFileOutputAttempt.from_wire(value)
        self._intent_candidate(previous, attempt.intent)
        if self._file_attempt_wire(attempt) != row[1]:
            raise DatasetReadError("Stored multipart FILE attempt differs from exact saved evidence")
        return attempt

    def _reserve_multipart_file_output(self, previous, intent, *, allow_first):
        from ._output import FileOutputOutcomeUncertain, MultipartFileOutputAttempt
        fresh = MultipartFileOutputAttempt(intent)
        if self._intent_candidate(previous, intent) != intent.candidate:
            raise DatasetReadError("Drain the original multipart FILE owner before handoff")
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if row[1] is not None:
                value = json.loads(row[1])
                if type(value) is not dict or value.get("version") != 4:
                    raise DatasetReadError("Use the exact saved output attempt; no multipart FILE write is admitted")
                saved = MultipartFileOutputAttempt.from_wire(value)
                if self._file_attempt_wire(saved) != row[1] or saved.intent != intent:
                    raise DatasetReadError("Changed original durable multipart FILE output attempt")
                if saved.uncertain:
                    raise FileOutputOutcomeUncertain(saved)
                return saved, False
            if not allow_first:
                raise DatasetReadError("Read-only multipart recovery requires a durable positive completion ACK")
            self._replace_pending(con, identity, row, self._file_attempt_wire(fresh))
        return fresh, True

    def _replace_multipart_file_attempt(self, previous, before, after):
        if before.intent != after.intent or before.acknowledged is not None:
            raise DatasetReadError("Multipart persistence must preserve the same original intent and first ACK")
        prior, current = before.receipt, after.receipt
        # Only transitions generated by the original FileClient are accepted.
        # A changed session/token/manifest or skipped ACK must never become
        # another provider write with the same application input identity.
        valid = False
        if prior is None:
            valid = (current is not None and current.source_manifest is None and not current.parts
                     and not current.completion_attempted and current.part_attempted is None
                     and after.acknowledged is None)
        elif after.acknowledged is not None:
            valid = prior.completion_attempted and current == prior
        elif current is not None and not prior.completion_attempted:
            if prior.source_manifest is None:
                valid = (current.source_manifest is not None
                         and current == replace(prior, source_manifest=current.source_manifest))
            elif prior.part_attempted is not None:
                # A definitive original 429 refusal restores the old receipt;
                # a positive acknowledged part extends the exact prior prefix.
                valid = current == replace(prior, part_attempted=None) or (
                    len(current.parts) == len(prior.parts) + 1
                    and current == replace(prior, part_attempted=None,
                                           parts=prior.parts + (current.parts[-1],)))
            elif prior.accepted_bytes < prior.total_bytes:
                valid = current == replace(prior, part_attempted=len(prior.parts) + 1)
            else:
                valid = current == replace(prior, completion_attempted=True)
        if not valid:
            raise DatasetReadError("Multipart receipt does not advance the original exact session")
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            identity, row = self._owned_pending(con, previous)
            if (row[1] != self._file_attempt_wire(before)
                    or self._intent_candidate(previous, after.intent) != after.intent.candidate):
                raise DatasetReadError("Exact current multipart FILE owner and original receipt required")
            self._replace_pending(con, identity, row, self._file_attempt_wire(after))
        return after

    def submit_multipart_file_output(self, previous, files, stage, intent, payload=None, *,
                                     verification_timeout=60, window_bytes=64 * 1024 * 1024):
        """Bounded original driver multipart→verified FILE→existing Stage CAS.

        The same original application row durably saves the entered begin,
        returned session, bound manifest, every original part intent/ACK,
        completion intent and actual completion ACK. Only a known active
        session can resume with the same immutable payload. Unknown begin,
        part or completion never dispatches another request or switches path.
        The existing exact no-provider-I/O admission refusal can resume.
        Pass payload=None only for an already saved actual completion ACK.
        No multipart provider status or automatic unknown recovery is implied.
        """
        from io import BytesIO
        from math import isfinite
        from ..files import FileClient, MultipartOutcomeUncertain, MultipartPartNotAdmitted
        from ..stage import StageClient
        from ._output import (FileOutputIntent, FileOutputOutcomeUncertain, StageOutputIntent,
                              submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
        if (not isinstance(files, FileClient) or not isinstance(stage, StageClient)
                or files._client is not stage._client or not isinstance(intent, FileOutputIntent)
                or type(verification_timeout) not in (int, float) or not isfinite(verification_timeout)
                or not 0 < verification_timeout <= 600
                or type(window_bytes) is not int or not 1 <= window_bytes <= 64 * 1024 * 1024):
            raise ValueError("Use one original authenticated client, exact FILE intent and bounded verification")
        if payload is not None:
            intent.require_payload(payload)
        attempt, first = self._reserve_multipart_file_output(previous, intent, allow_first=payload is not None)

        def save(receipt):
            nonlocal attempt
            attempt = self._replace_multipart_file_attempt(previous, attempt, replace(attempt, receipt=receipt))

        if first:
            if self.pending_multipart_file_output(previous) != attempt:
                raise DatasetReadError("Original multipart FILE attempt changed before begin")
            try:
                save(files.begin_upload(intent.location, total_bytes=intent.size,
                                        content_type="application/octet-stream"))
            except Exception as failure:
                raise FileOutputOutcomeUncertain(attempt) from failure
        if attempt.acknowledged is None:
            if payload is None:
                raise DatasetReadError("Original immutable payload is required for an active multipart session")
            source = BytesIO(payload)
            if attempt.receipt.source_manifest is None:
                files.bind_upload_source(attempt.receipt, source, save)
            source.seek(attempt.receipt.accepted_bytes)
            while attempt.receipt.accepted_bytes < intent.size:
                try:
                    files.upload_next_part(attempt.receipt, source, save)
                except MultipartPartNotAdmitted:
                    # The original FileClient restored its pre-I/O receipt
                    # through the same CAS. Only explicit later retry is safe.
                    raise
                except MultipartOutcomeUncertain as failure:
                    raise FileOutputOutcomeUncertain(attempt) from failure
            try:
                ack = files.complete_upload(attempt.receipt, save)
                attempt = self._replace_multipart_file_attempt(previous, attempt, replace(attempt, acknowledged=ack))
            except MultipartOutcomeUncertain as failure:
                raise FileOutputOutcomeUncertain(attempt) from failure
            except Exception as failure:
                # A positive external completion with failed local ACK storage
                # is still unknown. Do not read current HEAD to guess success.
                if attempt.receipt.completion_attempted:
                    raise FileOutputOutcomeUncertain(attempt) from failure
                raise
        artifact = verify_acknowledged_stage_artifact(
            files, attempt.acknowledged, intent.content_sha256, "application/octet-stream",
            max_bytes=intent.size, timeout=verification_timeout, window_bytes=window_bytes)
        stage_intent = StageOutputIntent(intent.candidate, intent.transform_sha256, intent.stage_id,
                                         intent.destination_table_id, (artifact,))

        def mark(value):
            exact = StageOutputIntent.from_wire(value)
            first_stage = self._transition_file_to_stage(previous, attempt, exact)
            if self.pending_stage_output(previous) != exact:
                raise DatasetReadError("Original Stage attempt changed before dispatch")
            return first_stage

        return stage_intent, submit_or_observe_stage_output(stage, stage_intent, mark)

    def pending_stage_output(self, previous: ApplicationCheckpoint):
        """Load only the current owner's exact durable attempt; no network I/O."""
        from ._output import StageOutputIntent
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("BEGIN")
            self._require_owner_schema(con)
            row = self._lookup(con, self._key(previous))
        if row is None or row[0] != previous.wire():
            raise DatasetReadError("Application progress changed or original owner was fenced")
        if row[1] is None:
            return None
        value = json.loads(row[1])
        if type(value) is not dict:
            raise DatasetReadError("Stored pending output is not a canonical application attempt")
        if value.get("version") in (2, 3, 4):
            raise DatasetReadError("Original FILE attempt is pending; Stage requires a verified immutable ACK")
        intent = StageOutputIntent.from_wire(value)
        self._intent_candidate(previous, intent)
        if self._intent_wire(intent) != row[1]:
            raise DatasetReadError("Stored Stage intent differs from exact canonical attempt")
        return intent

    def reserve_stage_output(self, previous: ApplicationCheckpoint, intent):
        """Durably record one attempt before the first POST, without progressing the cursor.

        True means this transaction introduced the exact attempt. False means
        only GET is allowed. A crash between this commit and the POST remains
        uncertain, never authorization to retry a write.
        """
        encoded = self._intent_wire(intent)
        candidate = self._intent_candidate(previous, intent)
        identity = self._key(previous)
        with closing(sqlite3.connect(self.database)) as con, con:
            self._begin_mutation(con)
            row = self._lookup(con, identity)
            if row is None or row[0] != previous.wire():
                raise DatasetReadError("Application progress changed or original owner was fenced")
            if row[1] is not None:
                if row[1] != encoded:
                    raise DatasetReadError("Changed original Stage output attempt")
                return False
            if candidate != intent.candidate:
                raise DatasetReadError("Only the current original owner may reserve a fresh Stage output")
            self._replace_pending(con, identity, row, encoded)
        return True

    def submit_stage_output(self, previous: ApplicationCheckpoint, stage, intent):
        """Use the original Stage submission/recovery helper with this existing CAS row.

        Ownership fences local mutation, never pretends to cancel an external
        request already admitted by the original owner. Drain old applications
        before handoff when immediate external-side-effect isolation is required.
        """
        from ._output import StageOutputIntent, submit_or_observe_stage_output

        def reserve(value):
            exact = StageOutputIntent.from_wire(value)
            first = self.reserve_stage_output(previous, exact)
            # Catch takeover before dispatch where possible. An already
            # admitted in-flight POST may complete; the new owner is GET-only.
            if self.pending_stage_output(previous) != exact:
                raise DatasetReadError("Original Stage output attempt changed before dispatch")
            return first

        return submit_or_observe_stage_output(stage, intent, reserve)

    def confirm_stage_output(self, previous: ApplicationCheckpoint, stage, intent, write):
        """Reconcile exact original terminal receipts before local atomic progress.

        write(conn, output_key, status) persists the application's verified
        output receipt in the same existing CAS transaction. The network
        proof is obtained first, with current Stage authorization; a later
        handoff or changed pending intent fences this transaction.
        """
        from ._output import require_published_stage_output
        if not callable(write):
            raise ValueError("Application receipt commit callback is required")
        encoded = self._intent_wire(intent)
        if self.pending_stage_output(previous) != intent:
            raise DatasetReadError("Exact original saved Stage output attempt required")
        candidate = self._intent_candidate(previous, intent)
        status = require_published_stage_output(stage, intent)
        return self._change(previous, candidate, lambda con, key: write(con, key, status),
                            expected_pending=encoded)
