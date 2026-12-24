"""V17 test-side executable reference, NOT runtime Meta or authentication implementation.

A registry-only revision stream is used here. A global Raft revision implementation may
skip unrelated commits only if its response explicitly certifies the complete interval.
Claims are already-verified abstract inputs, not JWTs or signature verification.
Time is a committed test input. No clocks, networking, production KV or persistence.
"""
from dataclasses import dataclass, replace
import unittest


class Reject(Exception):
    pass


@dataclass(frozen=True, order=True)
class Identity:
    role: str
    node: str
    domain: str
    incarnation: str


@dataclass(frozen=True)
class Claims:
    identity: Identity
    epoch: int
    expires: int


@dataclass(frozen=True)
class Member:
    identity: Identity
    generation: int
    deadline: int
    status: str


@dataclass(frozen=True)
class Event:
    revision: int
    key: tuple
    member: Member | None


@dataclass(frozen=True)
class Snapshot:
    epoch: int
    revision: int
    members: tuple


class RegistryOracle:
    """Small finite acceptance oracle. Capacity constants are illustrative, not production tuning."""
    def __init__(self, limit=8, history=4, receipts=16):
        self.epoch = 1
        self.term = 1
        self.now = 0
        self.revision = 0
        self.floor = 0
        self.limit = limit
        self.history = history
        self.receipt_limit = receipts
        self.members = {}
        self.generations = {}
        self.seen_incarnations = set()  # finite reference only; production needs durable non-reuse fence
        self.events = []
        self.receipts = {}
        self.charges = set()
        self.owners = {}
        self.owner_deadlines = {}
        self.next_fence = 0
        self.quorum = True
        self.clock_safe = True

    def _auth(self, claims, identity):
        if not self.quorum or not self.clock_safe:
            raise Reject("authority unavailable")
        if claims.identity != identity or claims.epoch != self.epoch or claims.expires <= self.now:
            raise Reject("stale or foreign claims")
        if identity.role not in ("worker", "coordinator"):
            raise Reject("role")

    @staticmethod
    def _key(identity):
        return identity.role, identity.node

    def _commit(self, key, member):
        if member is None:
            self.members.pop(key)
        else:
            self.members[key] = member
        self.revision += 1
        self.events.append(Event(self.revision, key, member))
        while len(self.events) > self.history:
            self.floor = self.events.pop(0).revision

    def register(self, claims, identity, request, ttl):
        self._auth(claims, identity)
        binding = identity, ttl
        if request in self.receipts:
            old_binding, result = self.receipts[request]
            if binding != old_binding:
                raise Reject("operation identity conflict")
            return result  # historical receipt, NOT newly current grant
        if len(self.receipts) >= self.receipt_limit:
            raise Reject("receipt budget")
        if ttl <= 0:
            raise Reject("lease")
        key = self._key(identity)
        previous = self.members.get(key)
        if previous is not None and previous.identity == identity:
            raise Reject("use exact original operation or renewal")
        # Same logical name may restart only with a new incarnation after old
        # membership retires/expires, never after a term change alone.
        if previous is not None and previous.deadline > self.now:
            raise Reject("live incarnation")
        if previous is None and len(self.members) >= self.limit:
            raise Reject("member budget")
        seen = self.generations.get(key)
        if identity in self.seen_incarnations:
            raise Reject("expired incarnation cannot reanimate")
        # Bounded test model deliberately retains a finite generation roster.
        if (key not in self.generations and len(self.generations) >= self.limit
                or len(self.seen_incarnations) >= self.receipt_limit):
            raise Reject("generation roster budget")
        generation = 1 if seen is None else seen[0] + 1
        member = Member(identity, generation, self.now + ttl, "REGISTERED")
        self.generations[key] = generation, identity.incarnation
        self.seen_incarnations.add(identity)
        self._commit(key, member)
        self.receipts[request] = binding, member
        return member

    def current(self, claims, expected):
        self._auth(claims, expected.identity)
        current = self.members.get(self._key(expected.identity))
        if current != expected or current.deadline <= self.now:
            raise Reject("not exact current live member")
        return current

    def update(self, claims, expected, action, ttl=0, operation=None):
        self._auth(claims, expected.identity)
        if action == "renew":
            if not operation:
                raise Reject("original renewal operation required")
            binding = ("renew", expected, ttl)
            if operation in self.receipts:
                old_binding, result = self.receipts[operation]
                if binding != old_binding:
                    raise Reject("operation identity conflict")
                return result  # original committed historical receipt, no new extension
            if len(self.receipts) >= self.receipt_limit:
                raise Reject("receipt budget")
        current = self.current(claims, expected)
        if action == "ready" and current.status == "REGISTERED":
            changed = replace(current, status="READY")
        elif action == "renew" and ttl > 0:
            deadline = self.now + ttl
            if deadline <= current.deadline:
                raise Reject("non-extension")
            changed = replace(current, deadline=deadline)
        elif action == "drain" and current.status == "READY":
            changed = replace(current, status="DRAINING")
        elif action == "leave" and current.status == "DRAINING":
            changed = None  # membership withdrawal, NOT charge release
        else:
            raise Reject("illegal transition")
        self._commit(self._key(expected.identity), changed)
        if action == "renew":
            self.receipts[operation] = binding, changed
        return changed

    def expire(self):
        if not self.quorum or not self.clock_safe:
            raise Reject("authority unavailable")
        for key, member in sorted(tuple(self.members.items())):
            if member.deadline <= self.now:
                self._commit(key, None)

    def snapshot(self):
        if not self.quorum:
            raise Reject("no authoritative read")
        return Snapshot(self.epoch, self.revision, tuple(sorted(self.members.items())))

    @staticmethod
    def page(snapshot, offset, size):
        if offset < 0 or offset > len(snapshot.members) or not 1 <= size <= 8:
            raise Reject("page budget")
        end = min(offset+size, len(snapshot.members))
        return snapshot.members[offset:end], end if end < len(snapshot.members) else None

    def watch(self, epoch, cursor, limit):
        if not self.quorum or epoch != self.epoch or cursor < self.floor or cursor > self.revision:
            raise Reject("RESYNC_REQUIRED")
        if not 1 <= limit <= self.history:
            raise Reject("watch budget")
        return tuple(e for e in self.events if e.revision > cursor)[:limit]

    def claim_query(self, claims, member, query, lease=10):
        self.current(claims, member)
        if member.identity.role != "coordinator" or member.status != "READY":
            raise Reject("not an active coordinator")
        if query in self.owners:
            raise Reject("existing exact owner")
        if lease <= 0 or len(self.owners) >= self.limit:
            raise Reject("query budget")
        self.next_fence += 1
        self.owners[query] = (member.identity, self.next_fence)
        self.owner_deadlines[query] = self.now + lease
        return self.owners[query]

    def issue(self, query, owner, owner_claims, worker_claims, worker, attempt):
        self._auth(owner_claims, owner[0])
        if owner[0].role != "coordinator":
            raise Reject("not a coordinator")
        if self.owners.get(query) != owner or self.owner_deadlines[query] <= self.now:
            raise Reject("not exact execution owner")
        self.current(worker_claims, worker)
        if worker.identity.role != "worker" or worker.status != "READY":
            raise Reject("not active")
        charge = query, owner, worker.identity, attempt
        if charge in self.charges or len(self.charges) >= self.limit:
            raise Reject("charge conflict / budget")
        self.charges.add(charge)
        return charge

    def drain_exact(self, charge):
        if charge not in self.charges:
            raise Reject("no original exact attempt receipt")
        self.charges.remove(charge)


class Projection:
    def __init__(self, snapshot):
        self.epoch, self.cursor = snapshot.epoch, snapshot.revision
        self.members = dict(snapshot.members)

    def apply(self, epoch, events):
        if epoch != self.epoch:
            raise Reject("RESYNC_REQUIRED")
        # All-or-none application; incomplete interval must not advance cursor.
        members = dict(self.members)
        cursor = self.cursor
        for e in events:
            if e.revision != cursor + 1:
                raise Reject("RESYNC_REQUIRED")
            if e.member is None:
                members.pop(e.key, None)
            else:
                members[e.key] = e.member
            cursor = e.revision
        self.members, self.cursor = members, cursor


class WatchAcceptance(unittest.TestCase):
    def setUp(self):
        self.r = RegistryOracle(history=4)

    def identity(self, node="w", incarnation="one", role="worker"):
        return Identity(role, node, "domain", incarnation)

    def claims(self, identity, expiry=100):
        return Claims(identity, self.r.epoch, expiry)

    def register(self, identity, request, ttl=10):
        return self.r.register(self.claims(identity), identity, request, ttl)

    def ready(self, identity, request, ttl=10):
        m = self.register(identity, request, ttl)
        return self.r.update(self.claims(identity), m, "ready")

    def test_register_not_ready_and_request_replay_does_not_extend(self):
        i = self.identity()
        a = self.register(i, "one")
        self.assertEqual("REGISTERED", a.status)
        self.r.now = 3
        self.assertEqual(a, self.register(i, "one"))
        self.assertEqual(1, self.r.revision)
        with self.assertRaises(Reject):
            self.register(i, "one", ttl=20)

    def test_fresh_incarnation_not_old_claims_or_ack(self):
        i = self.identity()
        old = self.ready(i, "a")
        self.r.now = 10
        self.r.expire()
        replacement = self.ready(self.identity(incarnation="two"), "b")
        self.assertGreater(replacement.generation, old.generation)
        for op in ("ready", "renew", "drain"):
            with self.assertRaises(Reject):
                self.r.update(self.claims(i), old, op, ttl=20, operation="stale-renew")
        with self.assertRaises(Reject):
            self.register(i, "new-request")
        with self.assertRaises(Reject):
            self.r.current(self.claims(i), self.register(i, "a"))

    def test_non_adjacent_old_incarnation_cannot_reanimate(self):
        first = self.identity(incarnation="one")
        self.ready(first, "one")
        self.r.now = 10
        self.r.expire()
        self.ready(self.identity(incarnation="two"), "two")
        self.r.now = 20
        self.r.expire()
        with self.assertRaises(Reject):
            self.register(first, "old-incarnation-new-request")

    def test_renew_ack_loss_never_changes_original_receipt(self):
        i = self.identity()
        old = self.ready(i, "a")
        self.r.now = 5
        actual = self.r.update(self.claims(i), old, "renew", ttl=20, operation="renew-original")
        # A caller holding only its old acknowledged receipt cannot use that
        # as current or pretend the deadline advanced; it must read back.
        self.assertEqual(10, old.deadline)
        self.assertEqual(25, actual.deadline)
        with self.assertRaises(Reject):
            self.r.current(self.claims(i), old)
        self.assertEqual(actual, self.r.current(self.claims(i), actual))
        before = self.r.revision
        self.r.now = 6
        self.assertEqual(actual, self.r.update(self.claims(i), old, "renew", ttl=20,
                                               operation="renew-original"))
        self.assertEqual(before, self.r.revision)
        with self.assertRaises(Reject):
            self.r.update(self.claims(i), old, "renew", ttl=30, operation="renew-original")
        with self.assertRaises(Reject):
            self.r.update(self.claims(i), old, "renew", ttl=20, operation="renew-new")
        self.assertEqual(actual, self.r.current(self.claims(i), actual))

    def test_expired_claims_and_wrong_role_no_mutation(self):
        i = self.identity()
        self.r.now = 10
        for claims in (self.claims(i, expiry=10),
                       self.claims(self.identity(role="coordinator")),
                       Claims(i, 0, 100)):
            with self.assertRaises(Reject):
                self.r.register(claims, i, "a", 10)
        self.assertEqual(0, self.r.revision)

    def test_paginated_snapshot_during_change_is_fixed_revision(self):
        self.ready(self.identity("a"), "a")
        self.ready(self.identity("b"), "b")
        s = self.r.snapshot()
        first, next_offset = self.r.page(s, 0, 1)
        self.ready(self.identity("c"), "c")
        second, end = self.r.page(s, next_offset, 1)
        self.assertEqual(s.members, first+second)
        self.assertIsNone(end)
        p = Projection(s)
        p.apply(s.epoch, self.r.watch(s.epoch, p.cursor, 2))
        self.assertEqual(dict(self.r.snapshot().members), p.members)

    def test_two_projections_reconnect_converge_without_replay(self):
        p, q = Projection(self.r.snapshot()), Projection(self.r.snapshot())
        self.ready(self.identity("a"), "a")
        p.apply(p.epoch, self.r.watch(p.epoch, p.cursor, 4))
        self.ready(self.identity("b"), "b")
        q.apply(q.epoch, self.r.watch(q.epoch, q.cursor, 4))
        p.apply(p.epoch, self.r.watch(p.epoch, p.cursor, 4))
        self.assertEqual(q.members, p.members)
        self.assertEqual(q.cursor, p.cursor)

    def test_watch_gap_duplicate_and_compaction_demand_resnapshot(self):
        p = Projection(self.r.snapshot())
        self.ready(self.identity("a"), "a")
        events = self.r.watch(p.epoch, p.cursor, 4)
        with self.assertRaises(Reject):
            p.apply(p.epoch, events[1:])
        self.assertEqual(0, p.cursor)
        p.apply(p.epoch, events)
        with self.assertRaises(Reject):
            p.apply(p.epoch, events)
        self.ready(self.identity("b"), "b")
        self.ready(self.identity("c"), "c")
        self.ready(self.identity("d"), "d")
        with self.assertRaises(Reject):
            self.r.watch(p.epoch, p.cursor, 4)
        q = Projection(self.r.snapshot())
        self.assertEqual(dict(self.r.snapshot().members), q.members)

    def test_old_epoch_watch_and_claims_rejected_term_independent(self):
        i = self.identity()
        m = self.ready(i, "a")
        claims = self.claims(i)
        p = Projection(self.r.snapshot())
        self.r.term += 1
        self.assertEqual(m, self.r.current(claims, m))
        self.assertEqual((), self.r.watch(p.epoch, p.cursor, 4))
        self.r.epoch += 1  # abstract cluster restored to independent authority
        with self.assertRaises(Reject):
            self.r.current(claims, m)
        with self.assertRaises(Reject):
            self.r.watch(p.epoch, p.cursor, 4)

    def test_quorum_unavailable_and_uncertain_clock_no_new_grant(self):
        i = self.identity()
        self.r.quorum = False
        with self.assertRaises(Reject):
            self.register(i, "a")
        with self.assertRaises(Reject):
            self.r.snapshot()
        self.r.quorum = True
        self.r.clock_safe = False
        with self.assertRaises(Reject):
            self.register(i, "a")
        self.assertEqual(0, self.r.revision)

    def test_drain_withdrawal_and_expiry_never_release_charge(self):
        c = self.identity("c", role="coordinator")
        cm = self.ready(c, "c")
        w = self.identity()
        wm = self.ready(w, "w")
        o = self.r.claim_query(self.claims(c), cm, "q")
        charge = self.r.issue("q", o, self.claims(c), self.claims(w), wm, "task")
        drained = self.r.update(self.claims(w), wm, "drain")
        with self.assertRaises(Reject):
            self.r.issue("q", o, self.claims(c), self.claims(w), drained, "new-task")
        self.r.update(self.claims(w), drained, "leave")
        self.r.now = 20
        self.r.expire()
        self.assertIn(charge, self.r.charges)
        with self.assertRaises(Reject):
            self.r.drain_exact((*charge[:-1], "unmatched-task"))
        self.r.drain_exact(charge)
        self.assertEqual(set(), self.r.charges)

    def test_active_active_separate_scopes_single_query_owner(self):
        a, b = self.identity("a", role="coordinator"), self.identity("b", role="coordinator")
        am, bm = self.ready(a, "a", ttl=10), self.ready(b, "b", ttl=30)
        qa = self.r.claim_query(self.claims(a), am, "qa")
        qb = self.r.claim_query(self.claims(b), bm, "qb")
        self.assertNotEqual(qa, qb)
        with self.assertRaises(Reject):
            self.r.claim_query(self.claims(b), bm, "qa")
        self.r.now = 11
        self.r.expire()
        # Other coordinator continues own/new queries; old query is not
        # automatically reissued or released just because its owner expired.
        qc = self.r.claim_query(self.claims(b), bm, "qc")
        self.assertEqual(b, qc[0])
        self.assertEqual(qa, self.r.owners["qa"])
        self.assertEqual(qb, self.r.owners["qb"])
        w = self.identity("fresh-worker")
        wm = self.ready(w, "worker")
        with self.assertRaises(Reject):
            self.r.issue("qa", qa, self.claims(a), self.claims(w), wm, "late-dispatch")
        with self.assertRaises(Reject):
            self.r.issue("qc", qc, self.claims(a), self.claims(w), wm, "foreign-owner")
        self.assertIn(self.r.issue("qc", qc, self.claims(b), self.claims(w), wm, "new-dispatch"),
                      self.r.charges)

    def test_snapshot_and_history_caps_fail_closed(self):
        self.r = RegistryOracle(limit=1, history=2, receipts=2)
        self.ready(self.identity(), "one")
        with self.assertRaises(Reject):
            self.register(self.identity("another"), "other")
        with self.assertRaises(Reject):
            self.r.page(self.r.snapshot(), 0, 9)
        with self.assertRaises(Reject):
            self.r.watch(1, self.r.revision, 3)


if __name__ == "__main__":
    unittest.main(verbosity=2)
