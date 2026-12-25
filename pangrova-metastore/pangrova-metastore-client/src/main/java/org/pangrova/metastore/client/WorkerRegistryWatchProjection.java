package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerRegistration;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Candidate discovery projection of the one authenticated Meta registry stream.
 * It grants no execution, registration or lease authority. The actual RegistryClient
 * must authenticate the response source, decode the original typed records, and
 * obtain the server's exact cursor. Unknown transport outcomes invalidate this view.
 */
public final class WorkerRegistryWatchProjection {
    private static final ByteString WORKERS = ByteString.copyFromUtf8("system/worker-registry/v1");
    private static final int MAX_WATCH_PAGE = 128;
    private static final int MAX_CURSOR_SEAL_BYTES = 4096;
    private static final int MAX_STATIC_BYTES = 4_227_072;

    public enum Lifecycle { REGISTERED, READY, DRAINING, RETIRED }

    /** Neutral in-process values, not another wire schema or unsigned token. */
    public record Route(ByteString cluster, ByteString group, ByteString scope,
                        long ownerEpoch, long directoryRevision, long authorityEpoch) {
        public Route {
            requireOpaque(cluster);
            requireOpaque(group);
            if (!WORKERS.equals(scope) || ownerEpoch == 0 || directoryRevision == 0 || authorityEpoch == 0) {
                throw new IllegalArgumentException("invalid exact registry route");
            }
        }
    }

    public record LogId(long term, long node, long index) {}

    public record Position(long sequence, LogId log) {
        public Position {
            Objects.requireNonNull(log);
            if (sequence == 0 || log.index() == 0) throw new IllegalArgumentException("invalid event position");
        }
    }

    public record Cut(Route route, long generation, long activation, LogId applied,
                      Instant observedAt, Instant expiresAt) {
        public Cut {
            Objects.requireNonNull(route);
            Objects.requireNonNull(applied);
            Objects.requireNonNull(observedAt);
            Objects.requireNonNull(expiresAt);
            if (generation == 0 || activation == 0 || !observedAt.isBefore(expiresAt)) {
                throw new IllegalArgumentException("invalid selected registry cut");
            }
        }
    }

    public record Cursor(Route route, long generation, long activation, LogId applied,
                         Optional<Position> after, ByteString sealedToken) {
        public Cursor {
            Objects.requireNonNull(route);
            Objects.requireNonNull(applied);
            Objects.requireNonNull(after);
            Objects.requireNonNull(sealedToken);
            if (generation == 0 || activation == 0 || sealedToken.isEmpty()
                    || sealedToken.size() > MAX_CURSOR_SEAL_BYTES
                    || after.isPresent() && !covers(after.orElseThrow().log(), applied)) {
                throw new IllegalArgumentException("invalid exact watch cursor");
            }
        }
    }

    public record Fence(WorkerRegistrationIdentity identity, long generation, long token) {
        public Fence {
            Objects.requireNonNull(identity);
            String workerId = identity.workerId();
            if (workerId.codePointCount(0, workerId.length()) > 128 || workerId.indexOf('\0') >= 0
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(workerId) || generation == 0 || token <= 0) {
                throw new IllegalArgumentException("invalid exact Worker fence");
            }
        }
        /** Returns the exact generated fence for bounded point/telemetry requests. */
        public org.pangrova.protocol.meta.v1.WorkerProcessFence wireFence() {
            return org.pangrova.protocol.meta.v1.WorkerProcessFence.newBuilder()
                    .setIdentity(org.pangrova.protocol.meta.v1.WorkerProcessIdentity.newBuilder()
                            .setWorkerId(identity.workerId())
                            .setAdmissionDomainId(identity.admissionDomainId())
                            .setIncarnationId(identity.incarnationId()))
                    .setGeneration(generation).setFencingToken(token).build();
        }
    }

    public record Lease(Fence fence, long revision, long staticRevision, ByteString staticSha256,
                        Lifecycle lifecycle, Instant expiresAt) {
        public Lease {
            Objects.requireNonNull(fence);
            Objects.requireNonNull(lifecycle);
            Objects.requireNonNull(expiresAt);
            requireDigest(staticSha256);
            if (revision == 0 || staticRevision == 0 || Long.compareUnsigned(staticRevision, revision) > 0) {
                throw new IllegalArgumentException("invalid exact Worker lease revision");
            }
        }
    }

    /** The actual already-decoded server static record; retain exact canonical bytes. */
    public static final class StaticRecord {
        private final Fence fence;
        private final long revision;
        private final WorkerRegistration registration;
        private final Optional<String> qualifiedWorkerPoolId;
        private final Instant registeredAt;
        private final int canonicalSize;
        private final ByteString digest;

        /** Retain the immutable generated registration, not a second copy of its large canonical bytes. */
        StaticRecord(WorkerProcessFence wireFence, long revision, AnchorInstant registeredAt,
                     WorkerRegistration registration, Optional<String> qualifiedWorkerPoolId) {
            WorkerRegistryIntentCodec.requireFence(wireFence);
            this.fence = new Fence(WorkerRegistryIntentCodec.identity(wireFence.getIdentity()),
                    wireFence.getGeneration(), wireFence.getFencingToken());
            this.revision = revision;
            this.registration = Objects.requireNonNull(registration);
            this.qualifiedWorkerPoolId = Objects.requireNonNull(qualifiedWorkerPoolId);
            this.registeredAt = CurrentAnchorReplyCodec.decodeInstant(registeredAt);
            ByteString canonical = WorkerRegistryIntentCodec.staticRecord(
                    wireFence, revision, registeredAt, registration, qualifiedWorkerPoolId);
            if (canonical.size() > MAX_STATIC_BYTES) {
                throw new IllegalArgumentException("invalid static record bound");
            }
            canonicalSize = canonical.size();
            digest = WorkerRegistryIntentCodec.sha256(canonical);
        }

        public Fence fence() { return fence; }
        public long revision() { return revision; }
        public WorkerRegistration registration() { return registration; }
        public Optional<String> qualifiedWorkerPoolId() { return qualifiedWorkerPoolId; }
        public Instant registeredAt() { return registeredAt; }
        public int canonicalSize() { return canonicalSize; }
        public ByteString digest() { return digest; }

        @Override public boolean equals(Object other) {
            return this == other || other instanceof StaticRecord record
                    && revision == record.revision && canonicalSize == record.canonicalSize
                    && fence.equals(record.fence) && registration.equals(record.registration)
                    && qualifiedWorkerPoolId.equals(record.qualifiedWorkerPoolId)
                    && registeredAt.equals(record.registeredAt) && digest.equals(record.digest);
        }

        @Override public int hashCode() {
            return Objects.hash(fence, revision, registration, qualifiedWorkerPoolId, registeredAt,
                    canonicalSize, digest);
        }
    }

    public record Member(StaticRecord registration, Lease lease, boolean transportFenced) {
        public Member {
            Objects.requireNonNull(registration);
            Objects.requireNonNull(lease);
            if (!registration.fence().equals(lease.fence()) || registration.revision() != lease.staticRevision()
                    || !registration.digest().equals(lease.staticSha256())) {
                throw new IllegalArgumentException("Worker static/lease exact identity differs");
            }
        }
        public String workerId() { return lease.fence().identity().workerId(); }
    }

    public record Event(Position position, Lease lease, boolean staticChanged, boolean transportFenced) {
        public Event {
            Objects.requireNonNull(position);
            Objects.requireNonNull(lease);
            if (transportFenced ? staticChanged || Long.compareUnsigned(lease.revision(), position.log().index()) >= 0
                    : position.log().index() != lease.revision()
                    || staticChanged != (lease.staticRevision() == lease.revision())) {
                throw new IllegalArgumentException("watch event and original lease revision differ");
            }
        }
    }

    public record Snapshot(Cut cut, Cursor cursor, Map<String, Member> members) {
        public Snapshot { members = Map.copyOf(members); }
    }

    /** Exact key for an already fetched, authenticated strong point response. */
    public record StaticIdentity(Fence fence, long revision, ByteString sha256) {
        public StaticIdentity {
            Objects.requireNonNull(fence);
            requireDigest(sha256);
            if (revision == 0) throw new IllegalArgumentException("invalid static revision");
        }
        public static StaticIdentity of(Lease lease) {
            return new StaticIdentity(lease.fence(), lease.staticRevision(), lease.staticSha256());
        }
    }

    private final int maxMembers;
    private final long maxStaticBytes;
    private final long maxViewLifetimeNanos;
    private final LongSupplier monotonicNanos;
    private Instant lastWall;
    private long lastTick;
    private ViewDeadline deadline;
    private ViewDeadline lastObservedCut;

    private record ClockSample(Instant wall, long ticks) {}

    private record ViewDeadline(Cut cut, long started, long budgetNanos) {}

    private Cut buildingCut;
    private Map<String, Member> building;
    private long buildingBytes;
    private Snapshot selected;
    private Snapshot pendingWatch;

    /** The local lifetime is an explicit trusted client bound, not a server grant. */
    public WorkerRegistryWatchProjection(int maxMembers, long maxStaticBytes, Duration maxViewLifetime) {
        this(maxMembers, maxStaticBytes, maxViewLifetime, System::nanoTime);
    }

    WorkerRegistryWatchProjection(int maxMembers, long maxStaticBytes, Duration maxViewLifetime,
                                  LongSupplier monotonicNanos) {
        Objects.requireNonNull(maxViewLifetime);
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos);
        if (maxMembers <= 0 || maxStaticBytes <= 0 || maxViewLifetime.isZero() || maxViewLifetime.isNegative()) {
            throw new IllegalArgumentException("invalid registry view bounds");
        }
        // All elapsed arithmetic uses signed-difference nanoTime semantics.
        try {
            this.maxViewLifetimeNanos = maxViewLifetime.toNanos();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Registry view lifetime exceeds monotonic range", overflow);
        }
        if (maxViewLifetimeNanos <= 0) throw new IllegalArgumentException("Invalid monotonic view lifetime");
        this.maxMembers = maxMembers;
        this.maxStaticBytes = maxStaticBytes;
    }

    /** Never represent unavailable/partial source state as a known empty roster. */
    public synchronized Optional<Snapshot> selected(Instant now) {
        try {
            ClockSample sample = sample(now);
            if (deadline != null) requireLive(deadline, sample);
        } catch (RuntimeException failure) {
            invalidate();
        }
        return Optional.ofNullable(selected);
    }

    /** Explicitly clears known candidate state on transport uncertainty or resync. */
    public synchronized void invalidate() {
        selected = null;
        pendingWatch = null;
        buildingCut = null;
        building = null;
        buildingBytes = 0;
        deadline = null;
    }

    /** Resync discards the old candidate view, then starts a new fixed-cut roster. */
    public synchronized void beginList(Cut cut, Instant now) {
        invalidate();
        try {
            deadline = deadline(cut, sample(now));
        } catch (RuntimeException failure) {
            invalidate();
            throw failure;
        }
        buildingCut = cut;
        building = new LinkedHashMap<>();
    }

    /** Complete roster published atomically exactly once, only with final server Watch cursor. */
    public synchronized boolean listPage(Cut cut, List<Member> members, boolean hasMore,
                                         Optional<Cursor> finalCursor, Instant now) {
        try {
            ClockSample sample = sample(now);
            if (deadline == null) return fail();
            requireLive(deadline, sample);
            if (building == null || !cut.equals(buildingCut) || members.size() > MAX_WATCH_PAGE
                    || hasMore == finalCursor.isPresent() || hasMore && members.isEmpty()) return fail();
            for (Member member : members) {
                if (Long.compareUnsigned(member.lease().revision(), cut.applied().index()) > 0
                        || building.putIfAbsent(member.workerId(), member) != null) return fail();
                buildingBytes = Math.addExact(buildingBytes, member.registration().canonicalSize());
                if (building.size() > maxMembers || buildingBytes > maxStaticBytes) return fail();
            }
            if (hasMore) return true;
            Cursor cursor = finalCursor.orElseThrow();
            if (!sameScope(cut, cursor) || !cut.applied().equals(cursor.applied())) return fail();
            selected = new Snapshot(cut, cursor, building);
            buildingCut = null;
            building = null;
            buildingBytes = 0;
            return true;
        } catch (RuntimeException failure) {
            return fail();
        }
    }

    /**
     * Bounded contiguous event page. Static change is fetched through the real
     * strong point path; a changed/missing result is not reconstructed or guessed.
     * On any mismatch the entire old projection is invalidated for a new List.
     */
    public synchronized boolean watchPage(Cursor expected, Cut cut, List<Event> events,
                                          Cursor next, boolean hasMore, Map<StaticIdentity, StaticRecord> staticRecords,
                                          Instant now) {
        try {
            ClockSample sample = sample(now);
            if (deadline == null) return fail();
            requireLive(deadline, sample);
            Snapshot base = selected != null ? selected : pendingWatch;
            if (base == null || !base.cursor().equals(expected) || !sameScope(cut, expected)
                    || !sameScope(cut, next) || cut.activation() != base.cut().activation()
                    || !covers(base.cut().applied(), cut.applied())
                    || cut.observedAt().isBefore(base.cut().observedAt())
                    || !covers(expected.applied(), cut.applied()) || events.size() > MAX_WATCH_PAGE
                    || staticRecords.size() > events.size() || hasMore && events.isEmpty()) return fail();
            // Same cut and incomplete pages keep the exact original cap. A
            // genuinely later authenticated cut may establish a new cap only
            // when the still-live original cursor/projection is validated.
            ViewDeadline nextDeadline = cut.equals(base.cut()) ? deadline : deadline(cut, sample);
            Map<String, Member> candidate = new LinkedHashMap<>(base.members());
            Set<StaticIdentity> used = new HashSet<>();
            long bytes = candidate.values().stream().mapToLong(m -> m.registration().canonicalSize()).sum();
            Optional<Position> after = expected.after();
            LogId processed = expected.applied();
            for (Event event : events) {
                long seq = after.map(Position::sequence).orElse(0L);
                if (seq == -1L || event.position().sequence() != seq + 1 || !later(processed, event.position().log())
                        || !covers(event.position().log(), cut.applied())) return fail();
                Lease lease = event.lease();
                String key = lease.fence().identity().workerId();
                Member previous = candidate.get(key);
                StaticRecord registration;
                if (event.transportFenced()) {
                    // Root revocation changes transport eligibility only; the
                    // original historical lease and static bytes stay exact.
                    if (previous == null || previous.transportFenced() || !previous.lease().equals(lease)) {
                        return fail();
                    }
                    registration = previous.registration();
                } else if (event.staticChanged()) {
                    if (previous != null && previous.transportFenced()
                            && previous.lease().fence().equals(lease.fence())) return fail();
                    if (!validStaticTransition(previous, lease)) return fail();
                    StaticIdentity identity = StaticIdentity.of(lease);
                    registration = staticRecords.get(identity);
                    if (registration == null || !used.add(identity)) return fail();
                } else {
                    if (!validLeaseTransition(previous, lease) || previous.transportFenced()) return fail();
                    registration = previous.registration();
                }
                Member member = new Member(registration, lease, event.transportFenced());
                if (previous != null) {
                    bytes = Math.subtractExact(bytes, previous.registration().canonicalSize());
                }
                bytes = Math.addExact(bytes, registration.canonicalSize());
                candidate.put(key, member);
                if (candidate.size() > maxMembers || bytes > maxStaticBytes) return fail();
                after = Optional.of(event.position());
                processed = event.position().log();
            }
            LogId expectedProgress = hasMore ? processed : cut.applied();
            if (!next.after().equals(after) || !next.applied().equals(expectedProgress)
                    || used.size() != staticRecords.size()) return fail();
            Snapshot completed = new Snapshot(cut, next, candidate);
            deadline = nextDeadline;
            // An incomplete page has only processed a prefix of the selected cut.
            // Do not expose a partially updated roster as the complete current view.
            if (hasMore) {
                selected = null;
                pendingWatch = completed;
            } else {
                selected = completed;
                pendingWatch = null;
            }
            return true;
        } catch (RuntimeException failure) {
            return fail();
        }
    }

    private static boolean validStaticTransition(Member previous, Lease next) {
        if (next.lifecycle() != Lifecycle.REGISTERED && previous == null) return false;
        if (previous == null) return next.fence().generation() == 1 && next.fence().token() == 1;
        Lease old = previous.lease();
        if (Long.compareUnsigned(next.revision(), old.revision()) <= 0) return false;
        if (next.fence().equals(old.fence())) {
            if (old.lifecycle() == Lifecycle.RETIRED || old.lifecycle() == Lifecycle.DRAINING) {
                return next.lifecycle() == old.lifecycle() && old.lifecycle() != Lifecycle.RETIRED;
            }
            return next.lifecycle() == Lifecycle.REGISTERED;
        }
        return !next.fence().identity().equals(old.fence().identity()) && next.lifecycle() == Lifecycle.REGISTERED
                && old.fence().generation() != -1L && next.fence().generation() == old.fence().generation() + 1
                && old.fence().token() != Long.MAX_VALUE && next.fence().token() == old.fence().token() + 1;
    }

    private static boolean validLeaseTransition(Member previous, Lease next) {
        if (previous == null) return false;
        Lease old = previous.lease();
        if (!next.fence().equals(old.fence()) || next.staticRevision() != old.staticRevision()
                || !next.staticSha256().equals(old.staticSha256())
                || Long.compareUnsigned(next.revision(), old.revision()) <= 0) return false;
        return switch (old.lifecycle()) {
            case REGISTERED -> true;
            case READY -> next.lifecycle() != Lifecycle.REGISTERED;
            case DRAINING -> next.lifecycle() == Lifecycle.DRAINING || next.lifecycle() == Lifecycle.RETIRED;
            case RETIRED -> false;
        };
    }

    private boolean fail() {
        invalidate();
        return false;
    }
    private static boolean sameScope(Cut cut, Cursor cursor) {
        return cut.route().equals(cursor.route()) && cut.generation() == cursor.generation()
                && cut.activation() == cursor.activation();
    }
    private static boolean later(LogId old, LogId next) {
        if (Long.compareUnsigned(next.index(), old.index()) <= 0) return false;
        int term = Long.compareUnsigned(next.term(), old.term());
        return term > 0 || term == 0 && Long.compareUnsigned(next.node(), old.node()) >= 0;
    }
    private static boolean covers(LogId old, LogId next) { return old.equals(next) || later(old, next); }
    private ClockSample sample(Instant wall) {
        Objects.requireNonNull(wall);
        long ticks = monotonicNanos.getAsLong();
        if (lastWall != null && (wall.isBefore(lastWall) || ticks - lastTick < 0)) {
            throw new IllegalArgumentException("registry observation clock regressed");
        }
        lastWall = wall;
        lastTick = ticks;
        return new ClockSample(wall, ticks);
    }

    private ViewDeadline deadline(Cut cut, ClockSample sample) {
        Objects.requireNonNull(cut);
        if (sample.wall().isBefore(cut.observedAt()) || !sample.wall().isBefore(cut.expiresAt())) {
            throw new IllegalArgumentException("expired or regressing registry read");
        }
        if (lastObservedCut != null) {
            Cut previous = lastObservedCut.cut();
            if (cut.equals(previous)) {
                requireLive(lastObservedCut, sample);
                return lastObservedCut;
            }
            if (cut.route().equals(previous.route()) && cut.generation() == previous.generation()
                    && cut.activation() == previous.activation()
                    && (!covers(previous.applied(), cut.applied()) || cut.observedAt().isBefore(previous.observedAt())
                    || cut.applied().equals(previous.applied()) && cut.observedAt().equals(previous.observedAt()))) {
                throw new IllegalArgumentException("registry observation did not advance");
            }
        }
        Duration remaining = Duration.between(sample.wall(), cut.expiresAt());
        long budget = remaining.compareTo(Duration.ofNanos(maxViewLifetimeNanos)) > 0
                ? maxViewLifetimeNanos : remaining.toNanos();
        lastObservedCut = new ViewDeadline(cut, sample.ticks(), budget);
        return lastObservedCut;
    }

    private static void requireLive(ViewDeadline deadline, ClockSample sample) {
        long elapsed = sample.ticks() - deadline.started();
        if (elapsed < 0 || elapsed >= deadline.budgetNanos()
                || sample.wall().isBefore(deadline.cut().observedAt())
                || !sample.wall().isBefore(deadline.cut().expiresAt())) {
            throw new IllegalArgumentException("expired or regressing registry read");
        }
    }
    private static void requireOpaque(ByteString value) {
        if (value == null || value.isEmpty() || value.size() > 128) {
            throw new IllegalArgumentException("invalid scope ID");
        }
    }
    private static void requireDigest(ByteString value) {
        if (value == null || value.size() != 32) throw new IllegalArgumentException("invalid static digest");
    }
}
