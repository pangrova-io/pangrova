package org.pangrova.metastore.client;

import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.StartWorkerList;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerMemberObservation;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerReadCut;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Cursor;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Cut;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Event;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Fence;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lease;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lifecycle;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.LogId;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Member;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Position;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Route;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Snapshot;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.StaticIdentity;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.StaticRecord;

/**
 * Actual selected Meta Registry discovery into one advisory immutable topology
 * projection. No Worker mutation, alternate endpoint, cache authority or synthetic
 * heartbeat. Existing scheduling must still use the exact strong admission path.
 */
public final class RegistryDiscovery implements AutoCloseable {
    private final MetaClient client;
    private final MetaRoute route;
    private final WorkerRegistryWatchProjection projection;
    private final int pageMembers;
    private final int pageBytes;
    private final int maxRoster;
    private final RegistrySoftTelemetry soft;
    private final java.util.concurrent.Semaphore checkingTelemetry;
    private final AtomicBoolean busy = new AtomicBoolean();
    private boolean closed;
    private AutoCloseable active;

    RegistryDiscovery(MetaClient client, MetaRoute route, int pageMembers, int pageBytes, int maxRoster,
                      long maxStaticBytes, Duration maxViewLifetime) {
        this.client = Objects.requireNonNull(client);
        this.route = Objects.requireNonNull(route);
        RegistryReplyCodec.requirePageLimits(pageMembers, pageBytes);
        if (maxRoster <= 0) throw new IllegalArgumentException("invalid Registry roster limit");
        this.pageMembers = pageMembers;
        this.pageBytes = pageBytes;
        this.maxRoster = maxRoster;
        this.soft = new RegistrySoftTelemetry(maxRoster);
        this.checkingTelemetry = new java.util.concurrent.Semaphore(Math.min(64, maxRoster));
        projection = new WorkerRegistryWatchProjection(maxRoster, maxStaticBytes, maxViewLifetime);
    }

    /** Unknown and expired views are absent, not an authoritative empty roster. */
    public synchronized Optional<Snapshot> selected() {
        return closed ? Optional.empty() : projection.selected(Instant.now());
    }

    private synchronized Snapshot completedView() {
        var view = selected().orElseThrow();
        soft.retain(view);
        return view;
    }

    private synchronized void invalidateSelectedViews() {
        projection.invalidate();
        soft.clear();
    }

    /** Replace the one advisory view only after a complete authentic fixed List. */
    public Snapshot resync(Instant deadline) {
        enter();
        invalidateSelectedViews();
        try (RegistryListSession session = client.listWorkers(route, ListWorkersRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route)).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setMaxMembers(pageMembers).setMaxResponseBytes(pageBytes)
                .setFresh(StartWorkerList.newBuilder()).build(),
                maxRoster)) {
            attach(session);
            boolean first = true;
            while (true) {
                var response = session.nextPage();
                if (!response.hasPage()) {
                    String reason = response.hasUnavailable() ? response.getUnavailable().getReason().name()
                            : response.getResultCase().name();
                    throw new IllegalStateException("Registry List requires fresh qualified read: " + reason);
                }
                var page = response.getPage();
                Cut cut = cut(page.getCut());
                List<Member> members = new ArrayList<>(page.getMembersCount());
                for (var member : page.getMembersList()) members.add(member(member, page.getCut()));
                Optional<Cursor> after = page.hasCompleteWatchCursor()
                        ? Optional.of(cursor(page.getCompleteWatchCursor())) : Optional.empty();
                synchronized (this) {
                    requireOpen();
                    if (first) {
                        projection.beginList(cut, Instant.now());
                        first = false;
                    }
                    if (!projection.listPage(cut, members, page.hasNextPageToken(), after, Instant.now())) {
                        throw new IllegalStateException("Registry List projection could not accept exact page");
                    }
                    if (after.isPresent()) return completedView();
                }
            }
        } catch (RuntimeException failure) {
            invalidateSelectedViews();
            throw failure;
        } finally {
            leave();
        }
    }

    /**
     * Follow one complete current Watch cut on the same selected service. If a
     * static change cannot be reopened exactly or any response is unavailable,
     * invalidate all candidate state; the caller must perform a fresh List.
     */
    public Snapshot follow(Instant deadline) {
        enter();
        try {
            Cursor initial = selected().orElseThrow(() -> new IllegalStateException("Registry resync required"))
                    .cursor();
            var request = WatchWorkersRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                    .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setCursor(wireCursor(initial))
                    .setMaxEvents(pageMembers).setMaxResponseBytes(pageBytes).build();
            try (RegistryWatchSession session = client.watchWorkers(route, request)) {
                attach(session);
                Cursor expected = initial;
                while (true) {
                    var response = session.nextPage();
                    if (!response.hasPage()) throw new IllegalStateException("Registry Watch requires resync");
                    var page = response.getPage();
                    List<Event> events = new ArrayList<>(page.getEventsCount());
                    Map<StaticIdentity, StaticRecord> statics = new HashMap<>();
                    for (var event : page.getEventsList()) {
                        Lease lease = lease(event.getLease());
                        events.add(new Event(position(event.getPosition()), lease, event.getRegistrationChanged(),
                                event.getTransportFenced()));
                        if (event.getRegistrationChanged()) {
                            var staticRecord = reopen(event.getLease(), page.getCut(), deadline).registration();
                            StaticIdentity key = StaticIdentity.of(lease);
                            if (statics.putIfAbsent(key, staticRecord) != null) {
                                throw new IllegalStateException("duplicate static record in Watch page");
                            }
                        }
                    }
                    Cursor next = cursor(page.getNext());
                    synchronized (this) {
                        requireOpen();
                        try {
                            if (!projection.watchPage(expected, cut(page.getCut()), events, next, page.getHasMore(),
                                    statics, Instant.now())) {
                                throw new IllegalStateException("Registry Watch projection resync required");
                            }
                            session.acknowledge(page.getNext());
                            expected = next;
                            if (!page.getHasMore()) return completedView();
                        } catch (RuntimeException failure) {
                            invalidateSelectedViews();
                            throw failure;
                        }
                    }
                }
            }
        } catch (RuntimeException failure) {
            invalidateSelectedViews();
            throw failure;
        } finally {
            leave();
        }
    }

    /** Fresh original point observation for the exact registered process; not a cached authorization. */
    public org.pangrova.protocol.meta.v1.GetWorkerResponse point(String id, WorkerProcessFence expected,
                                                                LogId minimumApplied, Instant deadline) {
        synchronized (this) {
            if (closed) throw new IllegalStateException("Registry discovery closed");
        }
        var request = GetWorkerRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route))
                .setWorkerId(id).setExpected(expected)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        if (minimumApplied != null) request.setMinimumApplied(wireLog(minimumApplied));
        return client.getWorker(route, request.build());
    }

    /** Fresh selected hard identity lookup. The caller must distinguish known absence from unavailable. */
    public org.pangrova.protocol.meta.v1.GetWorkerResponse currentPoint(String workerId, Instant deadline) {
        synchronized (this) {
            requireOpen();
        }
        return client.getWorker(route, GetWorkerRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route)).setWorkerId(workerId)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build());
    }

    /** Internal Coordinator receiver: same authenticated selected channel, no separately selected certificate map. */
    public boolean recordWorkerTelemetry(com.google.protobuf.ByteString originalLeaf,
            ReportWorkerSoftTelemetryRequest report, Instant deadline) {
        if (!checkingTelemetry.tryAcquire()) return false;
        try {
            MetaWireCodec.requireKnown(report);
            var original = RegistryReplyCodec.requireRoute(route, report.getRoute(), report.getAbsoluteDeadline());
            if (!original.isAfter(Instant.now())) return false;
            return recordCheckedTelemetry(originalLeaf, report, original.isBefore(deadline) ? original : deadline);
        } finally {
            checkingTelemetry.release();
        }
    }

    private boolean recordCheckedTelemetry(com.google.protobuf.ByteString originalLeaf,
            ReportWorkerSoftTelemetryRequest report, Instant deadline) {
        var expected = report.getExpected().getIdentity();
        var sample = WorkerSoftTelemetryCodec.toHeartbeat(report.getSample(), expected.getWorkerId(),
                expected.getAdmissionDomainId(), expected.getIncarnationId());
        long weight = RegistrySoftTelemetry.weight(sample);
        final long generation;
        synchronized (this) {
            requireOpen();
            var member = selected().map(view -> view.members().get(sample.workerId())).orElse(null);
            if (member == null || member.transportFenced() || member.lease().lifecycle() != Lifecycle.READY
                    || !member.lease().fence().wireFence().equals(report.getExpected())) return false;
            generation = soft.generation();
        }
        var result = client.verifyWorkerTelemetryPeer(route,
                org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerRequest.newBuilder()
                        .setRoute(MetaWireCodec.encodeRoute(route)).setOriginalLeafSha256(originalLeaf)
                        .setExpected(expected).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build());
        if (result instanceof WorkerTelemetryVerification.Unavailable unavailable) {
            var status = unavailable.reason().getReason()
                    == org.pangrova.protocol.meta.v1.WorkerUnavailable.Reason.PERMISSION_DENIED
                    ? io.grpc.Status.PERMISSION_DENIED : io.grpc.Status.UNAVAILABLE;
            throw status.withDescription("Worker soft telemetry peer not verified").asRuntimeException();
        }
        synchronized (this) {
            requireOpen();
            var view = selected();
            if (view.isEmpty()) return false;
            var proof = (WorkerTelemetryVerification.Verified) result;
            var observation = proof.claim();
            // No callbacks, network or user code under this lock. Close and local publication are ordered.
            if (!observation.getLease().getFence().equals(report.getExpected())) return false;
            return soft.publish(sample, generation, report.getSample().getSampleSequence(), weight,
                    cut(observation.getCut()), lease(observation.getLease()),
                    view.orElseThrow(), proof.originalBudget());
        }
    }

    /**
     * Fresh Coordinator-only Meta read of one bounded current sample. The
     * observation must bind the exact selected member, fence, static record,
     * current lease, live cut and bounded sample; absence or unavailable is
     * explicit empty rather than a synthetic sample.
     */
    public Optional<org.pangrova.protocol.rest.worker.HeartbeatRequest> readWorkerTelemetry(
            Member member, Instant deadline) {
        Objects.requireNonNull(member);
        Objects.requireNonNull(deadline);
        final RegistrySoftTelemetry.Pull original;
        synchronized (this) {
            requireOpen();
            if (selected().isEmpty()) return Optional.empty();
            original = soft.beginPull(member.workerId());
        }
        // Never replace the original deadline with a fresh budget on Watch publication.
        var budget = MetaCallDeadline.start(deadline, Duration.ofSeconds(5));
        boolean published = false;
        try {
            var result = poll(member, deadline, original.generation(), budget);
            published = result.isPresent();
            return result;
        } finally {
            if (!published) {
                synchronized (this) {
                    soft.discardPull(original);
                }
            }
        }
    }

    private Optional<org.pangrova.protocol.rest.worker.HeartbeatRequest> poll(
            Member member, Instant deadline, long generation, MetaCallDeadline budget) {
        var response = client.readWorkerSoftTelemetry(route, ReadWorkerSoftTelemetryRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route)).setWorkerId(member.workerId())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build());
        if (response.hasUnavailable() || response.hasAbsent()) return Optional.empty();
        var observation = response.getObservation();
        synchronized (this) {
            requireOpen();
            var view = selected().orElse(null);
            if (view == null) return Optional.empty();
            var current = view.members().get(member.workerId());
            if (current == null || !current.equals(member) || current.transportFenced()) {
                return Optional.empty();
            }
            Cut cut = cut(observation.getCut());
            Lease lease = lease(observation.getLease());
            if (!cut.route().equals(view.cut().route())
                    || cut.generation() != view.cut().generation()
                    || cut.activation() != view.cut().activation()
                    || !WorkerRegistryWatchProjection.covers(view.cut().applied(), cut.applied())
                    || cut.observedAt().isBefore(view.cut().observedAt())
                    || !lease.fence().equals(current.lease().fence())
                    || lease.staticRevision() != current.lease().staticRevision()
                    || !lease.staticSha256().equals(current.lease().staticSha256())
                    || lease.lifecycle() != Lifecycle.READY
                    || Long.compareUnsigned(lease.revision(), current.lease().revision()) < 0
                    || Long.compareUnsigned(lease.revision(), cut.applied().index()) > 0
                    || !lease.expiresAt().isAfter(Instant.now())
                    || !cut.observedAt().isBefore(lease.expiresAt())) {
                throw new IllegalArgumentException(
                        "Worker soft telemetry differs from exact selected member, lease or cut");
            }
            var registration = current.registration().registration();
            var sample = WorkerSoftTelemetryCodec.toHeartbeat(observation.getSample(),
                    member.workerId(), registration.getIdentity().getAdmissionDomainId(),
                    registration.getIdentity().getIncarnationId());
            return soft.publishPull(sample, generation, observation.getSample().getSampleSequence(),
                    cut, lease, view, budget)
                    ? Optional.of(sample) : Optional.empty();
        }
    }

    /** The selected member and the sample's original proof must both still be live. */
    public synchronized Optional<org.pangrova.protocol.rest.worker.HeartbeatRequest> placementTelemetry(
            Member member) {
        var view = selected().orElse(null);
        if (view == null || !member.equals(view.members().get(member.workerId()))) return Optional.empty();
        return soft.current(member.workerId(), view);
    }

    /** Latest local, advisory sample only if its hard topology and original time budget still match. */
    public synchronized Optional<org.pangrova.protocol.rest.worker.HeartbeatRequest> currentWorkerTelemetry(
            String workerId) {
        var view = selected().orElse(null);
        var member = view == null ? null : view.members().get(workerId);
        return member != null && soft.supersedesPull(workerId, member.lease())
                ? soft.current(workerId, view) : Optional.empty();
    }

    /** Actual private identity read from the same selected channel; no soft roster or local cache grant. */
    public WorkerPrivatePeerVerification verifyWorkerPrivatePeer(com.google.protobuf.ByteString originalLeaf,
            org.pangrova.protocol.meta.v1.CoordinatorProcessFence coordinator,
            java.util.Optional<org.pangrova.protocol.meta.v1.WorkerProcessIdentity> expected,
            org.pangrova.protocol.meta.v1.WorkerPrivatePeerPurpose purpose, Instant deadline) {
        synchronized (this) {
            requireOpen();
        }
        var request = org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route)).setOriginalLeafSha256(originalLeaf)
                .setPurpose(purpose).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        expected.ifPresent(request::setExpected);
        var verified = client.verifyWorkerPrivatePeer(route, coordinator, request.build());
        synchronized (this) {
            requireOpen();
        }
        return verified;
    }

    private Member reopen(WorkerLease expected, WorkerReadCut minimum, Instant deadline) {
        var response = client.getWorker(route, GetWorkerRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route))
                .setWorkerId(expected.getFence().getIdentity().getWorkerId()).setExpected(expected.getFence())
                .setMinimumApplied(minimum.getApplied())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build());
        if (!response.hasObservation() || !response.getObservation().hasMember()) {
            throw new IllegalStateException("exact Watch static record no longer available");
        }
        var member = member(response.getObservation().getMember(), response.getObservation().getCut());
        if (!member.registration().fence().equals(fence(expected.getFence()))
                || member.registration().revision() != expected.getRegistrationRevision()
                || !member.registration().digest().equals(expected.getRegistrationRecordSha256())) {
            throw new IllegalStateException("Watch static record changed before qualified point read");
        }
        return member;
    }

    private static Member member(WorkerMemberObservation value, WorkerReadCut cut) {
        RegistryReplyCodec.requireMember(value, cut);
        var stat = new StaticRecord(value.getLease().getFence(), value.getLease().getRegistrationRevision(),
                value.getRegisteredAt(), value.getRegistration(), WorkerRegistryIntentCodec.qualifiedPool(
                        value.hasQualifiedWorkerPoolId(), value.getQualifiedWorkerPoolId()));
        return new Member(stat, lease(value.getLease()), value.getTransportFenced());
    }

    private static Fence fence(WorkerProcessFence value) {
        return new Fence(WorkerRegistryIntentCodec.identity(value.getIdentity()), value.getGeneration(),
                value.getFencingToken());
    }

    private static Lease lease(WorkerLease value) {
        Lifecycle lifecycle = switch (value.getLifecycle()) {
            case WORKER_REGISTERED -> Lifecycle.REGISTERED;
            case WORKER_READY -> Lifecycle.READY;
            case WORKER_DRAINING -> Lifecycle.DRAINING;
            case WORKER_RETIRED -> Lifecycle.RETIRED;
            default -> throw new IllegalArgumentException("unknown Worker lifecycle");
        };
        return new Lease(fence(value.getFence()), value.getRevision(), value.getRegistrationRevision(),
                value.getRegistrationRecordSha256(), lifecycle,
                MetaWireCodec.decodeInstant(value.getCommittedExpiresAt()));
    }

    private static Cut cut(WorkerReadCut value) {
        return new Cut(route(value.getRoute()), value.getGeneration(), value.getActivationVersion(),
                log(value.getApplied()), MetaWireCodec.decodeInstant(value.getObservedAt()),
                MetaWireCodec.decodeInstant(value.getExpiresAt()));
    }

    private static Cursor cursor(WorkerWatchCursor value) {
        return new Cursor(route(value.getRoute()), value.getGeneration(), value.getActivationVersion(),
                log(value.getApplied()), value.hasAfter() ? Optional.of(position(value.getAfter())) : Optional.empty(),
                value.getSealedToken());
    }

    private static WorkerWatchCursor wireCursor(Cursor value) {
        var cursor = WorkerWatchCursor.newBuilder().setRoute(wireRoute(value.route()))
                .setGeneration(value.generation()).setActivationVersion(value.activation())
                .setApplied(wireLog(value.applied())).setSealedToken(value.sealedToken());
        value.after().ifPresent(pos -> cursor.setAfter(WorkerWatchPosition.newBuilder().setSequence(pos.sequence())
                .setProducingLog(wireLog(pos.log()))));
        return cursor.build();
    }

    private static Route route(ReadRoute value) {
        return new Route(value.getClusterIncarnation(), value.getGroupId(), value.getScopeId(),
                value.getOwnerEpoch(), value.getDirectoryRevision(), value.getAuthorityEpoch());
    }
    private static ReadRoute wireRoute(Route value) {
        return ReadRoute.newBuilder().setClusterIncarnation(value.cluster()).setGroupId(value.group())
                .setScopeId(value.scope()).setOwnerEpoch(value.ownerEpoch())
                .setDirectoryRevision(value.directoryRevision())
                .setAuthorityEpoch(value.authorityEpoch()).build();
    }
    private static LogId log(RaftLogId value) {
        return new LogId(value.getTerm(), value.getNodeId(), value.getIndex());
    }
    private static RaftLogId wireLog(LogId value) {
        return RaftLogId.newBuilder().setTerm(value.term()).setNodeId(value.node()).setIndex(value.index()).build();
    }
    private static Position position(WorkerWatchPosition value) {
        return new Position(value.getSequence(), log(value.getProducingLog()));
    }
    private void enter() {
        synchronized (this) {
            if (closed || !busy.compareAndSet(false, true)) {
                throw new IllegalStateException("Registry discovery busy or closed");
            }
        }
    }
    private void requireOpen() {
        if (closed) throw new IllegalStateException("Registry discovery closed");
    }

    private synchronized void attach(AutoCloseable session) {
        requireOpen();
        active = session;
    }
    private synchronized void leave() {
        active = null;
        busy.set(false);
    }

    @Override
    public void close() {
        AutoCloseable cancel;
        synchronized (this) {
            closed = true;
            invalidateSelectedViews();
            cancel = active;
        }
        if (cancel != null) {
            try {
                cancel.close();
            } catch (Exception failure) {
                throw new IllegalStateException("Registry discovery session close failed", failure);
            }
        }
    }
}
