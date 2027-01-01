package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerResponse;
import org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerResponse;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.WorkerPrivatePeerObservation;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.GetWorkerResponse;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.ListWorkersResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationResponse;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WatchWorkersResponse;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerMemberObservation;
import org.pangrova.protocol.meta.v1.WorkerMutationRejected;
import org.pangrova.protocol.meta.v1.WorkerMutationReceipt;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerReadCut;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;

import java.time.Instant;
import java.util.HashSet;
import java.util.Set;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.requireDigest;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.requireFence;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.requireOpaque;

/** Correlates every selected Registry response with its exact original request/cursor. */
final class RegistryReplyCodec {
    static final int MAX_PAGE_MEMBERS = 128;
    static final int MAX_PAGE_BYTES = MetaWireCodec.MAX_CHANNEL_MESSAGE_BYTES;
    static final int MAX_TOKEN_BYTES = 4096;
    private static final ByteString WORKER_SCOPE = ByteString.copyFromUtf8("system/worker-registry/v1");

    private RegistryReplyCodec() {}

    static Instant requireRoute(MetaRoute route, ReadRoute request, AnchorInstant deadline) {
        require(request.equals(MetaWireCodec.encodeRoute(route)) && request.getScopeId().equals(WORKER_SCOPE),
                "Registry request differs from selected directory route");
        return MetaWireCodec.decodeInstant(deadline);
    }

    static void requirePageLimits(int count, int bytes) {
        require(count > 0 && count <= MAX_PAGE_MEMBERS && bytes > 0 && bytes <= MAX_PAGE_BYTES,
                "Registry page outside configured method bound");
    }

    static void requireToken(ByteString token) {
        require(!token.isEmpty() && token.size() <= MAX_TOKEN_BYTES, "invalid Registry continuation");
    }

    static WorkerMutationRequest prepare(WorkerMutationRequest request) {
        MetaWireCodec.requireKnown(request);
        require(request.getIntentSha256().isEmpty(), "already-sealed Worker intent");
        return request.toBuilder().setIntentSha256(WorkerRegistryIntentCodec.intentDigest(request)).build();
    }

    static void mutationRequest(WorkerMutationRequest request) {
        requireDigest(request.getIntentSha256());
        require(request.getIntentSha256().equals(WorkerRegistryIntentCodec.intentDigest(request)),
                "Worker request differs from original canonical intent");
    }

    static WorkerMutationResponse mutation(WorkerMutationRequest request, WorkerMutationResponse response) {
        switch (response.getResultCase()) {
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            case RECEIPT -> {
                WorkerMutationReceipt receipt = response.getReceipt();
                receipt(receipt, request.getOperationId(), request.getIntentSha256());
                require(receipt.getAbsoluteDeadline().equals(request.getAbsoluteDeadline()),
                        "different mutation deadline");
                if (receipt.hasMember()) validateAppliedMutation(request, receipt);
            }
            default -> throw new IllegalArgumentException("missing Worker mutation outcome");
        }
        return response;
    }

    static ResolveWorkerOperationResponse resolve(ResolveWorkerOperationRequest request,
                                                   ResolveWorkerOperationResponse response) {
        switch (response.getResultCase()) {
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            case ABSENT -> {
                var absent = response.getAbsent();
                require(absent.getOperationId().equals(request.getOperationId())
                        && absent.getIntentSha256().equals(request.getIntentSha256()), "different receipt absence key");
                requireCut(absent.getCut(), request.getRoute(), request.getAbsoluteDeadline());
            }
            case RECEIPT -> {
                var receipt = response.getReceipt();
                receipt(receipt, request.getOperationId(), request.getIntentSha256());
                // These original ephemeral outcomes never own a durable receipt.
                require(!receipt.hasNotAdmitted() && (!receipt.hasRejected()
                        || !ephemeralRejection(receipt.getRejected())), "ephemeral result in durable receipt lookup");
            }
            default -> throw new IllegalArgumentException("missing Worker receipt lookup outcome");
        }
        return response;
    }

    private static void receipt(WorkerMutationReceipt r, ByteString operation, ByteString digest) {
        requireOpaque(r.getOperationId());
        requireDigest(r.getIntentSha256());
        require(r.getOperationId().equals(operation) && r.getIntentSha256().equals(digest)
                && r.hasAppliedRevision() && r.getAppliedRevision() != 0 && r.hasAbsoluteDeadline(),
                "different original operation receipt");
        MetaWireCodec.decodeInstant(r.getAbsoluteDeadline());
        switch (r.getOutcomeCase()) {
            case MEMBER -> {
                var member = r.getMember();
                WorkerLease lease = member.getLease();
                requireLease(lease);
                require(lease.getRevision() == r.getAppliedRevision() && member.hasRegisteredAt()
                        && time(member.getRegisteredAt()).isBefore(time(lease.getCommittedExpiresAt())),
                        "receipt lease and applied revision differ");
                requireDigest(member.getRegistrationPayloadSha256());
                WorkerRegistryIntentCodec.qualifiedPool(member.hasQualifiedWorkerPoolId(),
                        member.getQualifiedWorkerPoolId());
            }
            case NOT_ADMITTED -> { }
            case REJECTED -> MetaReasonChecks.workerMutationRejection(r.getRejected(),
                    "unknown Worker rejection");
            default -> throw new IllegalArgumentException("missing receipt outcome");
        }
    }

    private static void validateAppliedMutation(WorkerMutationRequest request, WorkerMutationReceipt receipt) {
        WorkerLease lease = receipt.getMember().getLease();
        WorkerProcessFence actual = lease.getFence();
        require(actual.getIdentity().equals(WorkerRegistryIntentCodec.intentIdentity(request)),
                "receipt identifies a different Worker process");
        WorkerRegistration registration = null;
        switch (request.getActionCase()) {
            case REGISTER -> {
                registration = request.getRegister().getRegistration();
                require(actual.getGeneration() == 1 && actual.getFencingToken() == 1
                        && lease.getLifecycle() == WorkerLifecycle.WORKER_REGISTERED
                        && lease.getRegistrationRevision() == lease.getRevision(), "invalid initial Worker receipt");
            }
            case REFRESH -> {
                registration = request.getRefresh().getRegistration();
                require(actual.equals(request.getRefresh().getExpected())
                        && lease.getLifecycle() != WorkerLifecycle.WORKER_RETIRED, "invalid refresh receipt");
            }
            case REPLACE -> {
                var old = request.getReplace().getExpectedPredecessor();
                registration = request.getReplace().getRegistration();
                require(old.getGeneration() != -1L && old.getFencingToken() != Long.MAX_VALUE
                        && actual.getGeneration() == old.getGeneration() + 1
                        && actual.getFencingToken() == old.getFencingToken() + 1
                        && lease.getLifecycle() == WorkerLifecycle.WORKER_REGISTERED
                        && lease.getRegistrationRevision() == lease.getRevision(), "invalid replacement receipt");
            }
            case RENEW -> require(actual.equals(request.getRenew().getExpected())
                    && lease.getLifecycle() != WorkerLifecycle.WORKER_RETIRED, "different renewed Worker receipt");
            case MARK_READY -> require(actual.equals(request.getMarkReady().getExpected())
                    && lease.getLifecycle() == WorkerLifecycle.WORKER_READY
                    && lease.getRegistrationRevision() == request.getMarkReady().getRegistrationRevision()
                    && lease.getRegistrationRecordSha256().equals(request.getMarkReady().getRegistrationRecordSha256()),
                    "different ready receipt");
            case BEGIN_DRAIN -> require(actual.equals(request.getBeginDrain().getExpected())
                    && lease.getLifecycle() == WorkerLifecycle.WORKER_DRAINING, "different drain receipt");
            case UNREGISTER -> require(actual.equals(request.getUnregister().getExpected())
                    && lease.getLifecycle() == WorkerLifecycle.WORKER_RETIRED, "different retirement receipt");
            default -> throw new IllegalArgumentException("missing original mutation action");
        }
        var pool = WorkerRegistryIntentCodec.qualifiedPool(receipt.getMember().hasQualifiedWorkerPoolId(),
                receipt.getMember().getQualifiedWorkerPoolId());
        if (registration != null) {
            var payload = WorkerRegistryIntentCodec.registrationPayload(registration);
            var full = WorkerRegistryIntentCodec.staticRecord(actual, lease.getRegistrationRevision(),
                    receipt.getMember().getRegisteredAt(), registration, pool);
            require(WorkerRegistryIntentCodec.sha256(payload).equals(receipt.getMember().getRegistrationPayloadSha256())
                    && WorkerRegistryIntentCodec.sha256(full).equals(lease.getRegistrationRecordSha256()),
                    "receipt static identity does not match original registration");
        }
    }

    static VerifyWorkerTelemetryPeerResponse telemetryPeer(VerifyWorkerTelemetryPeerRequest request,
            VerifyWorkerTelemetryPeerResponse response) {
        if (response.hasUnavailable()) {
            unavailable(response.getUnavailable());
            return response;
        }
        require(response.hasGrant(), "missing exact Worker telemetry peer observation");
        var grant = response.getGrant();
        require(grant.hasCut() && grant.hasLease() && grant.hasRootAuthorityEpoch()
                && grant.getRootAuthorityEpoch() != 0 && grant.hasRootApplied()
                && grant.hasRootEnrollmentRevision() && grant.getRootEnrollmentRevision() != 0
                && grant.getOriginalLeafSha256().equals(request.getOriginalLeafSha256()),
                "incomplete or foreign Worker telemetry peer observation");
        MetaWireCodec.requireLog(grant.getRootApplied());
        require(Long.compareUnsigned(grant.getRootEnrollmentRevision(), grant.getRootApplied().getIndex()) <= 0,
                "Worker enrollment exceeds current root read");
        requireCut(grant.getCut(), request.getRoute(), request.getAbsoluteDeadline());
        var lease = grant.getLease();
        requireLease(lease);
        require(lease.getFence().getIdentity().equals(request.getExpected())
                && lease.getLifecycle() == WorkerLifecycle.WORKER_READY
                && Long.compareUnsigned(lease.getRevision(), grant.getCut().getApplied().getIndex()) <= 0,
                "Worker telemetry peer is not the exact current Ready process");
        requireLiveTelemetryPeer(response);
        return response;
    }

    static void requireLiveTelemetryPeer(VerifyWorkerTelemetryPeerResponse response) {
        if (response.hasGrant()) {
            var grant = response.getGrant();
            requireLiveCut(grant.getCut());
            require(Instant.now().isBefore(time(grant.getLease().getCommittedExpiresAt()))
                    && time(grant.getCut().getObservedAt()).isBefore(time(grant.getLease().getCommittedExpiresAt())),
                    "Worker telemetry peer hard lease is not live");
        }
    }

    static VerifyWorkerPrivatePeerResponse privatePeer(CoordinatorProcessFence expectedCoordinator,
            VerifyWorkerPrivatePeerRequest request, VerifyWorkerPrivatePeerResponse response) {
        if (response.hasUnavailable()) {
            unavailable(response.getUnavailable());
            return response;
        }
        require(response.hasObservation(), "missing exact current private Worker peer");
        var member = response.getObservation();
        var purpose = switch (member.getPurpose()) {
            case WORKER_PRIVATE_PEER_PURPOSE_EXISTING_FILE_CUSTODY,
                    WORKER_PRIVATE_PEER_PURPOSE_EXISTING_NATIVE_STAGE -> member.getPurpose();
            case WORKER_PRIVATE_PEER_PURPOSE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("invalid private Worker peer purpose");
        };
        require(member.hasCut() && member.hasLease() && member.hasCoordinator()
                && member.hasRootAuthorityEpoch() && member.getRootAuthorityEpoch() != 0
                && member.hasRootApplied() && member.hasRootEnrollmentRevision()
                && member.getRootEnrollmentRevision() != 0
                && CoordinatorMembershipIntentCodec.digestEquals(
                        member.getOriginalLeafSha256(), request.getOriginalLeafSha256())
                && member.getCoordinator().equals(expectedCoordinator)
                && purpose == request.getPurpose(),
                "foreign private Worker peer purpose, certificate or Coordinator");
        MetaWireCodec.requireLog(member.getRootApplied());
        require(member.getRootApplied().getIndex() != 0
                && Long.compareUnsigned(member.getRootEnrollmentRevision(), member.getRootApplied().getIndex()) <= 0,
                "private Worker enrollment exceeds exact root read");
        CoordinatorMembershipIntentCodec.nonzeroDigest(member.getCapabilityInventorySha256());
        requireCut(member.getCut(), request.getRoute(), request.getAbsoluteDeadline());
        var lease = member.getLease();
        requireLease(lease);
        require((!request.hasExpected() || lease.getFence().getIdentity().equals(request.getExpected()))
                && lease.getLifecycle() == WorkerLifecycle.WORKER_READY
                && Long.compareUnsigned(lease.getRevision(), member.getCut().getApplied().getIndex()) <= 0,
                "private Worker peer is not the exact current Ready process");
        requireLivePrivatePeer(member);
        return response;
    }

    static void requireLivePrivatePeer(WorkerPrivatePeerObservation member) {
        requireLiveCut(member.getCut());
        Instant expiry = time(member.getLease().getCommittedExpiresAt());
        require(Instant.now().isBefore(expiry) && time(member.getCut().getObservedAt()).isBefore(expiry)
                && !time(member.getCut().getExpiresAt()).isAfter(expiry),
                "private Worker peer hard lease is not live");
    }

    static ReportWorkerSoftTelemetryResponse reportSoftTelemetry(ReportWorkerSoftTelemetryRequest request,
            ReportWorkerSoftTelemetryResponse response) {
        if (response.hasUnavailable()) {
            unavailable(response.getUnavailable());
            return response;
        }
        require(response.hasAccepted(), "missing Worker soft telemetry acceptance");
        return response;
    }

    static ReadWorkerSoftTelemetryResponse readSoftTelemetry(ReadWorkerSoftTelemetryRequest request,
            ReadWorkerSoftTelemetryResponse response) {
        if (response.hasUnavailable()) {
            unavailable(response.getUnavailable());
            return response;
        }
        if (response.hasAbsent()) {
            var absent = response.getAbsent();
            require(absent.hasCut() && absent.getWorkerId().equals(request.getWorkerId()),
                    "different Worker soft telemetry absence");
            requireCut(absent.getCut(), request.getRoute(), request.getAbsoluteDeadline());
            return response;
        }
        require(response.hasObservation(), "missing Worker soft telemetry observation");
        var observation = response.getObservation();
        require(observation.hasCut() && observation.hasLease() && observation.hasSample()
                && observation.getWorkerId().equals(request.getWorkerId()),
                "incomplete or foreign Worker soft telemetry observation");
        requireCut(observation.getCut(), request.getRoute(), request.getAbsoluteDeadline());
        var lease = observation.getLease();
        requireLease(lease);
        Instant expiry = time(lease.getCommittedExpiresAt());
        require(lease.getLifecycle() == WorkerLifecycle.WORKER_READY
                && lease.getFence().getIdentity().getWorkerId().equals(request.getWorkerId())
                && Long.compareUnsigned(lease.getRevision(), observation.getCut().getApplied().getIndex()) <= 0
                && Instant.now().isBefore(expiry)
                && time(observation.getCut().getObservedAt()).isBefore(expiry),
                "Worker soft telemetry lease is not current live Ready");
        WorkerSoftTelemetryCodec.requireSample(observation.getSample());
        return response;
    }

    static GetWorkerResponse point(GetWorkerRequest request, GetWorkerResponse response) {
        if (response.hasUnavailable()) {
            unavailable(response.getUnavailable());
            return response;
        }
        require(response.hasObservation(), "missing Worker observation");
        var observation = response.getObservation();
        WorkerReadCut cut = observation.getCut();
        requireCut(cut, request.getRoute(), request.getAbsoluteDeadline());
        require(observation.getWorkerId().equals(request.getWorkerId()), "different logical Worker observation");
        if (request.hasMinimumApplied()) {
            require(MetaWireCodec.covers(request.getMinimumApplied(), cut.getApplied()), "stale point cut");
        }
        switch (observation.getValueCase()) {
            case ABSENT -> { }
            case FENCED -> require(request.hasExpected() && observation.getFenced().hasExpected()
                    && observation.getFenced().getExpected().equals(request.getExpected()),
                    "different fenced identity");
            case MEMBER -> {
                var member = observation.getMember();
                requireMember(member, cut);
                require(member.getRegistration().getIdentity().getWorkerId().equals(request.getWorkerId()),
                        "different Worker member identity");
                if (request.hasExpected()) {
                    require(member.getLease().getFence().equals(request.getExpected())
                            && member.getLease().getLifecycle() != WorkerLifecycle.WORKER_RETIRED
                            && time(member.getLease().getCommittedExpiresAt()).isAfter(time(cut.getObservedAt())),
                            "expected Worker is fenced or expired");
                }
            }
            default -> throw new IllegalArgumentException("missing Worker point result");
        }
        return response;
    }

    static ListWorkersResponse list(ListWorkersRequest request, ListWorkersResponse response) {
        if (response.hasUnavailable()) unavailable(response.getUnavailable());
        else if (response.hasPage()) {
            var page = response.getPage();
            var cut = page.getCut();
            requireCut(cut, request.getRoute(), request.getAbsoluteDeadline());
            if (request.hasMinimumApplied()) {
                require(MetaWireCodec.covers(request.getMinimumApplied(), cut.getApplied()), "stale List cut");
            }
            require(page.getMembersCount() <= request.getMaxMembers(), "List page exceeds requested member count");
            Set<String> ids = new HashSet<>();
            for (var member : page.getMembersList()) {
                requireMember(member, cut);
                require(ids.add(member.getRegistration().getIdentity().getWorkerId()), "duplicate Worker in List page");
            }
            switch (page.getContinuationCase()) {
                case NEXT_PAGE_TOKEN -> {
                    requireToken(page.getNextPageToken());
                    require(page.getMembersCount() > 0, "List page made no progress");
                }
                case COMPLETE_WATCH_CURSOR -> {
                    WorkerWatchCursor cursor = page.getCompleteWatchCursor();
                    requireCursor(cursor, cut);
                    require(cursor.getApplied().equals(cut.getApplied()), "complete List cursor differs from cut");
                }
                default -> throw new IllegalArgumentException("missing List continuation");
            }
        } else require(response.hasResyncRequired(), "missing Worker List result");
        return response;
    }

    static WatchWorkersResponse watch(WatchWorkersRequest request, WorkerWatchCursor previous,
                                       WatchWorkersResponse response, WorkerReadCut previousCut) {
        if (response.hasUnavailable()) unavailable(response.getUnavailable());
        else if (response.hasPage()) {
            var page = response.getPage();
            var cut = page.getCut();
            requireCut(cut, request.getRoute(), request.getAbsoluteDeadline());
            requireCursor(previous, cut);
            requireCursor(page.getNext(), cut);
            require(MetaWireCodec.covers(previous.getApplied(), cut.getApplied()) && page.hasHasMore()
                    && page.getEventsCount() <= request.getMaxEvents(), "invalid Watch selected progress");
            if (previousCut != null) {
                require(MetaWireCodec.covers(previousCut.getApplied(), cut.getApplied())
                        && !time(cut.getObservedAt()).isBefore(time(previousCut.getObservedAt())),
                        "regressing Watch cut");
            }
            var after = previous.hasAfter() ? previous.getAfter() : null;
            var processed = previous.getApplied();
            for (var event : page.getEventsList()) {
                var position = event.getPosition();
                requirePosition(position);
                long sequence = after == null ? 0 : after.getSequence();
                require(sequence != -1L && position.getSequence() == sequence + 1
                        && MetaWireCodec.later(processed, position.getProducingLog())
                        && MetaWireCodec.covers(position.getProducingLog(), cut.getApplied())
                        && event.hasRegistrationChanged() && event.hasTransportFenced(),
                        "Watch event gap or invalid producing log");
                requireLease(event.getLease());
                if (event.getTransportFenced()) {
                    require(!event.getRegistrationChanged()
                            && Long.compareUnsigned(event.getLease().getRevision(),
                            position.getProducingLog().getIndex()) < 0, "invalid exact transport fence position");
                } else {
                    require(event.getLease().getRevision() == position.getProducingLog().getIndex()
                            && event.getRegistrationChanged() == (event.getLease().getRegistrationRevision()
                            == event.getLease().getRevision()), "Watch exact lease revision differs");
                }
                after = position;
                processed = position.getProducingLog();
            }
            var next = page.getNext();
            require((after == null ? !next.hasAfter() : next.hasAfter() && next.getAfter().equals(after))
                    && (!page.getHasMore() || page.getEventsCount() > 0)
                    && next.getApplied().equals(page.getHasMore() ? processed : cut.getApplied()),
                    "Watch cursor skips unapplied events");
        } else require(response.hasResyncRequired(), "missing Worker Watch result");
        return response;
    }

    private static void requireLease(WorkerLease l) {
        require(l.hasFence() && l.hasRevision() && l.getRevision() != 0 && l.hasRegistrationRevision()
                && l.getRegistrationRevision() != 0
                && Long.compareUnsigned(l.getRegistrationRevision(), l.getRevision()) <= 0
                && l.hasCommittedExpiresAt() && validLifecycle(l.getLifecycle()),
                "invalid original Worker lease");
        requireFence(l.getFence());
        requireDigest(l.getRegistrationRecordSha256());
        require(time(l.getCommittedExpiresAt()).getNano() % 1000 == 0, "noncanonical committed lease instant");
    }

    static ByteString requireMember(WorkerMemberObservation m, WorkerReadCut cut) {
        require(m.hasLease() && m.hasRegistration() && m.hasRegisteredAt() && m.hasTransportFenced(),
                "incomplete Worker member pair");
        WorkerLease l = m.getLease();
        requireLease(l);
        require(Long.compareUnsigned(l.getRevision(), cut.getApplied().getIndex()) <= 0
                && !time(m.getRegisteredAt()).isAfter(time(cut.getObservedAt()))
                && time(m.getRegisteredAt()).isBefore(time(l.getCommittedExpiresAt())), "invalid member time or cut");
        var bytes = WorkerRegistryIntentCodec.staticRecord(l.getFence(), l.getRegistrationRevision(),
                m.getRegisteredAt(), m.getRegistration(), WorkerRegistryIntentCodec.qualifiedPool(
                        m.hasQualifiedWorkerPoolId(), m.getQualifiedWorkerPoolId()));
        require(WorkerRegistryIntentCodec.sha256(bytes).equals(l.getRegistrationRecordSha256()),
                "exact Worker static record digest differs");
        return bytes;
    }

    static void requireCut(WorkerReadCut cut, ReadRoute route, AnchorInstant deadline) {
        require(cut.hasRoute() && cut.getRoute().equals(route) && cut.hasGeneration() && cut.getGeneration() != 0
                && cut.hasActivationVersion() && cut.getActivationVersion() != 0 && cut.hasApplied()
                && cut.hasObservedAt() && cut.hasExpiresAt(), "invalid exact Registry cut");
        MetaWireCodec.requireLog(cut.getApplied());
        require(time(cut.getObservedAt()).isBefore(time(cut.getExpiresAt()))
                && !time(cut.getExpiresAt()).isAfter(time(deadline)), "Registry cut outside original deadline");
        requireLiveCut(cut);
    }

    static void requireLiveCut(WorkerReadCut cut) {
        Instant now = Instant.now();
        require(!now.isBefore(time(cut.getObservedAt())) && now.isBefore(time(cut.getExpiresAt())),
                "Registry cut is not currently live");
    }

    static void requireCursor(WorkerWatchCursor c, WorkerReadCut cut) {
        require(c.hasRoute() && c.getRoute().equals(cut.getRoute()) && c.hasGeneration()
                && c.getGeneration() == cut.getGeneration() && c.hasActivationVersion()
                && c.getActivationVersion() == cut.getActivationVersion() && c.hasApplied()
                && MetaWireCodec.covers(c.getApplied(), cut.getApplied()), "Watch cursor belongs to another cut");
        requireToken(c.getSealedToken());
        if (c.hasAfter()) {
            requirePosition(c.getAfter());
            require(MetaWireCodec.covers(c.getAfter().getProducingLog(), c.getApplied()),
                    "Watch position beyond applied cut");
        }
    }

    static void requirePosition(WorkerWatchPosition position) {
        require(position.hasSequence() && position.getSequence() != 0 && position.hasProducingLog(),
                "missing Watch position");
        MetaWireCodec.requireLog(position.getProducingLog());
        require(position.getProducingLog().getIndex() != 0, "invalid Watch event index");
    }

    private static boolean ephemeralRejection(WorkerMutationRejected rejected) {
        return switch (rejected.getReason()) {
            case STALE_ROUTE, CONFLICT -> true;
            case REASON_UNSPECIFIED, FENCED, ABSENT, CAPACITY, QUALIFICATION_MISMATCH, INVALID_TRANSITION,
                    UNRECOGNIZED -> false;
        };
    }

    private static boolean validLifecycle(WorkerLifecycle lifecycle) {
        return switch (lifecycle) {
            case WORKER_REGISTERED, WORKER_READY, WORKER_DRAINING, WORKER_RETIRED -> true;
            case WORKER_LIFECYCLE_UNSPECIFIED, UNRECOGNIZED -> false;
        };
    }

    private static Instant time(AnchorInstant time) { return MetaWireCodec.decodeInstant(time); }
    private static void unavailable(WorkerUnavailable u) {
        MetaReasonChecks.workerUnavailable(u, "unknown Worker unavailable reason");
    }
}
