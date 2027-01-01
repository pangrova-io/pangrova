package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.protocol.meta.v1.CoordinatorEndpointSelection;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEndpoint;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationResponse;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentResponse;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipRequest;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipResponse;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;

import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.Consumer;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** The original local Coordinator process's self membership over the sole selected MetaClient channel. */
@Internal
public final class CoordinatorMembershipClient {
    private static final ByteString SCOPE = ByteString.copyFromUtf8("system/coordinator-registry/v1");
    static final Duration HARD_OPERATION_BUDGET = Duration.ofSeconds(10);
    private static final int MAX_FRAME = 32 * 1024;
    private static final MethodDescriptor<ReadCoordinatorEnrollmentRequest, ReadCoordinatorEnrollmentResponse> READ =
            MetaWireCodec.boundedResponse(CoordinatorMembershipServiceGrpc.getReadCoordinatorEnrollmentMethod(),
                    ReadCoordinatorEnrollmentResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<CoordinatorMembershipMutationRequest, CoordinatorMembershipMutationResponse>
            MUTATE = MetaWireCodec.boundedResponse(
                    CoordinatorMembershipServiceGrpc.getMutateCoordinatorMembershipMethod(),
                    CoordinatorMembershipMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ResolveCoordinatorMembershipRequest, ResolveCoordinatorMembershipResponse>
            RESOLVE = MetaWireCodec.boundedResponse(
                    CoordinatorMembershipServiceGrpc.getResolveCoordinatorMembershipMethod(),
                    ResolveCoordinatorMembershipResponse.parser(), MAX_FRAME);

    private final Channel channel;
    private final MetaRoute route;
    private final CoordinatorProcessIdentity identity;
    private final ByteString localTlsLeafSha256;

    CoordinatorMembershipClient(Channel channel, MetaRoute route, CoordinatorProcessIdentity identity,
            ByteString localTlsLeafSha256) {
        this.channel = Objects.requireNonNull(channel);
        this.route = Objects.requireNonNull(route);
        this.identity = Objects.requireNonNull(identity);
        this.localTlsLeafSha256 = Objects.requireNonNull(localTlsLeafSha256);
        CoordinatorMembershipIntentCodec.requireIdentity(identity);
        CoordinatorMembershipIntentCodec.nonzeroDigest(localTlsLeafSha256);
        require(MetaWireCodec.encodeRoute(route).getScopeId().equals(SCOPE),
                "not the Coordinator registry selected route");
    }

    boolean sharesSelectedExecutionOwner(ExecutionOwnerClient owner, CoordinatorProcessFence expected) {
        return owner.sharesSelectedCoordinator(channel, route, expected);
    }

    /** Reopen the current exact self-enrollment on this selected TLS channel. */
    public ReadCoordinatorEnrollmentResponse readEnrollment(Instant deadline) {
        return readEnrollment(deadline, MetaCallDeadline.start(deadline, HARD_OPERATION_BUDGET));
    }

    ReadCoordinatorEnrollmentResponse readEnrollment(Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var request = ReadCoordinatorEnrollmentRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        return unary(READ, request, workflow, () -> {}, response -> {
            switch (response.getResultCase()) {
                case ENROLLMENT -> requireEnrollment(response.getEnrollment(), deadline);
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("missing Coordinator enrollment result");
            }
        });
    }

    /** Observed endpoint only. The control election independently determines its leadership. */
    public record ReadyEndpoint(QueryOwnerEndpoint owner, long lastHeartbeatMs, long registeredAtMs,
            long lastProcessedInvalidationId, Instant expiresAt,
            String certificateSha256, long enrollmentRevision) {}

    /** Selects one exact Ready process under the current caller's authenticated Ready fence. */
    public ReadyEndpoint readEndpoint(CoordinatorProcessFence requester, ExecutionProcess target, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        CoordinatorMembershipIntentCodec.requireFence(requester);
        require(requester.getIdentity().equals(identity), "foreign Coordinator endpoint requester");
        var member = CoordinatorProcessIdentity.newBuilder().setCoordinatorId(target.ownerId())
                .setIncarnation(target.incarnation()).build();
        CoordinatorMembershipIntentCodec.requireIdentity(member);
        var selection = CoordinatorEndpointSelection.newBuilder().setRequester(requester).setTarget(member);
        var request = ReadCoordinatorEnrollmentRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setEndpoint(selection).build();
        var reply = unary(READ, request, workflow, () -> {}, response -> {
            if (response.hasUnavailable()) {
                requireUnavailable(response.getUnavailable());
                return;
            }
            require(response.hasEndpoint(), "missing exact Coordinator endpoint");
            requireEndpoint(request, response.getEndpoint());
        });
        if (reply.hasUnavailable()) {
            throw io.grpc.Status.UNAVAILABLE.withDescription("Coordinator endpoint not confirmed").asRuntimeException();
        }
        var value = reply.getEndpoint();
        var expiry = MetaWireCodec.decodeInstant(value.getCut().getExpiresAt());
        workflow.limit(expiry);
        return new ReadyEndpoint(new QueryOwnerEndpoint(target.ownerId(), target.incarnation(), value.getHost(),
                value.getHttpPort()), value.getLastHeartbeatMs(), value.getRegisteredAtMs(),
                value.getLastProcessedInvalidationId(), expiry,
                HexFormat.of().formatHex(value.getTargetCertificateSha256().toByteArray()),
                value.getTargetEnrollmentRevision());
    }

    private static void requireEndpoint(ReadCoordinatorEnrollmentRequest request, CurrentCoordinatorEndpoint value) {
        var selected = request.getEndpoint();
        var cut = value.getCut();
        RegistryReplyCodec.requireCut(cut, request.getRoute(), request.getAbsoluteDeadline());
        requireCurrentLog(cut.getApplied());
        CoordinatorMembershipIntentCodec.requireFence(value.getTarget());
        require(value.getRequester().equals(selected.getRequester())
                && value.getTarget().getIdentity().equals(selected.getTarget())
                && (!selected.getRequester().getIdentity().equals(selected.getTarget())
                    || value.getTarget().equals(selected.getRequester()))
                && Long.compareUnsigned(cut.getApplied().getIndex(), cut.getRoute().getDirectoryRevision()) >= 0,
                "foreign Coordinator endpoint observation");
        require(value.getTargetCertificateSha256().size() == 32 && value.hasTargetEnrollmentRevision()
                && value.getTargetEnrollmentRevision() != 0
                && Long.compareUnsigned(cut.getApplied().getIndex(), value.getTargetEnrollmentRevision()) >= 0,
                "invalid Coordinator endpoint enrollment");
        require(value.hasLastHeartbeatMs() && value.hasRegisteredAtMs() && value.hasLastProcessedInvalidationId()
                && value.getLastProcessedInvalidationId() >= -1
                && value.getLastHeartbeatMs() >= value.getRegisteredAtMs()
                && value.getLastHeartbeatMs() <= MetaWireCodec.decodeInstant(cut.getObservedAt()).toEpochMilli()
                && value.hasHttpPort()
                && !value.getHost().isBlank() && value.getHost().length() <= 256,
                "invalid Coordinator endpoint registration");
        var identity = selected.getTarget();
        var origin = new QueryOwnerEndpoint(identity.getCoordinatorId(), identity.getIncarnation(),
                value.getHost(), value.getHttpPort()).origin("http");
        require(origin.getHost() != null && origin.getPort() == value.getHttpPort()
                && origin.getRawUserInfo() == null && origin.getRawPath().isEmpty()
                && origin.getRawQuery() == null && origin.getRawFragment() == null,
                "invalid Coordinator endpoint host");
    }

    /** Freeze one original request after self enrollment was independently reopened over this TLS channel. */
    public CoordinatorMembershipMutationRequest prepare(CoordinatorMembershipMutationRequest action,
            CurrentCoordinatorEnrollment enrollment, Instant originalDeadline) {
        requireEnrollment(enrollment, originalDeadline);
        require(action.getOperationId().size() > 0 && action.getIntentSha256().isEmpty()
                && action.getOriginalCertificateSha256().isEmpty() && !action.hasOriginalEnrollmentRevision()
                && !action.hasRoute() && !action.hasAbsoluteDeadline(),
                "cannot replace an original Coordinator intent");
        var draft = action.toBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(originalDeadline))
                .setOriginalCertificateSha256(localTlsLeafSha256)
                .setOriginalEnrollmentRevision(enrollment.getEnrollmentRevision());
        require(enrollment.getRootApplied().getIndex() != -1L, "Coordinator enrollment log exhausted");
        if (action.hasRegister()) {
            require(!action.getRegister().hasExpected(), "Coordinator predecessor must come from enrollment");
            if (enrollment.hasMemberFence()) {
                draft.getRegisterBuilder().setExpected(enrollment.getMemberFence());
            }
        } else {
            var expected = switch (action.getActionCase()) {
                case RENEW -> action.getRenew().getExpected();
                case BEGIN_DRAIN -> action.getBeginDrain().getExpected();
                case RETIRE -> action.getRetire().getExpected();
                case MARK_READY -> action.getMarkReady().getExpected();
                case COMMIT_INVALIDATION -> action.getCommitInvalidation().getExpected();
                default -> throw new IllegalArgumentException("missing Coordinator membership action");
            };
            require(enrollment.hasMemberFence() && enrollment.getMemberFence().equals(expected),
                    "different selected Coordinator member");
        }
        var frozen = draft.setIntentSha256(CoordinatorMembershipIntentCodec.intentSha256(draft.build())).build();
        requireOriginal(frozen);
        return frozen;
    }

    /** No automatic retry. Any missing ACK goes only through exact original status. */
    public CoordinatorMembershipMutationResponse mutate(CoordinatorMembershipMutationRequest original) {
        requireOriginal(original);
        Instant deadline = MetaWireCodec.decodeInstant(original.getAbsoluteDeadline());
        return sendMutation(original, MetaCallDeadline.start(deadline, HARD_OPERATION_BUDGET), () -> {});
    }

    CoordinatorMembershipMutationResponse mutate(CoordinatorMembershipMutationRequest original,
            MetaCallDeadline workflow, Runnable onDispatch) {
        requireOriginal(original);
        workflow.limit(MetaWireCodec.decodeInstant(original.getAbsoluteDeadline()));
        return sendMutation(original, workflow, onDispatch);
    }

    private CoordinatorMembershipMutationResponse sendMutation(CoordinatorMembershipMutationRequest original,
            MetaCallDeadline workflow, Runnable onDispatch) {
        return unary(MUTATE, original, workflow, onDispatch, response -> {
            switch (response.getResultCase()) {
                case RECEIPT -> requireReceipt(original, response.getReceipt());
                case REJECTED -> MetaReasonChecks.coordinatorMembershipRejection(response.getRejected(),
                        original, "unknown Coordinator rejection");
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("missing Coordinator mutation result");
            }
        });
    }

    /** Historical original request remains byte-exact; a fresh status deadline never authorizes a new mutation. */
    public ResolveCoordinatorMembershipResponse resolve(CoordinatorMembershipMutationRequest original,
            Instant statusDeadline) {
        requireOriginal(original);
        var request = ResolveCoordinatorMembershipRequest.newBuilder().setOriginal(original)
                .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build();
        var workflow = MetaCallDeadline.start(statusDeadline, HARD_OPERATION_BUDGET);
        return unary(RESOLVE, request, workflow, () -> {}, response -> {
            switch (response.getResultCase()) {
                case RECEIPT -> requireReceipt(original, response.getReceipt());
                case MISSING -> {
                    var missing = response.getMissing();
                    require(missing.getOperationId().equals(original.getOperationId())
                            && CoordinatorMembershipIntentCodec.digestEquals(missing.getIntentSha256(),
                            original.getIntentSha256()), "different Coordinator operation status");
                    requireCurrentLog(missing.getApplied());
                    requireObserved(missing.getObservedAt(), statusDeadline);
                }
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("missing Coordinator status result");
            }
        });
    }

    /** Fixed complete current catalog baseline for this exact enrolled process. */
    public VerifiedCoordinatorCatalogBaseline readCatalogBaseline(CoordinatorMembershipReceipt member,
            CoordinatorCatalogBaselineClient.Limits limits, Instant deadline) {
        require(member.getFence().getIdentity().equals(identity), "Foreign Coordinator baseline process");
        return new CoordinatorCatalogBaselineClient(channel, route).read(member, limits, deadline);
    }

    public VerifiedCoordinatorCatalogInvalidation readCatalogInvalidation(CoordinatorMembershipReceipt member,
            java.util.Optional<org.pangrova.protocol.meta.v1.WorkerWatchPosition> previous, int maximumBytes,
            Instant deadline) {
        require(member.getFence().getIdentity().equals(identity), "Foreign Coordinator invalidation process");
        return new CoordinatorCatalogInvalidationClient(channel, route).read(member, previous, maximumBytes, deadline);
    }

    VerifiedCoordinatorCatalogConfigPolicy readCatalogConfigPolicy(
            CoordinatorMembershipReceipt member, org.pangrova.protocol.meta.v1.WorkerReadCut selected,
            MetaCallDeadline workflow) {
        require(member.getFence().getIdentity().equals(identity), "Foreign Coordinator catalog policy process");
        return new CoordinatorCatalogConfigPolicyClient(channel, route).read(member, selected, workflow);
    }

    private void requireEnrollment(CurrentCoordinatorEnrollment enrollment, Instant deadline) {
        require(enrollment.hasRoute() && enrollment.getRoute().equals(MetaWireCodec.encodeRoute(route))
                && enrollment.hasIdentity() && enrollment.getIdentity().equals(identity)
                && enrollment.hasEnrollmentRevision() && enrollment.getEnrollmentRevision() != 0
                && CoordinatorMembershipIntentCodec.digestEquals(enrollment.getCertificateSha256(), localTlsLeafSha256),
                "different local enrolled Coordinator process");
        require(enrollment.hasMemberAbsent() || enrollment.hasMemberFence(), "missing Coordinator member result");
        if (enrollment.hasMemberFence()) {
            var fence = enrollment.getMemberFence();
            CoordinatorMembershipIntentCodec.requireFence(fence);
            require(identity.getCoordinatorId().equals(fence.getIdentity().getCoordinatorId()),
                    "foreign Coordinator member");
        }
        requireCurrentLog(enrollment.getRootApplied());
        require(Long.compareUnsigned(enrollment.getRootApplied().getIndex(), enrollment.getEnrollmentRevision()) >= 0,
                "enrollment revision exceeds exact root applied log");
        requireObserved(enrollment.getObservedAt(), deadline);
    }

    private void requirePredecessor(CoordinatorProcessFence prior) {
        require(!identity.equals(prior.getIdentity()) && prior.getGeneration() != -1L
                && prior.getToken() < Long.MAX_VALUE, "Coordinator registration requires a new process and fence");
    }

    private void requireOriginal(CoordinatorMembershipMutationRequest original) {
        if (original.hasRegister() && original.getRegister().hasExpected()) {
            requirePredecessor(original.getRegister().getExpected());
        }
        require(original.hasRoute() && original.getRoute().equals(MetaWireCodec.encodeRoute(route))
                && original.hasAbsoluteDeadline()
                && CoordinatorMembershipIntentCodec.actor(original).equals(identity)
                && CoordinatorMembershipIntentCodec.digestEquals(original.getOriginalCertificateSha256(),
                        localTlsLeafSha256)
                && CoordinatorMembershipIntentCodec.digestEquals(original.getIntentSha256(),
                        CoordinatorMembershipIntentCodec.intentSha256(original)),
                "foreign or changed Coordinator intent");
    }

    private void requireReceipt(CoordinatorMembershipMutationRequest original, CoordinatorMembershipReceipt receipt) {
        require(receipt.getOperationId().equals(original.getOperationId())
                && CoordinatorMembershipIntentCodec.digestEquals(receipt.getIntentSha256(), original.getIntentSha256())
                && receipt.hasOriginalDeadline() && receipt.getOriginalDeadline().equals(original.getAbsoluteDeadline())
                && receipt.hasAppliedRevision() && receipt.getAppliedRevision() != 0
                && receipt.hasRegistrationRevision() && receipt.getRegistrationRevision() != 0
                && Long.compareUnsigned(receipt.getRegistrationRevision(), receipt.getAppliedRevision()) <= 0
                && receipt.hasMemberVersion() && receipt.getMemberVersion() > 0
                && receipt.hasFence() && receipt.getFence().getIdentity().equals(identity)
                && receipt.hasExpiresAt(), "different immutable Coordinator receipt");
        CoordinatorMembershipIntentCodec.requireFence(receipt.getFence());
        CoordinatorMembershipIntentCodec.nonzeroDigest(receipt.getRegistrationSha256());
        var expiry = MetaWireCodec.decodeInstant(receipt.getExpiresAt());
        require(expiry.getNano() % 1_000 == 0, "noncanonical Coordinator lease expiry");
        switch (original.getActionCase()) {
            case REGISTER -> requireRegisteredReceipt(original, receipt);
            case RENEW -> {
                require(receipt.getFence().equals(original.getRenew().getExpected())
                                && isLiveState(receipt.getLifecycle()),
                        "different Coordinator renewal fence or lifecycle");
            }
            case BEGIN_DRAIN -> require(receipt.getFence().equals(original.getBeginDrain().getExpected())
                    && receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING,
                    "different Coordinator drain receipt");
            case RETIRE -> require(receipt.getFence().equals(original.getRetire().getExpected())
                    && receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED,
                    "different Coordinator retirement receipt");
            case MARK_READY -> requireCatalogReceipt(original.getMarkReady().getExpected(),
                    original.getMarkReady().getBaseline().getRegistrationRevision(),
                    original.getMarkReady().getBaseline().getRegistrationSha256(), receipt);
            case COMMIT_INVALIDATION -> requireCatalogReceipt(original.getCommitInvalidation().getExpected(),
                    original.getCommitInvalidation().getProgress().getRegistrationRevision(),
                    original.getCommitInvalidation().getProgress().getRegistrationSha256(), receipt);
            default -> throw new IllegalArgumentException("missing Coordinator original action");
        }
    }

    private static void requireCatalogReceipt(CoordinatorProcessFence expected,
            long registrationRevision, ByteString registrationSha256,
            CoordinatorMembershipReceipt receipt) {
        require(receipt.getFence().equals(expected)
                && receipt.getRegistrationRevision() == registrationRevision
                && CoordinatorMembershipIntentCodec.digestEquals(receipt.getRegistrationSha256(),
                        registrationSha256)
                && receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY,
                "Different Coordinator ready or invalidation receipt");
    }

    private static void requireRegisteredReceipt(CoordinatorMembershipMutationRequest original,
            CoordinatorMembershipReceipt receipt) {
        var register = original.getRegister();
        require(CoordinatorMembershipIntentCodec.digestEquals(receipt.getRegistrationSha256(),
                CoordinatorMembershipIntentCodec.registrationSha256(register.getRegistration())),
                "different Coordinator immutable registration");
        require(receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                && receipt.getRegistrationRevision() == receipt.getAppliedRevision()
                && Long.compareUnsigned(receipt.getAppliedRevision(), original.getOriginalEnrollmentRevision()) > 0,
                "Coordinator registration must commit after enrollment");
        if (!register.hasExpected()) {
            require(receipt.getFence().getGeneration() == 1 && receipt.getFence().getToken() == 1
                    && receipt.getMemberVersion() == 1, "initial Coordinator not Registered");
        } else {
            CoordinatorProcessFence prior = register.getExpected();
            // The predecessor's member version also reflects renewals. Its exact
            // successor is checked by the state machine against the persisted row.
            require(receipt.getFence().getGeneration() == prior.getGeneration() + 1
                    && receipt.getFence().getToken() == prior.getToken() + 1
                    && receipt.getMemberVersion() > 1
                    && Long.compareUnsigned(receipt.getMemberVersion(), receipt.getAppliedRevision()) <= 0,
                    "Coordinator replacement did not advance exact predecessor");
        }
    }

    private static boolean isLiveState(CoordinatorMemberLifecycle value) {
        return value == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                || value == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                || value == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
    }

    private static void requireCurrentLog(org.pangrova.protocol.meta.v1.RaftLogId id) {
        MetaWireCodec.requireLog(id);
        require(id.getIndex() != 0, "missing actual applied Coordinator authority");
    }

    private static void requireObserved(AnchorInstant value, Instant absoluteDeadline) {
        Instant observed = MetaWireCodec.decodeInstant(value);
        Instant now = Instant.now();
        require(!observed.isAfter(now) && observed.isBefore(absoluteDeadline) && now.isBefore(absoluteDeadline),
                "Coordinator observation outside live absolute deadline");
    }

    private static void requireUnavailable(WorkerUnavailable value) {
        MetaReasonChecks.workerUnavailable(value, "unknown Coordinator unavailable result");
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            MetaCallDeadline workflow, Runnable onDispatch, Consumer<S> validate) {
        require(request.getSerializedSize() <= MAX_FRAME, "Coordinator request exceeds bounded message");
        return MetaUnaryInvoker.invoke(channel, method, request, workflow, onDispatch,
                "Invalid exact Coordinator membership response", validate);
    }
}
