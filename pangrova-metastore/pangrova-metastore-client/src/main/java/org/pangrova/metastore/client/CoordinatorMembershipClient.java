package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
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
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** The original local Coordinator process's self membership over the sole selected MetaClient channel. */
@Internal
public final class CoordinatorMembershipClient {
    private static final ByteString SCOPE = ByteString.copyFromUtf8("system/coordinator-registry/v1");
    private static final Duration CAP = Duration.ofSeconds(10);
    private static final int MAX_FRAME = 32 * 1024;
    private static final MethodDescriptor<ReadCoordinatorEnrollmentRequest, ReadCoordinatorEnrollmentResponse> READ =
            MetaWireCodec.strict(CoordinatorMembershipServiceGrpc.getReadCoordinatorEnrollmentMethod(),
                    ReadCoordinatorEnrollmentResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<CoordinatorMembershipMutationRequest, CoordinatorMembershipMutationResponse>
            MUTATE = MetaWireCodec.strict(CoordinatorMembershipServiceGrpc.getMutateCoordinatorMembershipMethod(),
                    CoordinatorMembershipMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ResolveCoordinatorMembershipRequest, ResolveCoordinatorMembershipResponse>
            RESOLVE = MetaWireCodec.strict(CoordinatorMembershipServiceGrpc.getResolveCoordinatorMembershipMethod(),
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
        require(CurrentAnchorReplyCodec.encodeRoute(route).getScopeId().equals(SCOPE),
                "not the Coordinator registry selected route");
    }

    boolean sharesSelectedExecutionOwner(ExecutionOwnerClient owner, CoordinatorProcessFence expected) {
        return owner.sharesSelectedCoordinator(channel, expected);
    }

    /** Reopen the current exact self-enrollment on this selected TLS channel. */
    public ReadCoordinatorEnrollmentResponse readEnrollment(Instant deadline) {
        var request = ReadCoordinatorEnrollmentRequest.newBuilder()
                .setRoute(CurrentAnchorReplyCodec.encodeRoute(route)).setAbsoluteDeadline(at(deadline)).build();
        return unary(READ, request, deadline, response -> {
            switch (response.getResultCase()) {
                case ENROLLMENT -> requireEnrollment(response.getEnrollment(), deadline);
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("missing Coordinator enrollment result");
            }
        });
    }

    /** Freeze one original request after self enrollment was independently reopened over this TLS channel. */
    public CoordinatorMembershipMutationRequest prepare(CoordinatorMembershipMutationRequest action,
            CurrentCoordinatorEnrollment enrollment, Instant originalDeadline) {
        requireEnrollment(enrollment, originalDeadline);
        require(action.getOperationId().size() > 0 && action.getIntentSha256().isEmpty()
                && action.getOriginalCertificateSha256().isEmpty() && !action.hasOriginalEnrollmentRevision()
                && !action.hasRoute() && !action.hasAbsoluteDeadline(),
                "cannot replace an original Coordinator intent");
        var draft = action.toBuilder().setRoute(CurrentAnchorReplyCodec.encodeRoute(route))
                .setAbsoluteDeadline(at(originalDeadline)).setOriginalCertificateSha256(localTlsLeafSha256)
                .setOriginalEnrollmentRevision(enrollment.getEnrollmentRevision()).build();
        var frozen = draft.toBuilder().setIntentSha256(CoordinatorMembershipIntentCodec.intentSha256(draft)).build();
        requireOriginal(frozen);
        return frozen;
    }

    /** No automatic retry. Any missing ACK goes only through exact original status. */
    public CoordinatorMembershipMutationResponse mutate(CoordinatorMembershipMutationRequest original) {
        requireOriginal(original);
        Instant deadline = CurrentAnchorReplyCodec.decodeInstant(original.getAbsoluteDeadline());
        return unary(MUTATE, original, deadline, response -> {
            switch (response.getResultCase()) {
                case RECEIPT -> requireReceipt(original, response.getReceipt());
                case REJECTED -> require(response.getRejected().getReasonValue() > 0
                        && (response.getRejected().getReasonValue() <= 7
                        || response.getRejected().getReasonValue() == 8
                        && (original.getActionCase() == CoordinatorMembershipMutationRequest.ActionCase.MARK_READY
                        || original.getActionCase()
                                == CoordinatorMembershipMutationRequest.ActionCase.COMMIT_INVALIDATION)),
                        "unknown Coordinator rejection");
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
                .setStatusDeadline(at(statusDeadline)).build();
        return unary(RESOLVE, request, statusDeadline, response -> {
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
        require(enrollment.hasRoute() && enrollment.getRoute().equals(CurrentAnchorReplyCodec.encodeRoute(route))
                && enrollment.hasIdentity() && enrollment.getIdentity().equals(identity)
                && enrollment.hasEnrollmentRevision() && enrollment.getEnrollmentRevision() != 0
                && CoordinatorMembershipIntentCodec.digestEquals(enrollment.getCertificateSha256(), localTlsLeafSha256),
                "different local enrolled Coordinator process");
        requireCurrentLog(enrollment.getRootApplied());
        require(Long.compareUnsigned(enrollment.getRootApplied().getIndex(), enrollment.getEnrollmentRevision()) >= 0,
                "enrollment revision exceeds exact root applied log");
        requireObserved(enrollment.getObservedAt(), deadline);
    }

    private void requireOriginal(CoordinatorMembershipMutationRequest original) {
        require(original.hasRoute() && original.getRoute().equals(CurrentAnchorReplyCodec.encodeRoute(route))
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
        var expiry = CurrentAnchorReplyCodec.decodeInstant(receipt.getExpiresAt());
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
        if (!register.hasExpected()) {
            require(receipt.getFence().getGeneration() == 1 && receipt.getFence().getToken() == 1
                    && receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED,
                    "initial Coordinator not Registered");
        } else {
            CoordinatorProcessFence prior = register.getExpected();
            if (prior.getIdentity().equals(receipt.getFence().getIdentity())) {
                require(receipt.getFence().equals(prior) && isLiveState(receipt.getLifecycle()),
                        "same Coordinator refresh changed fence");
            } else {
                require(prior.getGeneration() != -1L && receipt.getFence().getGeneration() == prior.getGeneration() + 1
                        && prior.getToken() < Long.MAX_VALUE && receipt.getFence().getToken() == prior.getToken() + 1
                        && receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED,
                        "Coordinator replacement did not advance exact predecessor");
            }
        }
    }

    private static boolean isLiveState(CoordinatorMemberLifecycle value) {
        return value == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                || value == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                || value == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
    }

    private static void requireCurrentLog(org.pangrova.protocol.meta.v1.RaftLogId id) {
        RegistryReplyCodec.requireLog(id);
        require(id.getIndex() != 0, "missing actual applied Coordinator authority");
    }

    private static void requireObserved(AnchorInstant value, Instant absoluteDeadline) {
        Instant observed = CurrentAnchorReplyCodec.decodeInstant(value);
        Instant now = Instant.now();
        require(!observed.isAfter(now) && observed.isBefore(absoluteDeadline) && now.isBefore(absoluteDeadline),
                "Coordinator observation outside live absolute deadline");
    }

    private static void requireUnavailable(WorkerUnavailable value) {
        require(value.getReasonValue() > 0 && value.getReasonValue() <= 6, "unknown Coordinator unavailable result");
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            Instant absoluteDeadline, Consumer<S> validate) {
        require(request.getSerializedSize() <= MAX_FRAME, "Coordinator request exceeds bounded message");
        var deadline = MetaCallDeadline.start(absoluteDeadline, CAP);
        S result = ClientCalls.blockingUnaryCall(channel, method,
                CallOptions.DEFAULT.withDeadlineAfter(deadline.remainingNanos(), TimeUnit.NANOSECONDS), request);
        deadline.requireLive();
        try {
            validate.accept(result);
        } catch (IllegalArgumentException invalid) {
            throw Status.DATA_LOSS.withDescription("Invalid exact Coordinator membership response")
                    .withCause(invalid).asRuntimeException();
        }
        deadline.requireLive();
        return result;
    }

    private static AnchorInstant at(Instant value) {
        Objects.requireNonNull(value);
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }
}
