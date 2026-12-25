package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentRootRecoveryActor;
import org.pangrova.protocol.meta.v1.ProvisionRootScope;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorRequest;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootActorMutationReceipt;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootEnrollActor;
import org.pangrova.protocol.meta.v1.RootRecoveryControlServiceGrpc;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationResponse;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailable;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.RootRevokeActor;
import org.pangrova.protocol.meta.v1.RootScopeProvisionReceipt;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/**
 * Operator root provisioning through the one selected authenticated Meta channel.
 * The caller must present the currently enrolled root Administrator certificate;
 * no offline signature or alternate authority is accepted here.
 */
@Internal
public final class RootRecoveryAuthorityClient {
    private static final ByteString ROOT_SCOPE = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final int MAX_FRAME = RegistryClient.MAX_CHANNEL_MESSAGE_BYTES;
    private static final int MAX_ID_BYTES = 128;
    private static final MethodDescriptor<RootRecoveryMutationRequest, RootRecoveryMutationResponse> MUTATE =
            MetaWireCodec.strict(RootRecoveryControlServiceGrpc.getMutateRootRecoveryMethod(),
                    RootRecoveryMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadRootRecoveryActorRequest, ReadRootRecoveryActorResponse> READ_ACTOR =
            MetaWireCodec.strict(RootRecoveryControlServiceGrpc.getReadRootRecoveryActorMethod(),
                    ReadRootRecoveryActorResponse.parser(), MAX_FRAME);

    public sealed interface MutationResult permits ActorReceipt, ScopeReceipt, Unavailable {}

    public sealed interface ReadResult permits Administrator, Unavailable {}

    public record ActorReceipt(byte[] operationId, byte[] intentSha256, long appliedRevision,
            Instant originalDeadline, byte[] certificateSha256, boolean active) implements MutationResult {
        public ActorReceipt {
            operationId = operationId.clone();
            intentSha256 = intentSha256.clone();
            certificateSha256 = certificateSha256.clone();
        }

        @Override public byte[] operationId() { return operationId.clone(); }
        @Override public byte[] intentSha256() { return intentSha256.clone(); }
        public byte[] certificateSha256() { return certificateSha256.clone(); }
    }

    public record ScopeReceipt(byte[] operationId, byte[] intentSha256, long appliedRevision,
            Instant originalDeadline, MetaRoute provisionedRoute) implements MutationResult {
        public ScopeReceipt {
            operationId = operationId.clone();
            intentSha256 = intentSha256.clone();
            Objects.requireNonNull(provisionedRoute, "provisionedRoute");
        }

        public byte[] operationId() { return operationId.clone(); }
        public byte[] intentSha256() { return intentSha256.clone(); }
    }

    public record Unavailable(RootRecoveryUnavailableReason reason) implements MutationResult, ReadResult {}

    public record Administrator(byte[] certificateSha256, long enrollmentRevision, String logicalId,
            String processIncarnation, long appliedIndex, Instant observedAt) implements ReadResult {
        public Administrator { certificateSha256 = certificateSha256.clone(); }

        public byte[] certificateSha256() { return certificateSha256.clone(); }
    }

    private final Channel selected;
    private final ReadRoute route;
    private final MetaRoute expectedRoute;
    private final ByteString localLeaf;
    private final long administratorEnrollmentRevision;

    RootRecoveryAuthorityClient(Channel selected, MetaRoute route, ByteString localLeaf,
            long administratorEnrollmentRevision) {
        this.selected = Objects.requireNonNull(selected);
        this.expectedRoute = Objects.requireNonNull(route);
        this.route = CurrentAnchorReplyCodec.encodeRoute(route);
        if (!ROOT_SCOPE.equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Root recovery control requires the root directory scope");
        }
        this.localLeaf = Objects.requireNonNull(localLeaf);
        if (localLeaf.size() != 32 || administratorEnrollmentRevision <= 0) {
            throw new IllegalArgumentException("Invalid root administrator enrollment identity");
        }
        this.administratorEnrollmentRevision = administratorEnrollmentRevision;
    }

    /** Enroll one exact root actor; only BackupProvider is admitted before retention release. */
    public MutationResult enroll(byte[] operationId, RootEnrollActor actor, Instant deadline,
            MetaCallDeadline workflow) {
        Objects.requireNonNull(actor, "actor");
        requireOperationId(operationId);
        requireActor(actor);
        var request = base(operationId, deadline)
                .setEnroll(actor)
                .build();
        return mutate(request, deadline, workflow, actor, true);
    }

    /** Revoke one exact root actor revision. */
    public MutationResult revoke(byte[] operationId, byte[] certificateSha256, long expectedRevision,
            Instant deadline, MetaCallDeadline workflow) {
        requireOperationId(operationId);
        requireDigest(certificateSha256, "actor certificate SHA-256");
        if (expectedRevision <= 0) throw new IllegalArgumentException("Invalid actor enrollment revision");
        var request = base(operationId, deadline)
                .setRevoke(RootRevokeActor.newBuilder()
                        .setCertificateSha256(ByteString.copyFrom(certificateSha256))
                        .setExpectedEnrollmentRevision(expectedRevision))
                .build();
        return mutate(request, deadline, workflow, null, false);
    }

    /** Provision one exact new scope route (still pending recovery qualification under root rules). */
    public MutationResult provisionScope(byte[] operationId, ProvisionRootScope scope, Instant deadline,
            MetaCallDeadline workflow) {
        Objects.requireNonNull(scope, "scope");
        requireOperationId(operationId);
        if (!scope.hasReceipt() || !scope.hasArchive()
                || scope.getPolicyCase() == ProvisionRootScope.PolicyCase.POLICY_NOT_SET) {
            throw new IllegalArgumentException("Incomplete root scope provisioning policy");
        }
        var request = base(operationId, deadline)
                .setProvisionScope(scope)
                .build();
        return mutate(request, deadline, workflow, null, false);
    }

    /** Read the currently presented root Administrator enrollment and exact applied cut. */
    public ReadResult readAdministrator(Instant deadline, MetaCallDeadline workflow) {
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        workflow.limit(chosen);
        var request = ReadRootRecoveryActorRequest.newBuilder()
                .setRoute(route)
                .setAbsoluteDeadline(at(chosen))
                .build();
        var response = unary(READ_ACTOR, request, workflow);
        if (response.hasUnavailable()) {
            return new Unavailable(requireUnavailable(response.getUnavailable()));
        }
        if (!response.hasActor()) throw invalid("Missing root recovery actor observation");
        CurrentRootRecoveryActor actor = response.getActor();
        if (!actor.getRoute().equals(route)
                || !actor.getCertificateSha256().equals(localLeaf)
                || !actor.hasEnrollmentRevision() || actor.getEnrollmentRevision() == 0
                || actor.getLogicalId().isBlank() || actor.getProcessIncarnation().isBlank()
                || !actor.hasApplied() || !actor.getApplied().hasTerm()
                || !actor.getApplied().hasNodeId() || !actor.getApplied().hasIndex()
                || actor.getApplied().getIndex() == 0
                || Long.compareUnsigned(actor.getApplied().getIndex(),
                        expectedRoute.directoryRevision()) < 0
                || !actor.hasObservedAt()) {
            throw invalid("Changed current root recovery actor");
        }
        Instant observed = CurrentAnchorReplyCodec.decodeInstant(actor.getObservedAt());
        if (!observed.isBefore(chosen) || observed.isAfter(Instant.now())) {
            throw invalid("Invalid root recovery actor observation time");
        }
        return new Administrator(actor.getCertificateSha256().toByteArray(),
                actor.getEnrollmentRevision(), actor.getLogicalId(), actor.getProcessIncarnation(),
                actor.getApplied().getIndex(), observed);
    }

    private RootRecoveryMutationRequest.Builder base(byte[] operationId, Instant deadline) {
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        return RootRecoveryMutationRequest.newBuilder()
                .setRoute(route)
                .setOperationId(ByteString.copyFrom(operationId))
                .setAbsoluteDeadline(at(chosen))
                .setOriginalAdminCertificateSha256(localLeaf)
                .setOriginalAdminEnrollmentRevision(administratorEnrollmentRevision);
    }

    private MutationResult mutate(RootRecoveryMutationRequest request, Instant deadline,
            MetaCallDeadline workflow, RootEnrollActor enrolled, boolean enroll) {
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        workflow.limit(chosen);
        var response = unary(MUTATE, request, workflow);
        if (response.hasUnavailable()) {
            return new Unavailable(requireUnavailable(response.getUnavailable()));
        }
        if (response.hasActor()) {
            return actorReceipt(request, response.getActor(), enrolled, enroll);
        }
        if (response.hasScope()) {
            return scopeReceipt(request, response.getScope());
        }
        throw invalid("Unexpected root recovery mutation result");
    }

    private static ActorReceipt actorReceipt(RootRecoveryMutationRequest request, RootActorMutationReceipt receipt,
            RootEnrollActor enrolled, boolean enroll) {
        byte[] expectedCertificate = enroll
                ? enrolled.getCertificateSha256().toByteArray()
                : request.getRevoke().getCertificateSha256().toByteArray();
        if (!receipt.getOperationId().equals(request.getOperationId())
                || receipt.getIntentSha256().size() != 32 || isZero(receipt.getIntentSha256())
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline())
                || !Arrays.equals(receipt.getCertificateSha256().toByteArray(), expectedCertificate)
                || !receipt.hasActive() || receipt.getActive() != enroll) {
            throw invalid("Root actor receipt does not bind the original operation");
        }
        return new ActorReceipt(receipt.getOperationId().toByteArray(), receipt.getIntentSha256().toByteArray(),
                receipt.getAppliedRevision(),
                CurrentAnchorReplyCodec.decodeInstant(receipt.getOriginalDeadline()),
                receipt.getCertificateSha256().toByteArray(), receipt.getActive());
    }

    private static ScopeReceipt scopeReceipt(RootRecoveryMutationRequest request,
            RootScopeProvisionReceipt receipt) {
        if (!receipt.getOperationId().equals(request.getOperationId())
                || receipt.getIntentSha256().size() != 32 || isZero(receipt.getIntentSha256())
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline())
                || !receipt.hasProvisionedRoute()) {
            throw invalid("Root scope receipt does not bind the original operation");
        }
        ReadRoute provisioned = receipt.getProvisionedRoute();
        if (!provisioned.getClusterIncarnation().equals(request.getRoute().getClusterIncarnation())
                || !provisioned.getGroupId().equals(request.getRoute().getGroupId())
                || provisioned.getScopeId().isEmpty() || provisioned.getScopeId().size() > MAX_ID_BYTES
                || !provisioned.hasOwnerEpoch() || provisioned.getOwnerEpoch() == 0
                || !provisioned.hasDirectoryRevision() || provisioned.getDirectoryRevision() == 0
                || !provisioned.hasAuthorityEpoch() || provisioned.getAuthorityEpoch() == 0) {
            throw invalid("Changed provisioned root scope route");
        }
        MetaRoute route = new MetaRoute(provisioned.getClusterIncarnation().toByteArray(),
                provisioned.getGroupId().toByteArray(), provisioned.getScopeId().toByteArray(),
                provisioned.getOwnerEpoch(), provisioned.getDirectoryRevision(), provisioned.getAuthorityEpoch());
        return new ScopeReceipt(receipt.getOperationId().toByteArray(), receipt.getIntentSha256().toByteArray(),
                receipt.getAppliedRevision(),
                CurrentAnchorReplyCodec.decodeInstant(receipt.getOriginalDeadline()), route);
    }

    private static RootRecoveryUnavailableReason requireUnavailable(RootRecoveryUnavailable unavailable) {
        var reason = unavailable.getReason();
        if (reason == RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_UNSPECIFIED
                || reason == RootRecoveryUnavailableReason.UNRECOGNIZED) {
            throw invalid("Unknown root recovery rejection");
        }
        return reason;
    }

    private static void requireOperationId(byte[] operationId) {
        if (operationId == null || operationId.length == 0 || operationId.length > 512) {
            throw new IllegalArgumentException("Invalid root recovery operation identity");
        }
    }

    private static void requireActor(RootEnrollActor actor) {
        requireDigest(actor.getCertificateSha256().toByteArray(), "actor certificate SHA-256");
        var role = actor.getRole();
        if (role == RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_UNSPECIFIED
                || role == RootEnrollmentRole.UNRECOGNIZED) {
            throw new IllegalArgumentException("Invalid root actor role");
        }
        requireText(actor.getLogicalId(), "actor logical ID");
        requireText(actor.getProcessIncarnation(), "actor process incarnation");
        if (actor.hasWorkerAdmissionDomainId()) {
            requireText(actor.getWorkerAdmissionDomainId(), "worker admission domain ID");
        }
        if (actor.hasQualifiedWorkerPoolId()) {
            requireText(actor.getQualifiedWorkerPoolId(), "qualified worker pool ID");
        }
        List<ByteString> scopes = actor.getAllowedScopeIdsList();
        if (scopes.isEmpty()) throw new IllegalArgumentException("Root actor requires explicit allowed scopes");
        for (ByteString scope : scopes) {
            if (scope.isEmpty() || scope.size() > MAX_ID_BYTES) {
                throw new IllegalArgumentException("Invalid root actor scope ID");
            }
        }
    }

    private static void requireText(String value, String label) {
        if (value == null || value.isBlank() || value.length() > 512 || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Invalid " + label);
        }
    }

    private static void requireDigest(byte[] value, String label) {
        if (value == null || value.length != 32 || isZero(value)) {
            throw new IllegalArgumentException("Invalid " + label);
        }
    }

    private static boolean isZero(ByteString value) {
        return isZero(value.toByteArray());
    }

    private static boolean isZero(byte[] value) {
        for (byte b : value) {
            if (b != 0) return false;
        }
        return true;
    }

    private static AnchorInstant at(Instant instant) {
        return AnchorInstant.newBuilder()
                .setEpochSecond(instant.getEpochSecond())
                .setNano(instant.getNano())
                .build();
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            MetaCallDeadline workflow) {
        if (request.getSerializedSize() > MAX_FRAME) {
            throw new IllegalArgumentException("Root recovery request exceeds frame bound");
        }
        var response = ClientCalls.blockingUnaryCall(selected, method, CallOptions.DEFAULT
                .withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        return response;
    }
}
