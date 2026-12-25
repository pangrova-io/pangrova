package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.CurrentRootRecoveryActor;
import org.pangrova.protocol.meta.v1.ProvisionRootScope;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorRequest;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorResponse;
import org.pangrova.protocol.meta.v1.ReadRootScopeStatusRequest;
import org.pangrova.protocol.meta.v1.ReadRootScopeStatusResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootAcquireRecoveryAnchor;
import org.pangrova.protocol.meta.v1.RootActorMutationReceipt;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootEnrollActor;
import org.pangrova.protocol.meta.v1.RootRecoveryActorFence;
import org.pangrova.protocol.meta.v1.RootRecoveryAnchorMutationReceipt;
import org.pangrova.protocol.meta.v1.RootRecoveryControlServiceGrpc;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationResponse;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailable;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.RootRevokeActor;
import org.pangrova.protocol.meta.v1.RootScopeActiveRecovery;
import org.pangrova.protocol.meta.v1.RootScopePendingRecovery;
import org.pangrova.protocol.meta.v1.RootScopeProvisionReceipt;
import org.pangrova.protocol.meta.v1.RootScopeRecoveryAttempt;
import org.pangrova.protocol.meta.v1.RootScopeStatus;
import org.pangrova.protocol.meta.v1.RootSnapshotControlReceipt;
import org.pangrova.protocol.meta.v1.RootSnapshotGrantChange;
import org.pangrova.protocol.meta.v1.RootSnapshotGrantIssue;
import org.pangrova.protocol.meta.v1.RootSnapshotRecoveryGrantIssue;
import org.pangrova.protocol.meta.v1.RootSnapshotRecoveryRoleIssue;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleChange;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleIssue;
import org.pangrova.protocol.meta.v1.RootSnapshotTarget;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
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
    private static final long MAX_ANCHOR_LEASE_MILLIS = 300_000L;
    private static final int PROVISION_SCOPE_FIELD = 12;
    private static final int ADMIN_ENROLLMENT_REVISION_FIELD = 11;
    private static final MethodDescriptor<RootRecoveryMutationRequest, RootRecoveryMutationResponse> MUTATE =
            canonicalMutation(MetaWireCodec.strict(RootRecoveryControlServiceGrpc.getMutateRootRecoveryMethod(),
                    RootRecoveryMutationResponse.parser(), MAX_FRAME));
    private static final MethodDescriptor<ReadRootRecoveryActorRequest, ReadRootRecoveryActorResponse> READ_ACTOR =
            MetaWireCodec.strict(RootRecoveryControlServiceGrpc.getReadRootRecoveryActorMethod(),
                    ReadRootRecoveryActorResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadRootScopeStatusRequest, ReadRootScopeStatusResponse> READ_SCOPE =
            MetaWireCodec.strict(RootRecoveryControlServiceGrpc.getReadRootScopeStatusMethod(),
                    ReadRootScopeStatusResponse.parser(), MAX_FRAME);

    public sealed interface MutationResult permits ActorReceipt, ScopeReceipt, AnchorReceipt, SnapshotReceipt,
            Unavailable {}

    public sealed interface ScopeReadResult permits PendingScope, ActiveScope, ScopeUnavailable {}

    /** Exact committed root recovery anchor fence for bounded recovery role/grant operations. */
    public record AnchorFence(String executionId, String ownerId, String ownerIncarnation, long fencingToken,
            Instant acquiredAt, Instant expiresAt) {
        public AnchorFence {
            requireText(executionId, "anchor execution ID");
            requireText(ownerId, "anchor owner ID");
            requireText(ownerIncarnation, "anchor owner incarnation");
            if (fencingToken <= 0 || acquiredAt == null || expiresAt == null
                    || !acquiredAt.isBefore(expiresAt)) {
                throw new IllegalArgumentException("Invalid root recovery anchor fence");
            }
        }

        RootRecoveryActorFence wire() {
            return RootRecoveryActorFence.newBuilder().setExecutionId(executionId).setOwnerId(ownerId)
                    .setOwnerIncarnation(ownerIncarnation).setFencingToken(fencingToken).build();
        }
    }

    public record AnchorReceipt(byte[] operationId, byte[] intentSha256, long appliedRevision,
            Instant originalDeadline, AnchorFence anchor, long anchorVersion) implements MutationResult {
        public AnchorReceipt {
            operationId = operationId.clone();
            intentSha256 = intentSha256.clone();
            Objects.requireNonNull(anchor, "anchor");
        }

        @Override public byte[] operationId() { return operationId.clone(); }
        @Override public byte[] intentSha256() { return intentSha256.clone(); }
    }

    public record SnapshotReceipt(long appliedRevision, long recordRevision, byte[] recordSha256,
            boolean replay) implements MutationResult {
        public SnapshotReceipt { recordSha256 = recordSha256.clone(); }
        public byte[] recordSha256() { return recordSha256.clone(); }
    }

    public record PendingScope(MetaRoute route, RaftLogId created, RaftLogId membership,
            byte[] groupDescriptorSha256) implements ScopeReadResult {
        public PendingScope { groupDescriptorSha256 = groupDescriptorSha256.clone(); }
        public byte[] groupDescriptorSha256() { return groupDescriptorSha256.clone(); }
    }

    public record ActiveScope(MetaRoute route, RaftLogId created, RaftLogId activated,
            RaftLogId recoverableFloor, byte[] proofSha256, Instant retainedThrough) implements ScopeReadResult {
        public ActiveScope { proofSha256 = proofSha256.clone(); }
        public byte[] proofSha256() { return proofSha256.clone(); }
    }

    public record ScopeUnavailable(RootRecoveryUnavailableReason reason) implements ScopeReadResult {}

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

    /** Acquire the sole reserved root recovery anchor for bounded provisioning/recovery operations. */
    public MutationResult acquireAnchor(byte[] operationId, long leaseMillis, Instant deadline,
            MetaCallDeadline workflow) {
        requireOperationId(operationId);
        if (leaseMillis <= 0 || leaseMillis > MAX_ANCHOR_LEASE_MILLIS) {
            throw new IllegalArgumentException("Invalid root recovery anchor lease");
        }
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        var request = base(operationId, chosen)
                .setAcquire(RootAcquireRecoveryAnchor.newBuilder().setLeaseMillis(leaseMillis))
                .build();
        var response = send(MUTATE, request, chosen, workflow);
        if (response.hasUnavailable()) return new Unavailable(requireUnavailable(response.getUnavailable()));
        if (response.hasAnchor()) return anchorReceipt(request, response.getAnchor());
        throw invalid("Unexpected root recovery anchor result");
    }

    /** Issue one ordinary root snapshot role under the exact current recovery anchor. */
    public MutationResult issueRole(byte[] expectedRoleSha256, AnchorFence anchor, int capabilities,
            Instant expiresAt, MetaRoute targetRoute, Instant deadline, MetaCallDeadline workflow) {
        requireAnchor(anchor);
        if (capabilities <= 0 || (capabilities & ~3) != 0) {
            throw new IllegalArgumentException("Invalid root snapshot role capabilities");
        }
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        Instant expiry = requireFuture(expiresAt, chosen, "role expiry");
        var change = RootSnapshotRoleChange.newBuilder()
                .setTargetRoute(CurrentAnchorReplyCodec.encodeRoute(Objects.requireNonNull(targetRoute, "targetRoute")))
                .setIssue(RootSnapshotRoleIssue.newBuilder().setAnchor(anchor.wire())
                        .setCapabilities(capabilities).setExpiresAt(at(expiry)));
        if (expectedRoleSha256 != null && expectedRoleSha256.length != 0) {
            requireDigest(expectedRoleSha256, "expected role SHA-256");
            change.setExpectedRoleSha256(ByteString.copyFrom(expectedRoleSha256));
        }
        var request = snapshotBase(chosen).setRole(change).build();
        return snapshotMutation(request, chosen, workflow);
    }

    /** Issue one pending scope-recovery root snapshot role bound to the exact pending attempt. */
    public MutationResult issueRecoveryRole(byte[] pendingScopeId, RaftLogId created, AnchorFence anchor,
            Instant expiresAt, MetaRoute targetRoute, Instant deadline, MetaCallDeadline workflow) {
        requireAnchor(anchor);
        var attempt = recoveryAttempt(pendingScopeId, created);
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        Instant expiry = requireFuture(expiresAt, chosen, "recovery role expiry");
        var change = RootSnapshotRoleChange.newBuilder()
                .setTargetRoute(CurrentAnchorReplyCodec.encodeRoute(Objects.requireNonNull(targetRoute, "targetRoute")))
                .setIssueRecovery(RootSnapshotRecoveryRoleIssue.newBuilder().setAttempt(attempt)
                        .setAnchor(anchor.wire()).setExpiresAt(at(expiry)));
        var request = snapshotBase(chosen).setRole(change).build();
        return snapshotMutation(request, chosen, workflow);
    }

    /** Issue one ordinary root snapshot grant bound to the exact current role preimage. */
    public MutationResult issueGrant(MetaRoute targetRoute, byte[] expectedRoleSha256,
            byte[] expectedGrantSha256, AnchorFence anchor, RootSnapshotTarget target, RaftLogId maximumTarget,
            Instant expiresAt, Instant deadline, MetaCallDeadline workflow) {
        requireAnchor(anchor);
        requireDigest(expectedRoleSha256, "expected role SHA-256");
        requireTarget(target, targetRoute);
        requireLogId(maximumTarget, "maximum grant target");
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        Instant expiry = requireFuture(expiresAt, chosen, "grant expiry");
        var change = grantChange(targetRoute, expectedRoleSha256, expectedGrantSha256, anchor, target,
                RootSnapshotGrantIssue.newBuilder().setMaximumTarget(maximumTarget).setExpiresAt(at(expiry)).build());
        var request = snapshotBase(chosen).setGrant(change).build();
        return snapshotMutation(request, chosen, workflow);
    }

    /** Issue one pending scope-recovery root snapshot grant bound to the exact pending attempt. */
    public MutationResult issueRecoveryGrant(byte[] pendingScopeId, RaftLogId created, MetaRoute targetRoute,
            byte[] expectedRoleSha256, byte[] expectedGrantSha256, AnchorFence anchor, RootSnapshotTarget target,
            RaftLogId maximumTarget, Instant expiresAt, Instant deadline, MetaCallDeadline workflow) {
        requireAnchor(anchor);
        requireDigest(expectedRoleSha256, "expected role SHA-256");
        requireTarget(target, targetRoute);
        requireLogId(maximumTarget, "maximum recovery grant target");
        var attempt = recoveryAttempt(pendingScopeId, created);
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        Instant expiry = requireFuture(expiresAt, chosen, "recovery grant expiry");
        var change = grantChange(targetRoute, expectedRoleSha256, expectedGrantSha256, anchor, target,
                RootSnapshotRecoveryGrantIssue.newBuilder().setAttempt(attempt)
                        .setMaximumTarget(maximumTarget).setExpiresAt(at(expiry)).build());
        var request = snapshotBase(chosen).setGrant(change).build();
        return snapshotMutation(request, chosen, workflow);
    }

    /** Exact current pending or active root scope recovery observation through one pinned read. */
    public ScopeReadResult readScopeStatus(ByteString scopeId, Instant deadline, MetaCallDeadline workflow) {
        Objects.requireNonNull(scopeId, "scopeId");
        if (scopeId.isEmpty() || scopeId.size() > MAX_ID_BYTES) {
            throw new IllegalArgumentException("Invalid root scope ID");
        }
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        workflow.limit(chosen);
        var request = ReadRootScopeStatusRequest.newBuilder().setRootRoute(route)
                .setScopeId(scopeId).setAbsoluteDeadline(at(chosen)).build();
        var response = unary(READ_SCOPE, request, workflow);
        if (response.hasUnavailable()) {
            return new ScopeUnavailable(requireUnavailable(response.getUnavailable()));
        }
        if (!response.hasStatus()) throw invalid("Missing root scope status observation");
        RootScopeStatus status = response.getStatus();
        if (!status.hasApplied() || !status.hasObservedAt() || !status.getApplied().hasTerm()
                || !status.getApplied().hasNodeId() || !status.getApplied().hasIndex()
                || status.getApplied().getIndex() == 0) {
            throw invalid("Incomplete root scope status cut");
        }
        CurrentAnchorReplyCodec.decodeInstant(status.getObservedAt());
        return switch (status.getStateCase()) {
            case PENDING -> {
                RootScopePendingRecovery pending = status.getPending();
                if (!pending.hasRoute() || !pending.hasCreated() || !pending.hasMembership()
                        || pending.getGroupDescriptorSha256().size() != 32
                        || isZero(pending.getGroupDescriptorSha256())) {
                    throw invalid("Incomplete pending root scope status");
                }
                MetaRoute pendingRoute = metaRoute(pending.getRoute());
                if (!java.util.Arrays.equals(pendingRoute.clusterIncarnation(), expectedRoute.clusterIncarnation())
                        || !java.util.Arrays.equals(pendingRoute.groupId(), expectedRoute.groupId())
                        || !java.util.Arrays.equals(pendingRoute.scopeId(), scopeId.toByteArray())) {
                    throw invalid("Pending root scope route differs from exact request");
                }
                requireLogId(pending.getCreated(), "pending scope creation");
                requireInitialMembershipLogId(pending.getMembership(), "pending scope membership");
                yield new PendingScope(pendingRoute, pending.getCreated(), pending.getMembership(),
                        pending.getGroupDescriptorSha256().toByteArray());
            }
            case ACTIVE -> {
                RootScopeActiveRecovery active = status.getActive();
                if (!active.hasRoute() || !active.hasCreated() || !active.hasActivated()
                        || !active.hasRecoverableFloor() || active.getProofSha256().size() != 32
                        || isZero(active.getProofSha256()) || !active.hasRetainedThrough()) {
                    throw invalid("Incomplete active root scope status");
                }
                MetaRoute activeRoute = metaRoute(active.getRoute());
                if (!java.util.Arrays.equals(activeRoute.clusterIncarnation(), expectedRoute.clusterIncarnation())
                        || !java.util.Arrays.equals(activeRoute.groupId(), expectedRoute.groupId())
                        || !java.util.Arrays.equals(activeRoute.scopeId(), scopeId.toByteArray())) {
                    throw invalid("Active root scope route differs from exact request");
                }
                requireLogId(active.getCreated(), "active scope creation");
                requireLogId(active.getActivated(), "active scope activation");
                requireLogId(active.getRecoverableFloor(), "active scope floor");
                yield new ActiveScope(activeRoute, active.getCreated(), active.getActivated(),
                        active.getRecoverableFloor(), active.getProofSha256().toByteArray(),
                        CurrentAnchorReplyCodec.decodeInstant(active.getRetainedThrough()));
            }
            default -> throw invalid("Missing root scope status state");
        };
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

    private RootRecoveryMutationRequest.Builder snapshotBase(Instant chosen) {
        return RootRecoveryMutationRequest.newBuilder()
                .setRoute(route)
                .setAbsoluteDeadline(at(chosen));
    }

    private RootSnapshotGrantChange.Builder grantChange(MetaRoute targetRoute, byte[] expectedRoleSha256,
            byte[] expectedGrantSha256, AnchorFence anchor, RootSnapshotTarget target,
            com.google.protobuf.Message issue) {
        var builder = RootSnapshotGrantChange.newBuilder()
                .setTargetRoute(CurrentAnchorReplyCodec.encodeRoute(Objects.requireNonNull(targetRoute, "targetRoute")))
                .setTarget(target).setAnchor(anchor.wire())
                .setExpectedRoleSha256(ByteString.copyFrom(expectedRoleSha256));
        if (expectedGrantSha256 != null && expectedGrantSha256.length != 0) {
            requireDigest(expectedGrantSha256, "expected grant SHA-256");
            builder.setExpectedGrantSha256(ByteString.copyFrom(expectedGrantSha256));
        }
        if (issue instanceof RootSnapshotGrantIssue plain) {
            builder.setIssue(plain);
        } else if (issue instanceof RootSnapshotRecoveryGrantIssue recovery) {
            builder.setIssueRecovery(recovery);
        } else {
            throw new IllegalArgumentException("Invalid root snapshot grant action");
        }
        return builder;
    }

    private MutationResult snapshotMutation(RootRecoveryMutationRequest request, Instant chosen,
            MetaCallDeadline workflow) {
        var response = send(MUTATE, request, chosen, workflow);
        if (response.hasUnavailable()) return new Unavailable(requireUnavailable(response.getUnavailable()));
        if (!response.hasSnapshot()) throw invalid("Unexpected root snapshot mutation result");
        RootSnapshotControlReceipt receipt = response.getSnapshot();
        if (!receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || !receipt.hasRecordRevision() || receipt.getRecordRevision() == 0
                || receipt.getRecordSha256().size() != 32 || isZero(receipt.getRecordSha256())
                || !receipt.hasReplay()) {
            throw invalid("Root snapshot receipt does not bind one complete change");
        }
        return new SnapshotReceipt(receipt.getAppliedRevision(), receipt.getRecordRevision(),
                receipt.getRecordSha256().toByteArray(), receipt.getReplay());
    }

    private AnchorReceipt anchorReceipt(RootRecoveryMutationRequest request,
            RootRecoveryAnchorMutationReceipt receipt) {
        if (!receipt.getOperationId().equals(request.getOperationId())
                || receipt.getIntentSha256().size() != 32 || isZero(receipt.getIntentSha256())
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline())
                || !receipt.hasAnchor() || !receipt.hasAnchorVersion() || receipt.getAnchorVersion() <= 0) {
            throw invalid("Root recovery anchor receipt does not bind the original operation");
        }
        CurrentExecutionAnchor wire = receipt.getAnchor();
        if (!wire.hasFencingToken() || wire.getFencingToken() <= 0
                || !wire.hasAcquiredAt() || !wire.hasExpiresAt()) {
            throw invalid("Incomplete root recovery anchor receipt");
        }
        Instant acquired = CurrentAnchorReplyCodec.decodeInstant(wire.getAcquiredAt());
        Instant expires = CurrentAnchorReplyCodec.decodeInstant(wire.getExpiresAt());
        var anchor = new AnchorFence(wire.getExecutionId(), wire.getOwnerId(), wire.getOwnerIncarnation(),
                wire.getFencingToken(), acquired, expires);
        return new AnchorReceipt(receipt.getOperationId().toByteArray(), receipt.getIntentSha256().toByteArray(),
                receipt.getAppliedRevision(),
                CurrentAnchorReplyCodec.decodeInstant(receipt.getOriginalDeadline()), anchor,
                receipt.getAnchorVersion());
    }

    private static RootScopeRecoveryAttempt recoveryAttempt(byte[] pendingScopeId, RaftLogId created) {
        Objects.requireNonNull(pendingScopeId, "pendingScopeId");
        if (pendingScopeId.length == 0 || pendingScopeId.length > MAX_ID_BYTES) {
            throw new IllegalArgumentException("Invalid pending scope ID");
        }
        requireLogId(created, "pending scope creation");
        return RootScopeRecoveryAttempt.newBuilder().setPendingScopeId(ByteString.copyFrom(pendingScopeId))
                .setCreated(created).build();
    }

    private static void requireAnchor(AnchorFence anchor) {
        if (anchor == null) throw new IllegalArgumentException("Missing root recovery anchor");
    }

    private static void requireTarget(RootSnapshotTarget target, MetaRoute targetRoute) {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(targetRoute, "targetRoute");
        if (target.getClusterIncarnation().isEmpty() || target.getGroupId().isEmpty()
                || !java.util.Arrays.equals(target.getClusterIncarnation().toByteArray(),
                        targetRoute.clusterIncarnation())
                || !java.util.Arrays.equals(target.getGroupId().toByteArray(), targetRoute.groupId())
                || !target.hasNodeId() || !target.hasStorageGeneration()
                || target.getStorageGeneration() == 0) {
            throw new IllegalArgumentException("Invalid exact root snapshot target placement");
        }
    }

    private static void requireLogId(RaftLogId value, String label) {
        if (value == null || !value.hasTerm() || !value.hasNodeId() || !value.hasIndex()
                || value.getIndex() == 0) {
            throw new IllegalArgumentException("Invalid " + label);
        }
    }

    /** Initial pending group membership is the exact zero-term, zero-index descriptor marker. */
    private static void requireInitialMembershipLogId(RaftLogId value, String label) {
        if (value == null || !value.hasTerm() || !value.hasNodeId() || !value.hasIndex()
                || value.getTerm() != 0 || value.getIndex() != 0) {
            throw new IllegalArgumentException("Invalid " + label);
        }
    }

    private static Instant requireFuture(Instant expiry, Instant now, String label) {
        Objects.requireNonNull(expiry, label);
        Instant chosen = expiry.truncatedTo(ChronoUnit.MICROS);
        if (!chosen.equals(expiry) || !chosen.isAfter(now)) {
            throw new IllegalArgumentException("Invalid " + label);
        }
        return chosen;
    }

    private static MetaRoute metaRoute(ReadRoute value) {
        if (value.getClusterIncarnation().isEmpty() || value.getGroupId().isEmpty()
                || value.getScopeId().isEmpty()
                || !value.hasOwnerEpoch() || !value.hasDirectoryRevision() || !value.hasAuthorityEpoch()
                || value.getOwnerEpoch() == 0 || value.getDirectoryRevision() == 0
                || value.getAuthorityEpoch() == 0) {
            throw invalid("Incomplete root scope status route");
        }
        return new MetaRoute(value.getClusterIncarnation().toByteArray(), value.getGroupId().toByteArray(),
                value.getScopeId().toByteArray(), value.getOwnerEpoch(), value.getDirectoryRevision(),
                value.getAuthorityEpoch());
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

    /**
     * Prost orders a oneof field at its lowest variant tag. With provision_scope
     * tag 12 and administrator fields 10/11, the server's canonical decoder
     * therefore expects the action before the administrator fields; generated
     * Java protobuf writes fields strictly by tag number. Preserve the exact
     * generated messages and only serialize this request in the server's
     * canonical field order.
     */
    private static MethodDescriptor<RootRecoveryMutationRequest, RootRecoveryMutationResponse> canonicalMutation(
            MethodDescriptor<RootRecoveryMutationRequest, RootRecoveryMutationResponse> method) {
        return method.toBuilder(new MethodDescriptor.Marshaller<RootRecoveryMutationRequest>() {
            @Override public InputStream stream(RootRecoveryMutationRequest value) {
                return new ByteArrayInputStream(prostOrderedMutation(value));
            }

            @Override public RootRecoveryMutationRequest parse(InputStream stream) {
                try {
                    return RootRecoveryMutationRequest.parseFrom(stream);
                } catch (IOException failure) {
                    throw new IllegalArgumentException("Malformed root recovery mutation", failure);
                }
            }
        }, method.getResponseMarshaller()).build();
    }

    private static byte[] prostOrderedMutation(RootRecoveryMutationRequest request) {
        try {
            var bytes = new ByteArrayOutputStream(request.getSerializedSize());
            var out = CodedOutputStream.newInstance(bytes);
            if (request.hasRoute()) out.writeMessage(1, request.getRoute());
            if (request.hasOperationId()) out.writeBytes(2, request.getOperationId());
            if (request.hasAbsoluteDeadline()) out.writeMessage(3, request.getAbsoluteDeadline());
            switch (request.getActionCase()) {
                case ENROLL -> out.writeMessage(4, request.getEnroll());
                case REVOKE -> out.writeMessage(5, request.getRevoke());
                case ACQUIRE -> out.writeMessage(6, request.getAcquire());
                case RENEW -> out.writeMessage(7, request.getRenew());
                case ROLE -> out.writeMessage(8, request.getRole());
                case GRANT -> out.writeMessage(9, request.getGrant());
                case PROVISION_SCOPE -> out.writeMessage(PROVISION_SCOPE_FIELD, request.getProvisionScope());
                case ACTION_NOT_SET -> { }
                default -> throw new IllegalStateException("Unknown root recovery mutation action");
            }
            if (request.hasOriginalAdminCertificateSha256()) {
                out.writeBytes(10, request.getOriginalAdminCertificateSha256());
            }
            if (request.hasOriginalAdminEnrollmentRevision()) {
                out.writeUInt64(ADMIN_ENROLLMENT_REVISION_FIELD, request.getOriginalAdminEnrollmentRevision());
            }
            out.flush();
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new IllegalStateException("Root recovery mutation serialization failed", failure);
        }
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

    private RootRecoveryMutationResponse send(MethodDescriptor<RootRecoveryMutationRequest,
            RootRecoveryMutationResponse> method, RootRecoveryMutationRequest request, Instant chosen,
            MetaCallDeadline workflow) {
        workflow.limit(chosen);
        return unary(method, request, workflow);
    }
}
