package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.CurrentRootRecoveryActor;
import org.pangrova.protocol.meta.v1.ProvisionRootScope;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorRequest;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorResponse;
import org.pangrova.protocol.meta.v1.ReadRootScopeStatusRequest;
import org.pangrova.protocol.meta.v1.ReadRootScopeStatusResponse;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotRequest;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveRootRecoveryOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveRootRecoveryOperationResponse;
import org.pangrova.protocol.meta.v1.RootAcquireRecoveryAnchor;
import org.pangrova.protocol.meta.v1.RootActorMutationReceipt;
import org.pangrova.protocol.meta.v1.RootEnrollActor;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootFloorAdvanceAttempt;
import org.pangrova.protocol.meta.v1.RootRecoveryActorFence;
import org.pangrova.protocol.meta.v1.RootRecoveryAnchorMutationReceipt;
import org.pangrova.protocol.meta.v1.RootRecoveryControlServiceGrpc;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationResponse;
import org.pangrova.protocol.meta.v1.RootRecoveryOperationMissing;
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
import org.pangrova.protocol.meta.v1.RootSnapshotRoleSlot;
import org.pangrova.protocol.meta.v1.RootSnapshotScopedArchiveRoleIssue;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotTarget;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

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
    private static final MethodDescriptor<RootRecoveryMutationRequest, RootRecoveryMutationResponse> MUTATE =
            MetaWireCodec.boundedResponse(
                    RootRecoveryControlServiceGrpc.getMutateRootRecoveryMethod(),
                    RootRecoveryMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ResolveRootRecoveryOperationRequest, ResolveRootRecoveryOperationResponse>
            RESOLVE = MetaWireCodec.boundedResponse(
                    RootRecoveryControlServiceGrpc.getResolveRootRecoveryOperationMethod(),
                    ResolveRootRecoveryOperationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadRootRecoveryActorRequest, ReadRootRecoveryActorResponse> READ_ACTOR =
            MetaWireCodec.boundedResponse(RootRecoveryControlServiceGrpc.getReadRootRecoveryActorMethod(),
                    ReadRootRecoveryActorResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadRootScopeStatusRequest, ReadRootScopeStatusResponse> READ_SCOPE =
            MetaWireCodec.boundedResponse(RootRecoveryControlServiceGrpc.getReadRootScopeStatusMethod(),
                    ReadRootScopeStatusResponse.parser(), MAX_FRAME);

    private static final MethodDescriptor<ReadRootSnapshotSlotRequest, ReadRootSnapshotSlotResponse> READ_SLOT =
            MetaWireCodec.boundedResponse(RootRecoveryControlServiceGrpc.getReadRootSnapshotSlotMethod(),
                    ReadRootSnapshotSlotResponse.parser(), MAX_FRAME);

    public sealed interface SnapshotAttempt permits NoPending, ScopeAttempt, FloorAttempt {}

    public enum NoPending implements SnapshotAttempt { EXPECTED }

    public record ScopeAttempt(ByteString scopeId, RaftLogId created) implements SnapshotAttempt {
        public ScopeAttempt {
            scopeId = MetaWireCodec.snapshot(scopeId);
            created = MetaWireCodec.snapshot(created, RaftLogId.parser());
        }

        @Override public ByteString scopeId() { return MetaWireCodec.snapshot(scopeId); }
        @Override public RaftLogId created() { return created.toBuilder().build(); }
    }

    public record FloorAttempt(RaftLogId created, ByteString pendingSha256) implements SnapshotAttempt {
        public FloorAttempt {
            created = MetaWireCodec.snapshot(created, RaftLogId.parser());
            pendingSha256 = MetaWireCodec.snapshot(pendingSha256);
        }

        @Override public RaftLogId created() { return created.toBuilder().build(); }
        @Override public ByteString pendingSha256() {
            return MetaWireCodec.snapshot(pendingSha256);
        }
    }

    public sealed interface SlotResult permits SnapshotSlot, Unavailable {}

    public record SnapshotSlot(RootSnapshotSlotObservation observation) implements SlotResult {
        public SnapshotSlot {
            observation = MetaWireCodec.snapshot(observation, RootSnapshotSlotObservation.parser());
        }

        @Override public RootSnapshotSlotObservation observation() { return observation.toBuilder().build(); }
    }

    public sealed interface MutationResult permits ActorReceipt, ScopeReceipt, AnchorReceipt, SnapshotReceipt,
            Unavailable {}

    /** A status read never issues work. Only an explicit absence observation identifies its applied cut. */
    public sealed interface Resolution permits ActorReceipt, ScopeReceipt, AnchorReceipt, Missing, Unavailable {}

    public record Missing(RootRecoveryOperationMissing observation) implements Resolution {
        public Missing {
            observation = MetaWireCodec.snapshot(observation, RootRecoveryOperationMissing.parser());
        }

        @Override public RootRecoveryOperationMissing observation() { return observation.toBuilder().build(); }
    }

    public sealed interface ScopeReadResult permits PendingScope, ActiveScope, ScopeUnavailable {}

    /** Exact committed root recovery anchor fence for bounded recovery role/grant operations. */
    public record AnchorFence(String executionId, String ownerId, String ownerIncarnation, long fencingToken,
            Instant acquiredAt, Instant expiresAt) {
        public AnchorFence {
            AnchorIdentity.requireId(executionId);
            AnchorIdentity.requireProcess(ownerId, ownerIncarnation);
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
            Instant originalDeadline, AnchorFence anchor, long anchorVersion) implements MutationResult, Resolution {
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
        public PendingScope {
            created = MetaWireCodec.snapshot(created, RaftLogId.parser());
            membership = MetaWireCodec.snapshot(membership, RaftLogId.parser());
            groupDescriptorSha256 = groupDescriptorSha256.clone();
        }

        @Override public RaftLogId created() { return created.toBuilder().build(); }
        @Override public RaftLogId membership() { return membership.toBuilder().build(); }
        @Override public byte[] groupDescriptorSha256() { return groupDescriptorSha256.clone(); }
    }

    public record ActiveScope(MetaRoute route, RaftLogId created, RaftLogId activated,
            RaftLogId recoverableFloor, byte[] proofSha256, Instant retainedThrough) implements ScopeReadResult {
        public ActiveScope {
            created = MetaWireCodec.snapshot(created, RaftLogId.parser());
            activated = MetaWireCodec.snapshot(activated, RaftLogId.parser());
            recoverableFloor = MetaWireCodec.snapshot(recoverableFloor, RaftLogId.parser());
            proofSha256 = proofSha256.clone();
        }

        @Override public RaftLogId created() { return created.toBuilder().build(); }
        @Override public RaftLogId activated() { return activated.toBuilder().build(); }
        @Override public RaftLogId recoverableFloor() { return recoverableFloor.toBuilder().build(); }
        @Override public byte[] proofSha256() { return proofSha256.clone(); }
    }

    public record ScopeUnavailable(RootRecoveryUnavailableReason reason) implements ScopeReadResult {}

    public sealed interface ReadResult permits Administrator, Unavailable {}

    public record ActorReceipt(byte[] operationId, byte[] intentSha256, long appliedRevision,
            Instant originalDeadline, byte[] certificateSha256, boolean active) implements MutationResult, Resolution {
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
            Instant originalDeadline, MetaRoute provisionedRoute) implements MutationResult, Resolution {
        public ScopeReceipt {
            operationId = operationId.clone();
            intentSha256 = intentSha256.clone();
            Objects.requireNonNull(provisionedRoute, "provisionedRoute");
        }

        public byte[] operationId() { return operationId.clone(); }
        public byte[] intentSha256() { return intentSha256.clone(); }
    }

    public record Unavailable(RootRecoveryUnavailableReason reason)
            implements MutationResult, ReadResult, Resolution, SlotResult {}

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
        this.route = MetaWireCodec.encodeRoute(route);
        if (!ROOT_SCOPE.equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Root recovery control requires the root directory scope");
        }
        this.localLeaf = Objects.requireNonNull(localLeaf);
        if (localLeaf.size() != 32 || administratorEnrollmentRevision <= 0) {
            throw new IllegalArgumentException("Invalid root administrator enrollment identity");
        }
        this.administratorEnrollmentRevision = administratorEnrollmentRevision;
    }

    /** Enroll one exact root actor. */
    public MutationResult enroll(byte[] operationId, RootEnrollActor actor, Instant deadline,
            MetaCallDeadline workflow) {
        return mutate(enrollment(operationId, actor, deadline), workflow);
    }

    /** Read the receipt of the exact original enrollment without replaying it. */
    public Resolution resolveEnroll(byte[] operationId, RootEnrollActor actor, Instant originalDeadline,
            Instant statusDeadline, MetaCallDeadline workflow) {
        return resolve(enrollment(operationId, actor, originalDeadline), statusDeadline, workflow);
    }

    private RootRecoveryMutationRequest enrollment(byte[] operationId, RootEnrollActor actor, Instant deadline) {
        requireActor(Objects.requireNonNull(actor, "actor"));
        return base(operationId, deadline).setEnroll(actor).build();
    }

    /** Revoke one exact root actor revision. */
    public MutationResult revoke(byte[] operationId, byte[] certificateSha256, long expectedRevision,
            Instant deadline, MetaCallDeadline workflow) {
        return mutate(revocation(operationId, certificateSha256, expectedRevision, deadline), workflow);
    }

    /** Read the original revocation result under the same administrator enrollment. */
    public Resolution resolveRevoke(byte[] operationId, byte[] certificateSha256, long expectedRevision,
            Instant originalDeadline, Instant statusDeadline, MetaCallDeadline workflow) {
        return resolve(revocation(operationId, certificateSha256, expectedRevision, originalDeadline),
                statusDeadline, workflow);
    }

    private RootRecoveryMutationRequest revocation(byte[] operationId, byte[] certificateSha256,
            long expectedRevision, Instant deadline) {
        requireDigest(certificateSha256, "actor certificate SHA-256");
        if (expectedRevision <= 0) throw new IllegalArgumentException("Invalid actor enrollment revision");
        return base(operationId, deadline).setRevoke(RootRevokeActor.newBuilder()
                .setCertificateSha256(ByteString.copyFrom(certificateSha256))
                .setExpectedEnrollmentRevision(expectedRevision)).build();
    }

    /** Provision one exact new scope route pending recovery qualification. */
    public MutationResult provisionScope(byte[] operationId, ProvisionRootScope scope, Instant deadline,
            MetaCallDeadline workflow) {
        return mutate(provision(operationId, scope, deadline), workflow);
    }

    /** Resolve the original policy, distinct from reading a scope's current recovery status. */
    public Resolution resolveProvisionScope(byte[] operationId, ProvisionRootScope scope, Instant originalDeadline,
            Instant statusDeadline, MetaCallDeadline workflow) {
        return resolve(provision(operationId, scope, originalDeadline), statusDeadline, workflow);
    }

    private RootRecoveryMutationRequest provision(byte[] operationId, ProvisionRootScope scope, Instant deadline) {
        Objects.requireNonNull(scope, "scope");
        if (!scope.hasReceipt() || !scope.hasArchive()
                || scope.getPolicyCase() == ProvisionRootScope.PolicyCase.POLICY_NOT_SET) {
            throw new IllegalArgumentException("Incomplete root scope provisioning policy");
        }
        return base(operationId, deadline).setProvisionScope(scope).build();
    }

    /** Acquire the sole reserved root recovery anchor for bounded provisioning/recovery operations. */
    public MutationResult acquireAnchor(byte[] operationId, long leaseMillis, Instant deadline,
            MetaCallDeadline workflow) {
        return mutate(acquisition(operationId, leaseMillis, deadline), workflow);
    }

    /** Read the original acquisition receipt. A historical result cannot renew the anchor. */
    public Resolution resolveAcquireAnchor(byte[] operationId, long leaseMillis, Instant originalDeadline,
            Instant statusDeadline, MetaCallDeadline workflow) {
        return resolve(acquisition(operationId, leaseMillis, originalDeadline), statusDeadline, workflow);
    }

    private RootRecoveryMutationRequest acquisition(byte[] operationId, long leaseMillis, Instant deadline) {
        if (leaseMillis <= 0 || leaseMillis > MAX_ANCHOR_LEASE_MILLIS) {
            throw new IllegalArgumentException("Invalid root recovery anchor lease");
        }
        return base(operationId, deadline)
                .setAcquire(RootAcquireRecoveryAnchor.newBuilder().setLeaseMillis(leaseMillis)).build();
    }

    /** Issue one ordinary root snapshot role under the exact current recovery anchor. */
    public MutationResult issueRole(byte[] expectedRoleSha256, AnchorFence anchor, int capabilities,
            Instant expiresAt, MetaRoute targetRoute, Instant deadline, MetaCallDeadline workflow) {
        requireAnchor(anchor);
        requireCapabilities(capabilities);
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        Instant expiry = requireFuture(expiresAt, chosen, "role expiry");
        var change = RootSnapshotRoleChange.newBuilder()
                .setTargetRoute(MetaWireCodec.encodeRoute(Objects.requireNonNull(targetRoute, "targetRoute")))
                .setIssue(RootSnapshotRoleIssue.newBuilder().setAnchor(anchor.wire())
                        .setCapabilities(capabilities).setExpiresAt(MetaWireCodec.encodeInstant(expiry)));
        if (expectedRoleSha256 != null && expectedRoleSha256.length != 0) {
            requireDigest(expectedRoleSha256, "expected role SHA-256");
            change.setExpectedRoleSha256(ByteString.copyFrom(expectedRoleSha256));
        }
        var request = snapshotBase(chosen).setRole(change).build();
        return mutate(request, workflow);
    }

    /**
     * Explicitly issue the ordinary scoped role at a previously observed cut.
     * An unknown result is inspected with a slot read, never resubmitted here.
     */
    public MutationResult issueScopedArchiveRole(SnapshotSlot selectedSlot, AnchorFence anchor, int capabilities,
            Instant expiresAt, MetaRoute targetRoute, SnapshotAttempt expected, Instant deadline,
            MetaCallDeadline workflow) {
        requireAnchor(anchor);
        requireCapabilities(capabilities);
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        Instant expiry = requireFuture(expiresAt, chosen, "scoped role expiry");
        var slot = Objects.requireNonNull(selectedSlot, "selectedSlot").observation();
        var selector = slotRequest(targetRoute, expected, chosen, archiveRoleSelector());
        MetaWireCodec.requireKnown(slot);
        RootSnapshotSlotChecks.requireObservation(selector, slot, chosen);
        if (anchor.acquiredAt().isAfter(MetaWireCodec.decodeInstant(slot.getObservedAt()))
                || expiry.isAfter(anchor.expiresAt())) {
            throw new IllegalArgumentException("Scoped role requires its covering recovery anchor");
        }
        var change = RootSnapshotRoleChange.newBuilder().setTargetRoute(selector.getTargetRoute())
                .setIssueScopedArchive(RootSnapshotScopedArchiveRoleIssue.newBuilder()
                        .setAnchor(anchor.wire()).setCapabilities(capabilities)
                        .setExpiresAt(MetaWireCodec.encodeInstant(expiry))
                        .setWitness(slot.getScopedArchive()).setExpectedPolicySha256(slot.getPolicyRecordSha256()));
        // Only the ordinary slot is the CAS preimage. Current and pending
        // recovery INSTALL versions remain independently protected.
        if (slot.hasOrdinaryScoped()) {
            change.setExpectedRoleSha256(slot.getOrdinaryScoped().getRecordSha256());
        }
        return mutate(snapshotBase(chosen).setRole(change).build(), workflow);
    }

    private static void requireCapabilities(int capabilities) {
        if (capabilities <= 0 || (capabilities & ~3) != 0) {
            throw new IllegalArgumentException("Invalid root snapshot role capabilities");
        }
    }

    /** Issue one pending scope-recovery root snapshot role bound to the exact pending attempt. */
    public MutationResult issueRecoveryRole(byte[] pendingScopeId, RaftLogId created, AnchorFence anchor,
            Instant expiresAt, MetaRoute targetRoute, Instant deadline, MetaCallDeadline workflow) {
        requireAnchor(anchor);
        var attempt = recoveryAttempt(pendingScopeId, created);
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        Instant expiry = requireFuture(expiresAt, chosen, "recovery role expiry");
        var change = RootSnapshotRoleChange.newBuilder()
                .setTargetRoute(MetaWireCodec.encodeRoute(Objects.requireNonNull(targetRoute, "targetRoute")))
                .setIssueRecovery(RootSnapshotRecoveryRoleIssue.newBuilder().setAttempt(attempt)
                        .setAnchor(anchor.wire()).setExpiresAt(MetaWireCodec.encodeInstant(expiry)));
        var request = snapshotBase(chosen).setRole(change).build();
        return mutate(request, workflow);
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
                RootSnapshotGrantIssue.newBuilder().setMaximumTarget(maximumTarget)
                        .setExpiresAt(MetaWireCodec.encodeInstant(expiry)).build());
        var request = snapshotBase(chosen).setGrant(change).build();
        return mutate(request, workflow);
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
                        .setMaximumTarget(maximumTarget).setExpiresAt(MetaWireCodec.encodeInstant(expiry)).build());
        var request = snapshotBase(chosen).setGrant(change).build();
        return mutate(request, workflow);
    }

    /** Observe one role slot. Absence is local to this cut and cannot settle an unknown submission. */
    public SlotResult readRoleSlot(MetaRoute targetRoute, SnapshotAttempt expected, Instant deadline,
            MetaCallDeadline workflow) {
        return readSlot(targetRoute, expected, deadline, workflow,
                ReadRootSnapshotSlotRequest.newBuilder().setRole(RootSnapshotRoleSlot.getDefaultInstance()));
    }

    /** Request the live scoped-archive inputs in the same role observation. */
    public SlotResult readScopedArchiveRoleSlot(MetaRoute targetRoute, SnapshotAttempt expected,
            Instant deadline, MetaCallDeadline workflow) {
        return readSlot(targetRoute, expected, deadline, workflow, archiveRoleSelector());
    }

    private static ReadRootSnapshotSlotRequest.Builder archiveRoleSelector() {
        return ReadRootSnapshotSlotRequest.newBuilder().setRole(RootSnapshotRoleSlot.getDefaultInstance())
                .setIncludeArchiveSelection(true);
    }

    /** Read the exact placement's grant without issuing or replaying a mutation. */
    public SlotResult readGrantSlot(MetaRoute targetRoute, RootSnapshotTarget target, SnapshotAttempt expected,
            Instant deadline, MetaCallDeadline workflow) {
        requireTarget(target, targetRoute);
        return readSlot(targetRoute, expected, deadline, workflow,
                ReadRootSnapshotSlotRequest.newBuilder().setGrant(target));
    }

    private SlotResult readSlot(MetaRoute targetRoute, SnapshotAttempt expected, Instant deadline,
            MetaCallDeadline workflow, ReadRootSnapshotSlotRequest.Builder builder) {
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        workflow.limit(chosen);
        var request = slotRequest(targetRoute, expected, chosen, builder);
        var response = unary(READ_SLOT, request, workflow);
        if (response.hasUnavailable()) return new Unavailable(requireUnavailable(response.getUnavailable()));
        if (!response.hasObservation()) throw invalid("Missing root snapshot slot observation");
        RootSnapshotSlotChecks.requireObservation(request, response.getObservation(), chosen);
        workflow.requireLive();
        return new SnapshotSlot(response.getObservation());
    }

    private ReadRootSnapshotSlotRequest slotRequest(MetaRoute targetRoute, SnapshotAttempt expected,
            Instant chosen, ReadRootSnapshotSlotRequest.Builder builder) {
        var target = MetaWireCodec.encodeRoute(targetRoute);
        if (!route.getClusterIncarnation().equals(target.getClusterIncarnation())
                || !route.getGroupId().equals(target.getGroupId())
                || ROOT_SCOPE.equals(target.getScopeId()) && !route.equals(target)) {
            throw new IllegalArgumentException("Snapshot target is outside the selected root group");
        }
        if (builder.getIncludeArchiveSelection() && !RootSnapshotSlotChecks.terminalScope(target.getScopeId())) {
            throw new IllegalArgumentException("Scoped archive selection requires a terminal scope");
        }
        if (expected instanceof ScopeAttempt scope) {
            builder.setExpectedAttempt(recoveryAttempt(scope.scopeId().toByteArray(), scope.created()));
        } else if (expected instanceof FloorAttempt floor) {
            requireLogId(floor.created(), "floor advance creation");
            requireDigest(floor.pendingSha256().toByteArray(), "floor advance pending SHA-256");
            builder.setExpectedFloorAdvance(RootFloorAdvanceAttempt.newBuilder()
                    .setCreated(floor.created()).setPendingSha256(floor.pendingSha256()));
        } else if (expected != NoPending.EXPECTED) {
            throw new IllegalArgumentException("An explicit pending snapshot expectation is required");
        }
        return builder.setRootRoute(route).setTargetRoute(target)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(chosen)).build();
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
                .setScopeId(scopeId).setAbsoluteDeadline(MetaWireCodec.encodeInstant(chosen)).build();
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
        MetaWireCodec.decodeInstant(status.getObservedAt());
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
                        MetaWireCodec.decodeInstant(active.getRetainedThrough()));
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
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(chosen))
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
                || !actor.hasApplied() || !actor.getApplied().hasTerm()
                || !actor.getApplied().hasNodeId() || !actor.getApplied().hasIndex()
                || actor.getApplied().getIndex() == 0
                || Long.compareUnsigned(actor.getApplied().getIndex(),
                        expectedRoute.directoryRevision()) < 0
                || !actor.hasObservedAt()) {
            throw invalid("Changed current root recovery actor");
        }
        try {
            AnchorIdentity.requireProcess(actor.getLogicalId(), actor.getProcessIncarnation());
        } catch (IllegalArgumentException malformed) {
            throw invalid("Changed current root recovery actor");
        }
        Instant observed = MetaWireCodec.decodeInstant(actor.getObservedAt());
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
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(chosen));
    }

    private RootSnapshotGrantChange.Builder grantChange(MetaRoute targetRoute, byte[] expectedRoleSha256,
            byte[] expectedGrantSha256, AnchorFence anchor, RootSnapshotTarget target,
            com.google.protobuf.Message issue) {
        var builder = RootSnapshotGrantChange.newBuilder()
                .setTargetRoute(MetaWireCodec.encodeRoute(Objects.requireNonNull(targetRoute, "targetRoute")))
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

    private static SnapshotReceipt snapshotReceipt(RootRecoveryMutationRequest request,
            RootSnapshotControlReceipt receipt) {
        if (!request.hasRole() && !request.hasGrant()) throw invalid("Unexpected root snapshot receipt");
        if (!receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || !receipt.hasRecordRevision() || receipt.getRecordRevision() == 0
                || receipt.getRecordSha256().size() != 32 || isZero(receipt.getRecordSha256())
                || !receipt.hasReplay()
                || Long.compareUnsigned(receipt.getRecordRevision(), receipt.getAppliedRevision()) > 0
                || !receipt.getReplay() && receipt.getRecordRevision() != receipt.getAppliedRevision()) {
            throw invalid("Root snapshot receipt does not bind one complete change");
        }
        return new SnapshotReceipt(receipt.getAppliedRevision(), receipt.getRecordRevision(),
                receipt.getRecordSha256().toByteArray(), receipt.getReplay());
    }

    private AnchorReceipt anchorReceipt(RootRecoveryMutationRequest request,
            RootRecoveryAnchorMutationReceipt receipt) {
        if (!request.hasAcquire() || !receipt.getOperationId().equals(request.getOperationId())
                || receipt.getIntentSha256().size() != 32 || isZero(receipt.getIntentSha256())
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline())
                || !receipt.hasAnchor() || !receipt.hasAnchorVersion() || receipt.getAnchorVersion() <= 0) {
            throw invalid("Root recovery anchor receipt does not bind the original operation");
        }
        CurrentExecutionAnchor wire = receipt.getAnchor();
        if (!AnchorIdentity.ROOT_RECOVERY_EXECUTION.equals(wire.getExecutionId())
                || !wire.hasFencingToken() || wire.getFencingToken() <= 0
                || !wire.hasAcquiredAt() || !wire.hasExpiresAt()) {
            throw invalid("Incomplete root recovery anchor receipt");
        }
        Instant acquired = MetaWireCodec.decodeInstant(wire.getAcquiredAt());
        Instant expires = MetaWireCodec.decodeInstant(wire.getExpiresAt());
        AnchorFence anchor;
        try {
            anchor = new AnchorFence(wire.getExecutionId(), wire.getOwnerId(), wire.getOwnerIncarnation(),
                    wire.getFencingToken(), acquired, expires);
        } catch (IllegalArgumentException malformed) {
            throw invalid("Invalid root recovery anchor receipt");
        }
        return new AnchorReceipt(receipt.getOperationId().toByteArray(), receipt.getIntentSha256().toByteArray(),
                receipt.getAppliedRevision(),
                MetaWireCodec.decodeInstant(receipt.getOriginalDeadline()), anchor,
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
        if (anchor == null || !AnchorIdentity.ROOT_RECOVERY_EXECUTION.equals(anchor.executionId())) {
            throw new IllegalArgumentException("Dedicated root recovery anchor required");
        }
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
        requireOperationId(operationId);
        Instant chosen = deadline.truncatedTo(ChronoUnit.MICROS);
        return RootRecoveryMutationRequest.newBuilder()
                .setRoute(route)
                .setOperationId(ByteString.copyFrom(operationId))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(chosen))
                .setOriginalAdminCertificateSha256(localLeaf)
                .setOriginalAdminEnrollmentRevision(administratorEnrollmentRevision);
    }

    private MutationResult mutate(RootRecoveryMutationRequest request, MetaCallDeadline workflow) {
        workflow.limit(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()));
        var response = unary(MUTATE, request, workflow);
        return switch (response.getResultCase()) {
            case ACTOR -> actorReceipt(request, response.getActor());
            case SCOPE -> scopeReceipt(request, response.getScope());
            case ANCHOR -> anchorReceipt(request, response.getAnchor());
            case SNAPSHOT -> snapshotReceipt(request, response.getSnapshot());
            case UNAVAILABLE -> new Unavailable(requireUnavailable(response.getUnavailable()));
            default -> throw invalid("Unexpected root recovery mutation result");
        };
    }

    private Resolution resolve(RootRecoveryMutationRequest original, Instant statusDeadline,
            MetaCallDeadline workflow) {
        Instant status = statusDeadline.truncatedTo(ChronoUnit.MICROS);
        workflow.limit(status);
        var request = ResolveRootRecoveryOperationRequest.newBuilder()
                .setOriginal(original).setStatusDeadline(MetaWireCodec.encodeInstant(status)).build();
        var response = unary(RESOLVE, request, workflow);
        return switch (response.getResultCase()) {
            case ACTOR -> actorReceipt(original, response.getActor());
            case SCOPE -> scopeReceipt(original, response.getScope());
            case ANCHOR -> anchorReceipt(original, response.getAnchor());
            case MISSING -> new Missing(requireMissing(response.getMissing(), original.getOperationId(),
                    original.getRoute().getDirectoryRevision()));
            case UNAVAILABLE -> new Unavailable(requireUnavailable(response.getUnavailable()));
            default -> throw invalid("Absent root recovery operation status");
        };
    }

    static RootRecoveryOperationMissing requireMissing(RootRecoveryOperationMissing missing, ByteString operationId,
            long directoryRevision) {
        // The root reconstructs the intent from the authenticated administrator at this ReadIndex.
        var applied = missing.getApplied();
        if (!missing.getOperationId().equals(operationId) || missing.getIntentSha256().size() != 32
                || isZero(missing.getIntentSha256()) || !missing.hasApplied()
                || !applied.hasTerm() || !applied.hasNodeId() || !applied.hasIndex()
                || Long.compareUnsigned(applied.getIndex(), directoryRevision) < 0) {
            throw invalid("Invalid root recovery absence observation");
        }
        return missing;
    }

    private static ActorReceipt actorReceipt(RootRecoveryMutationRequest request, RootActorMutationReceipt receipt) {
        boolean enroll = request.hasEnroll();
        if (!enroll && !request.hasRevoke()) throw invalid("Unexpected root actor receipt");
        byte[] expectedCertificate = enroll
                ? request.getEnroll().getCertificateSha256().toByteArray()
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
                MetaWireCodec.decodeInstant(receipt.getOriginalDeadline()),
                receipt.getCertificateSha256().toByteArray(), receipt.getActive());
    }

    private static ScopeReceipt scopeReceipt(RootRecoveryMutationRequest request,
            RootScopeProvisionReceipt receipt) {
        if (!request.hasProvisionScope() || !receipt.getOperationId().equals(request.getOperationId())
                || receipt.getIntentSha256().size() != 32 || isZero(receipt.getIntentSha256())
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline())
                || !receipt.hasProvisionedRoute()) {
            throw invalid("Root scope receipt does not bind the original operation");
        }
        ByteString expectedScope = switch (request.getProvisionScope().getPolicyCase()) {
            case COORDINATOR -> ByteString.copyFromUtf8("system/coordinator-registry/v1");
            case WORKER -> RootSnapshotSlotChecks.WORKER_SCOPE;
            case EXECUTION_OWNER -> RootSnapshotSlotChecks.EXECUTION_SCOPE;
            case SECURITY_SOURCE_PUBLICATION -> SourceBootstrapCodec.SOURCE_SCOPE;
            case SHUFFLE_CUSTODY -> RootSnapshotSlotChecks.SHUFFLE_SCOPE;
            default -> throw invalid("Absent scope provisioning policy");
        };
        ReadRoute provisioned = receipt.getProvisionedRoute();
        if (!provisioned.getClusterIncarnation().equals(request.getRoute().getClusterIncarnation())
                || !provisioned.getGroupId().equals(request.getRoute().getGroupId())
                || !provisioned.getScopeId().equals(expectedScope)
                || !provisioned.hasOwnerEpoch() || provisioned.getOwnerEpoch() != 1
                || !provisioned.hasDirectoryRevision()
                || provisioned.getDirectoryRevision() != receipt.getAppliedRevision()
                || !provisioned.hasAuthorityEpoch() || provisioned.getAuthorityEpoch() != 1) {
            throw invalid("Changed provisioned root scope route");
        }
        MetaRoute route = new MetaRoute(provisioned.getClusterIncarnation().toByteArray(),
                provisioned.getGroupId().toByteArray(), provisioned.getScopeId().toByteArray(),
                provisioned.getOwnerEpoch(), provisioned.getDirectoryRevision(), provisioned.getAuthorityEpoch());
        return new ScopeReceipt(receipt.getOperationId().toByteArray(), receipt.getIntentSha256().toByteArray(),
                receipt.getAppliedRevision(),
                MetaWireCodec.decodeInstant(receipt.getOriginalDeadline()), route);
    }

    static RootRecoveryUnavailableReason requireUnavailable(RootRecoveryUnavailable unavailable) {
        try {
            return MetaReasonChecks.rootRecoveryUnavailable(unavailable, "Unknown root recovery rejection");
        } catch (IllegalArgumentException malformed) {
            throw invalid(malformed.getMessage());
        }
    }

    private static void requireOperationId(byte[] operationId) {
        if (operationId == null || operationId.length == 0 || operationId.length > MAX_ID_BYTES) {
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
        AnchorIdentity.requireProcess(actor.getLogicalId(), actor.getProcessIncarnation());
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

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            MetaCallDeadline workflow) {
        MetaWireCodec.requireKnown(request);
        return MetaClient.unary(selected, method, request, MAX_FRAME, workflow);
    }
}
