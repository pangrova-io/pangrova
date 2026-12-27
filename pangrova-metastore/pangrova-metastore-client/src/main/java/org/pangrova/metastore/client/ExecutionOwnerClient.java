package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipRequest;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerRequest;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Direct exact owner operations through the one selected MetaClient; no partial production store adapter. */
@Internal
public final class ExecutionOwnerClient {
    private static final ByteString SCOPE = ByteString.copyFromUtf8("system/execution-owner/v1");
    private static final int MAX_FRAME = RegistryClient.MAX_CHANNEL_MESSAGE_BYTES;
    private static final Duration CAP = Duration.ofSeconds(10);
    private static final MethodDescriptor<ReadExecutionOwnershipRequest, ReadExecutionOwnershipResponse> READ =
            MetaWireCodec.boundedResponse(ExecutionOwnerServiceGrpc.getReadExecutionOwnershipMethod(),
                    ReadExecutionOwnershipResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ExecutionOwnerMutationRequest, ExecutionOwnerMutationResponse> MUTATE =
            MetaWireCodec.boundedResponse(ExecutionOwnerServiceGrpc.getMutateExecutionOwnerMethod(),
                    ExecutionOwnerMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ResolveExecutionOwnerRequest, ResolveExecutionOwnerResponse> RESOLVE =
            MetaWireCodec.boundedResponse(ExecutionOwnerServiceGrpc.getResolveExecutionOwnerMethod(),
                    ResolveExecutionOwnerResponse.parser(), MAX_FRAME);
    private final Channel selected;
    private final MetaRoute route;
    private final CoordinatorProcessFence owner;
    private final int maxAnchors;
    private final Map<String, ExecutionOwnerOperation> pending = new HashMap<>();

    ExecutionOwnerClient(Channel selected, MetaRoute route, CoordinatorProcessFence owner, int maxAnchors) {
        this.selected = Objects.requireNonNull(selected);
        this.route = Objects.requireNonNull(route);
        this.owner = MetaWireCodec.snapshot(owner, CoordinatorProcessFence.parser());
        this.maxAnchors = maxAnchors;
        CoordinatorMembershipIntentCodec.requireFence(this.owner);
        require(maxAnchors > 0 && MetaWireCodec.encodeRoute(route).getScopeId().equals(SCOPE),
                "Missing exact selected execution owner scope/bound");
    }

    boolean sharesSelectedCoordinator(Channel channel, CoordinatorProcessFence expectedOwner) {
        return selected == channel && owner.equals(expectedOwner);
    }

    boolean matches(MetaRoute expectedRoute, CoordinatorProcessFence expectedOwner, int expectedCap) {
        return route.equals(expectedRoute) && owner.equals(expectedOwner) && maxAnchors == expectedCap;
    }

    /** Recover an external-write reservation using this same selected authority and process. */
    public TaskWindowRecovery taskWindows() {
        return new TaskWindowRecovery(this, selected, MetaWireCodec.encodeRoute(route), owner);
    }

    /** Exact current persisted row, even expired/yielded; typed unavailable is not known absence. */
    public ReadExecutionOwnershipResponse read(String executionId, Instant deadline) {
        AnchorIdentity.requireOrdinaryExecution(executionId);
        var request = ReadExecutionOwnershipRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route)).setExecutionId(executionId)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline.truncatedTo(ChronoUnit.MICROS))).build();
        return unary(READ, request, MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()), response -> {
            switch (response.getResultCase()) {
                case OBSERVATION -> {
                    var observation = response.getObservation();
                    require(observation.getRoute().equals(request.getRoute())
                            && observation.getExecutionId().equals(executionId)
                            && observation.hasApplied() && observation.hasRetirementReady(),
                            "Wrong persisted ownership observation");
                    require(!observation.getRetirementReady()
                            || observation.hasOwner() && !observation.getOwner().getRetired(),
                            "Retirement readiness without an unretired owner");
                    requireApplied(observation.getApplied());
                    Instant observed = requireObserved(observation.getObservedAt(), request.getAbsoluteDeadline());
                    switch (observation.getValueCase()) {
                        case OWNER -> {
                            var persisted = observation.getOwner();
                            requirePersisted(persisted, executionId);
                            var anchor = persisted.getAnchor();
                            require(!MetaWireCodec.decodeInstant(anchor.getAcquiredAt()).isAfter(observed),
                                    "Ownership acquired after exact observed cut");
                            boolean live = MetaWireCodec.decodeInstant(anchor.getExpiresAt()).isAfter(observed);
                            require(!persisted.getRetired() || !live, "Retired ownership still live at observed cut");
                            require(!observation.getRetirementReady() || live,
                                    "Expired owner marked ready at observed cut");
                        }
                        case MISSING -> { }
                        default -> throw new IllegalArgumentException("Missing exact ownership status");
                    }
                }
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("Missing exact execution read");
            }
        });
    }

    /** Freeze one original typed operation and allow at most one submission. */
    public ExecutionOwnerOperation begin(ExecutionOwnerMutationRequest action, Instant originalDeadline) {
        action = MetaWireCodec.snapshot(action, ExecutionOwnerMutationRequest.parser());
        require(!action.hasRoute() && !action.hasOwner() && !action.hasAbsoluteDeadline()
                && action.getIntentSha256().isEmpty(), "Expected a new unbound execution action, not an old intent");
        var draft = action.toBuilder().setRoute(MetaWireCodec.encodeRoute(route)).setOwner(owner)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(originalDeadline.truncatedTo(ChronoUnit.MICROS)))
                .clearIntentSha256().build();
        var original = draft.toBuilder().setIntentSha256(ExecutionOwnerIntentCodec.digest(draft)).build();
        requireOriginal(original);
        return new ExecutionOwnerOperation(this, original);
    }

    /** Local bounded suppression only, never an ownership or missing-receipt authority. */
    synchronized void claim(ExecutionOwnerOperation operation, String execution) {
        if (pending.containsKey(execution) || pending.size() >= maxAnchors
                || (execution.isEmpty() ? !pending.isEmpty() : pending.containsKey(""))) {
            throw new IllegalStateException(
                    "Original execution operation still unresolved or local pending bound reached");
        }
        pending.put(execution, operation);
    }

    synchronized void releaseClaim(ExecutionOwnerOperation operation, String execution) {
        if (!pending.remove(execution, operation)) {
            throw new IllegalStateException("Different original pending operation");
        }
    }

    ExecutionOwnerMutationResponse mutate(ExecutionOwnerMutationRequest original) {
        requireOriginal(original);
        Instant absolute = MetaWireCodec.decodeInstant(original.getAbsoluteDeadline());
        return unary(MUTATE, original, absolute, response -> {
            switch (response.getResultCase()) {
                case RECEIPT -> requireReceipt(original, response.getReceipt());
                case REJECTED -> MetaReasonChecks.executionOwnerRejection(response.getRejected(), original,
                        "Unknown execution rejection");
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("Missing execution mutation result");
            }
        });
    }

    ResolveExecutionOwnerResponse resolve(ExecutionOwnerMutationRequest original, Instant statusDeadline) {
        requireOriginal(original);
        var request = ResolveExecutionOwnerRequest.newBuilder().setOriginal(original)
                .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline.truncatedTo(ChronoUnit.MICROS))).build();
        return unary(RESOLVE, request, MetaWireCodec.decodeInstant(request.getStatusDeadline()), response -> {
            switch (response.getResultCase()) {
                case RECEIPT -> requireReceipt(original, response.getReceipt());
                case MISSING -> {
                    var missing = response.getMissing();
                    require(missing.getOperationId().equals(original.getOperationId())
                            && CoordinatorMembershipIntentCodec.digestEquals(missing.getIntentSha256(),
                                    original.getIntentSha256()), "Different original execution operation");
                    requireApplied(missing.getApplied());
                    requireObserved(missing.getObservedAt(), request.getStatusDeadline());
                }
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("Missing execution resolve result");
            }
        });
    }

    private void requireOriginal(ExecutionOwnerMutationRequest request) {
        require(request.getRoute().equals(MetaWireCodec.encodeRoute(route))
                && request.getOwner().equals(owner)
                && CoordinatorMembershipIntentCodec.digestEquals(request.getIntentSha256(),
                        ExecutionOwnerIntentCodec.digest(request)), "Foreign or changed exact execution intent");
        if (request.hasClaimExpired()) {
            long count = Integer.toUnsignedLong(request.getClaimExpired().getMaxBatch());
            require(count > 0 && count <= maxAnchors, "Expired claim exceeds selected local response bound");
        }
    }

    private void requireReceipt(ExecutionOwnerMutationRequest original, ExecutionOwnerMutationReceipt receipt) {
        require(receipt.getOperationId().equals(original.getOperationId())
                && CoordinatorMembershipIntentCodec.digestEquals(receipt.getIntentSha256(), original.getIntentSha256())
                && receipt.getOriginalDeadline().equals(original.getAbsoluteDeadline())
                && receipt.hasAppliedRevision() && receipt.getAppliedRevision() != 0
                && Long.compareUnsigned(receipt.getAppliedRevision(), route.directoryRevision()) >= 0
                && receipt.hasOwner() && receipt.getOwner().equals(owner), "Foreign exact execution receipt");
        if (original.hasRenewOwned()) {
            if (receipt.hasOwnedLeaseCapacity()) return;
            require(receipt.hasRenewedOwned(), "Unexpected atomic renewal result");
            requireBulkRoster(receipt.getRenewedOwned().getAnchorsList(), maxAnchors, 0);
            return;
        }
        if (original.hasYieldOwned()) {
            if (receipt.hasOwnedLeaseCapacity()) return;
            require(receipt.hasYieldedOwned() && receipt.getYieldedOwned().hasCount()
                    && Integer.toUnsignedLong(receipt.getYieldedOwned().getCount()) <= maxAnchors,
                    "Missing or oversized atomic yield result");
            return;
        }
        if (original.hasClaimExpired()) {
            require(receipt.hasClaimedExpired(), "Unexpected expired claim result");
            requireBulkRoster(receipt.getClaimedExpired().getAnchorsList(),
                    original.getClaimExpired().getMaxBatch(), original.getClaimExpired().getLeaseMillis());
            return;
        }
        require(receipt.hasAnchor(), "Missing exact individual execution receipt");
        var persisted = receipt.getAnchor();
        var anchor = persisted.getAnchor();
        requirePersisted(persisted, original.getExecutionId());
        require(persisted.getRetired() == original.hasRetireOwner(), "Inconsistent execution retirement receipt");
        requireOwn(anchor);
        var acquired = MetaWireCodec.decodeInstant(anchor.getAcquiredAt());
        var expires = MetaWireCodec.decodeInstant(anchor.getExpiresAt());
        switch (original.getActionCase()) {
            case ACQUIRE_FRESH -> require(persisted.getVersion() == 1 && persisted.getRecoveryDrainState() == 0
                    && expires.equals(acquired.plusMillis(original.getAcquireFresh().getLeaseMillis())),
                    "Different fresh execution receipt");
            case REPLACE_EXPIRED -> {
                var old = original.getReplaceExpired().getExpected();
                require(old.getVersion() < Long.MAX_VALUE && persisted.getVersion() == old.getVersion() + 1
                        && anchor.getFencingToken() > old.getFencingToken() && persisted.getRecoveryDrainState() == 1
                        && expires.equals(acquired.plusMillis(original.getReplaceExpired().getLeaseMillis())),
                        "Different exact replacement receipt");
            }
            case YIELD_OWNER, RETIRE_OWNER -> {
                var old = original.hasRetireOwner()
                        ? original.getRetireOwner().getExpected() : original.getYieldOwner().getExpected();
                require(old.getVersion() < Long.MAX_VALUE && persisted.getVersion() == old.getVersion() + 1
                        && anchor.getFencingToken() == old.getFencingToken()
                        && anchor.getOwnerId().equals(old.getOwnerId())
                        && anchor.getOwnerIncarnation().equals(old.getOwnerIncarnation())
                        && !expires.isAfter(Instant.now()), "Different exact released owner");
            }
            default -> throw new IllegalArgumentException("Unexpected individual execution action");
        }
    }

    private void requireBulkRoster(List<CurrentExecutionAnchor> anchors, int bound, long claimLeaseMillis) {
        require(anchors.size() <= bound && anchors.size() <= maxAnchors, "Oversized atomic owner roster");
        ByteString previous = null;
        Instant commonExpiry = null;
        var tokens = new HashSet<Long>();
        for (var anchor : anchors) {
            requireAnchor(anchor, anchor.getExecutionId());
            requireOwn(anchor);
            var acquired = MetaWireCodec.decodeInstant(anchor.getAcquiredAt());
            var expires = MetaWireCodec.decodeInstant(anchor.getExpiresAt());
            ByteString id = ByteString.copyFromUtf8(anchor.getExecutionId());
            require(tokens.add(anchor.getFencingToken()) && expires.isAfter(acquired)
                    && (commonExpiry == null || commonExpiry.equals(expires))
                    && (claimLeaseMillis == 0 || expires.equals(acquired.plusMillis(claimLeaseMillis)))
                    && (previous == null || ByteString.unsignedLexicographicalComparator()
                            .compare(previous, id) < 0), "Different atomic roster, token or grant expiry");
            previous = id;
            commonExpiry = expires;
        }
    }

    private void requireOwn(CurrentExecutionAnchor anchor) {
        require(anchor.getOwnerId().equals(owner.getIdentity().getCoordinatorId())
                && anchor.getOwnerIncarnation().equals(owner.getIdentity().getIncarnation()), "Foreign receipt owner");
    }

    private static void requirePersisted(PersistedExecutionOwnership value, String executionId) {
        require(value.hasAnchor() && value.hasVersion() && value.getVersion() > 0 && value.hasRecoveryDrainState()
                && value.hasRetired() && (!value.getRetired() || value.getVersion() > 1)
                && value.getRecoveryDrainState() >= 0 && value.getRecoveryDrainState() <= 2,
                "Missing exact persisted ownership fields");
        requireAnchor(value.getAnchor(), executionId);
    }

    private static void requireAnchor(CurrentExecutionAnchor anchor, String executionId) {
        AnchorIdentity.requireOrdinaryExecution(executionId);
        AnchorIdentity.requireProcess(anchor.getOwnerId(), anchor.getOwnerIncarnation());
        var acquired = MetaWireCodec.decodeInstant(anchor.getAcquiredAt());
        var expiry = MetaWireCodec.decodeInstant(anchor.getExpiresAt());
        ExecutionOwnerIntentCodec.requireMicros(acquired);
        ExecutionOwnerIntentCodec.requireMicros(expiry);
        require(anchor.getExecutionId().equals(executionId) && anchor.hasFencingToken() && anchor.getFencingToken() > 0
                && !expiry.isBefore(acquired), "Different exact persisted execution");
    }

    void requireApplied(org.pangrova.protocol.meta.v1.RaftLogId log) {
        MetaWireCodec.requireLog(log);
        require(log.getIndex() != 0 && Long.compareUnsigned(log.getIndex(), route.directoryRevision()) >= 0,
                "Missing or regressed actual persisted execution revision");
    }

    static Instant requireObserved(AnchorInstant observed, AnchorInstant deadline) {
        var time = MetaWireCodec.decodeInstant(observed);
        ExecutionOwnerIntentCodec.requireMicros(time);
        require(!time.isAfter(Instant.now()) && time.isBefore(MetaWireCodec.decodeInstant(deadline)),
                "Future or expired exact ownership observation");
        return time;
    }

    private static void requireUnavailable(CurrentAnchorUnavailable unavailable) {
        MetaReasonChecks.currentAnchorUnavailable(unavailable,
                "Unknown exact execution authority unavailable reason");
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request, Instant absolute,
            Consumer<S> validation) {
        return MetaUnaryInvoker.invoke(selected, method, request, absolute, CAP,
                "Invalid exact execution owner result", validation);
    }
}
