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
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWork;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.LeadershipPurpose;
import org.pangrova.protocol.meta.v1.LeadershipTerm;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipRequest;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ReadLeadershipTermRequest;
import org.pangrova.protocol.meta.v1.ReadLeadershipTermResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerRequest;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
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
    // ExecutionOwnerTransport accepts ORDINARY_WIRE_BYTES for both the mutation and its status lookup.
    private static final int MAX_REQUEST_BYTES = 16 * 1024;
    private static final AnchorInstant MAX_STATUS_DEADLINE =
            MetaWireCodec.encodeInstant(Instant.MAX.truncatedTo(ChronoUnit.MICROS));
    private static final Duration CAP = Duration.ofSeconds(10);
    private static final MethodDescriptor<ReadExecutionOwnershipRequest, ReadExecutionOwnershipResponse> READ =
            MetaWireCodec.boundedResponse(ExecutionOwnerServiceGrpc.getReadExecutionOwnershipMethod(),
                    ReadExecutionOwnershipResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadLeadershipTermRequest, ReadLeadershipTermResponse> READ_TERM =
            MetaWireCodec.boundedResponse(ExecutionOwnerServiceGrpc.getReadLeadershipTermMethod(),
                    ReadLeadershipTermResponse.parser(), MAX_FRAME);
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

    // Each leadership purpose owns a distinct pending slot, independent of anchor renewals.
    private record TermKey(LeadershipPurpose purpose, ByteString tableId) {
        static TermKey of(ExecutionOwnerOperation operation) {
            var request = operation.original();
            return new TermKey(ExecutionOwnerIntentCodec.purpose(request),
                    ExecutionOwnerIntentCodec.target(request).getTableId());
        }
    }

    private final Map<TermKey, ExecutionOwnerOperation> pendingTerms = new HashMap<>();
    private ExecutionOwnerOperation pendingQuality;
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

    boolean sharesSelectedCoordinator(Channel channel, MetaRoute registry, CoordinatorProcessFence expectedOwner) {
        return selected == channel && owner.equals(expectedOwner)
                && Arrays.equals(route.clusterIncarnation(), registry.clusterIncarnation())
                && Arrays.equals(route.groupId(), registry.groupId());
    }

    boolean matches(MetaRoute expectedRoute, CoordinatorProcessFence expectedOwner, int expectedCap) {
        return route.equals(expectedRoute) && owner.equals(expectedOwner) && maxAnchors == expectedCap;
    }

    /** Validate the exact execution permit tenant before admitting work or looking up a replay. */
    public static void requireTenantId(String tenantId) {
        ExecutionOwnerIntentCodec.tenantIdBytes(tenantId);
    }

    /** Open, reserve or recover external writes on this selected authority and process. */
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
                    require(!observation.getResumableShuffle() || observation.hasOwner()
                            && !observation.getOwner().getRetired() && observation.getOwner().hasQueryTenant()
                            && !observation.getOwner().getQueryTenant().isBlank()
                            && (!observation.getOwner().hasCoordinatorWork()
                            || observation.getOwner().getCoordinatorWork().getExited()),
                            "Shuffle recovery requires an unretired, drained SQL owner");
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
                            require(!observation.getResumableShuffle() || !live,
                                    "Live owner marked eligible for Shuffle recovery");
                            require(!observation.getRetirementReady() || live,
                                    "Expired owner marked ready at observed cut");
                            require(!observation.getRetirementReady() || !persisted.hasCoordinatorWork()
                                    || persisted.getCoordinatorWork().getExited(),
                                    "Coordinator work still active at retirement cut");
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

    /** An expired or released term remains visible. An absent result is distinct from unavailable. */
    public ReadLeadershipTermResponse readLeadershipTerm(LeadershipPurpose purpose, Instant deadline) {
        ExecutionOwnerIntentCodec.requirePurpose(purpose);
        require(purpose != LeadershipPurpose.TABLE_MAINTENANCE, "Table maintenance requires a stable table ID");
        return readTerm(purpose, ByteString.EMPTY, deadline);
    }

    public ReadLeadershipTermResponse readTableTerm(ByteString tableId, Instant deadline) {
        tableId = MetaWireCodec.snapshot(tableId);
        ExecutionOwnerIntentCodec.requireUuid(tableId);
        return readTerm(LeadershipPurpose.TABLE_MAINTENANCE, tableId, deadline);
    }

    private ReadLeadershipTermResponse readTerm(LeadershipPurpose purpose, ByteString tableId, Instant deadline) {
        var request = ReadLeadershipTermRequest.newBuilder().setPurpose(purpose).setTableId(tableId)
                .setRoute(MetaWireCodec.encodeRoute(route))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline.truncatedTo(ChronoUnit.MICROS))).build();
        return unary(READ_TERM, request, MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()), response -> {
            switch (response.getResultCase()) {
                case OBSERVATION -> {
                    var cut = response.getObservation();
                    require(cut.getPurpose() == purpose && tableId.equals(cut.getTableId())
                            && cut.getRoute().equals(request.getRoute())
                            && cut.hasObservedAt() && cut.hasApplied(),
                            "Wrong leadership observation");
                    requireApplied(cut.getApplied());
                    Instant observed = requireObserved(cut.getObservedAt(), request.getAbsoluteDeadline());
                    if (cut.hasTerm()) {
                        var acquired = requireTerm(cut.getTerm(), cut.getApplied().getIndex(), purpose);
                        require(tableId.equals(cut.getTerm().getTable().getTableId()), "Changed leadership table");
                        require(!acquired.isAfter(observed), "Leadership acquired after observed cut");
                    } else {
                        require(cut.hasMissing(), "Missing leadership observation outcome");
                    }
                }
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("Missing leadership read result");
            }
        });
    }

    private static Instant requireTerm(LeadershipTerm term, long applied, LeadershipPurpose purpose) {
        require(term.getPurpose() == purpose, "Changed leadership purpose");
        ExecutionOwnerIntentCodec.requireTarget(purpose, term.hasTable(), term.getTable());
        require(term.hasHolder() && term.hasEpoch() && term.getEpoch() > 0
                && Long.compareUnsigned(term.getEpoch(), applied) <= 0
                && term.hasAcquiredAt() && term.hasExpiresAt() && term.hasReleased(), "Incomplete leadership term");
        CoordinatorMembershipIntentCodec.requireFence(term.getHolder());
        Instant acquired = MetaWireCodec.decodeInstant(term.getAcquiredAt());
        Instant expires = MetaWireCodec.decodeInstant(term.getExpiresAt());
        ExecutionOwnerIntentCodec.requireMicros(acquired);
        ExecutionOwnerIntentCodec.requireMicros(expires);
        require(acquired.isBefore(expires), "Empty leadership term");
        return acquired;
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
        // Reserve the outer framing and the widest representable status time before admitting this intent.
        requireRequestSize(statusRequest(original, MAX_STATUS_DEADLINE));
        return new ExecutionOwnerOperation(this, original);
    }

    /** Local bounded suppression only, never an ownership or missing-receipt authority. */
    synchronized void claim(ExecutionOwnerOperation operation, String execution) {
        if (operation.isQualityRecovery()) {
            if (pendingQuality != null) throw new IllegalStateException("Original recovery page unresolved");
            pendingQuality = operation;
            return;
        }
        if (operation.isLeadership()) {
            var key = TermKey.of(operation);
            if (!key.tableId().isEmpty()
                    && pendingTerms.keySet().stream().filter(k -> !k.tableId().isEmpty()).count() >= maxAnchors) {
                throw new IllegalStateException("Too many unresolved table terms");
            }
            if (pendingTerms.putIfAbsent(key, operation) != null) {
                throw new IllegalStateException("Original leadership term still unresolved");
            }
            return;
        }
        if (pending.containsKey(execution) || !canClaim(operation, execution)) {
            throw new IllegalStateException(
                    "Original execution operation still unresolved or local pending bound reached");
        }
        pending.put(execution, operation);
    }

    // Work markers and Shuffle seals do not transfer ownership. Keep renewals live
    // while awaiting an exact receipt. The server checks the original owner version at apply.
    // Inspect immutable action tags only, without acquiring another operation's lock.
    private boolean canClaim(ExecutionOwnerOperation operation, String execution) {
        if (execution.isEmpty()) {
            return pending.isEmpty() || operation.isRenewal()
                    && pending.values().stream().allMatch(ExecutionOwnerOperation::allowsRenewal);
        }
        var bulk = pending.get("");
        if (bulk == null) return pending.size() < maxAnchors;
        return bulk.isRenewal() && operation.allowsRenewal() && pending.size() - 1 < maxAnchors;
    }

    synchronized void releaseClaim(ExecutionOwnerOperation operation, String execution) {
        if (operation.isQualityRecovery()) {
            if (pendingQuality != operation) throw new IllegalStateException("Different recovery page");
            pendingQuality = null;
            return;
        }
        if (operation.isLeadership()) {
            if (!pendingTerms.remove(TermKey.of(operation), operation)) {
                throw new IllegalStateException("Different original leadership operation");
            }
            return;
        }
        if (!pending.remove(execution, operation)) {
            throw new IllegalStateException("Different original pending operation");
        }
    }

    ExecutionOwnerMutationResponse mutate(ExecutionOwnerMutationRequest original, Runnable onDispatch) {
        requireOriginal(original);
        Instant absolute = MetaWireCodec.decodeInstant(original.getAbsoluteDeadline());
        return unary(MUTATE, original, absolute, onDispatch, response -> {
            switch (response.getResultCase()) {
                case RECEIPT -> requireReceipt(original, response.getReceipt());
                case SCHEDULED_QUALITY_SCAN -> ScheduledQualityRecoveryCodec.requireScan(
                        original, response.getScheduledQualityScan());
                case REJECTED -> MetaReasonChecks.executionOwnerRejection(response.getRejected(), original,
                        "Unknown execution rejection");
                case UNAVAILABLE -> requireUnavailable(response.getUnavailable());
                default -> throw new IllegalArgumentException("Missing execution mutation result");
            }
        });
    }

    ResolveExecutionOwnerResponse resolve(ExecutionOwnerMutationRequest original, Instant statusDeadline) {
        requireOriginal(original);
        var request = statusRequest(original,
                MetaWireCodec.encodeInstant(statusDeadline.truncatedTo(ChronoUnit.MICROS)));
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

    private static ResolveExecutionOwnerRequest statusRequest(ExecutionOwnerMutationRequest original,
            AnchorInstant deadline) {
        return ResolveExecutionOwnerRequest.newBuilder().setOriginal(original).setStatusDeadline(deadline).build();
    }

    private static void requireRequestSize(Message request) {
        int size = request.getSerializedSize();
        require(size >= 0 && size <= MAX_REQUEST_BYTES, "Execution owner request exceeds method bound");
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
        boolean tenantGrant = original.hasAcquireQualityRead() || original.getAcquireFresh().hasTenantPermit();
        require(tenantGrant == receipt.hasPublicationRevision()
                && (!tenantGrant || (receipt.getPublicationRevision() >= 0
                        && Long.compareUnsigned(receipt.getPublicationRevision(), receipt.getAppliedRevision()) < 0)),
                "Invalid original query publication revision");
        if (original.hasSealShuffle()) {
            // The checked intent commits to the execution and the complete predecessor.
            // Explicit false proves no scope. Absence never authorizes cleanup.
            require(receipt.hasShuffleSealed() && receipt.getShuffleSealed().hasHasScope(),
                    "Missing exact Shuffle seal result");
            return;
        }
        if (original.hasCloseExpiredScheduledQuality()) {
            ScheduledQualityRecoveryCodec.requirePage(original, receipt);
            return;
        }
        if (ExecutionOwnerIntentCodec.leadership(original)) {
            requireLeadershipReceipt(original, receipt);
            return;
        }
        if (original.hasRenewOwned()) {
            if (receipt.hasOwnedLeaseCapacity()) return;
            require(receipt.hasRenewedOwned(), "Unexpected atomic renewal result");
            requireBulkRoster(original, receipt.getRenewedOwned().getAnchorsList());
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
            requireBulkRoster(original, receipt.getClaimedExpired().getAnchorsList());
            return;
        }
        require(receipt.hasAnchor(), "Missing exact individual execution receipt");
        requireIndividualReceipt(original, receipt.getAnchor());
    }

    private static void requireLeadershipReceipt(ExecutionOwnerMutationRequest original,
            ExecutionOwnerMutationReceipt receipt) {
        require(receipt.hasLeadership(), "Missing exact leadership receipt");
        var term = receipt.getLeadership();
        require(ExecutionOwnerIntentCodec.target(original).equals(term.getTable()), "Wrong original table attempt");
        Instant acquired = requireTerm(term, receipt.getAppliedRevision(), ExecutionOwnerIntentCodec.purpose(original));
        require(acquired.isBefore(MetaWireCodec.decodeInstant(original.getAbsoluteDeadline())),
                "Leadership acquired after original deadline");
        long epoch = switch (original.getActionCase()) {
            case ACQUIRE_LEADERSHIP -> receipt.getAppliedRevision();
            case RENEW_LEADERSHIP -> original.getRenewLeadership().getEpoch();
            case RELEASE_LEADERSHIP -> original.getReleaseLeadership().getEpoch();
            default -> throw new IllegalArgumentException("Unexpected leadership receipt");
        };
        require(term.getHolder().equals(original.getOwner()) && term.getEpoch() == epoch
                && term.getReleased() == original.hasReleaseLeadership(), "Changed leadership authority");
    }

    private void requireIndividualReceipt(ExecutionOwnerMutationRequest original,
            PersistedExecutionOwnership persisted) {
        var anchor = persisted.getAnchor();
        requirePersisted(persisted, original.getExecutionId());
        require(persisted.getRetired() == (original.hasRetireOwner() || original.hasRecoverCoordinatorWork()),
                "Inconsistent execution retirement receipt");
        requireOwn(anchor);
        var acquired = MetaWireCodec.decodeInstant(anchor.getAcquiredAt());
        var expires = MetaWireCodec.decodeInstant(anchor.getExpiresAt());
        switch (original.getActionCase()) {
            case ACQUIRE_FRESH, ACQUIRE_QUALITY_READ -> requireFresh(original, persisted, acquired, expires);
            case REPLACE_EXPIRED -> {
                var old = original.getReplaceExpired().getExpected();
                require(old.getVersion() < Long.MAX_VALUE && persisted.getVersion() == old.getVersion() + 1
                        && anchor.getFencingToken() > old.getFencingToken() && persisted.getRecoveryDrainState() == 1
                        && expires.equals(acquired.plusMillis(original.getReplaceExpired().getLeaseMillis())),
                        "Different exact replacement receipt");
                if (persisted.hasCoordinatorWork()) {
                    requireWorkGrant(persisted.getCoordinatorWork(), old.getFencingToken(), old.getOwnerIncarnation());
                }
            }
            case RECOVER_COORDINATOR_WORK -> {
                var action = original.getRecoverCoordinatorWork();
                var old = action.getExpected();
                var work = persisted.getCoordinatorWork();
                require(old.getVersion() < Long.MAX_VALUE && persisted.getVersion() == old.getVersion() + 1
                        && anchor.getFencingToken() > old.getFencingToken() && persisted.getRecoveryDrainState() == 2
                        && expires.equals(acquired) && persisted.hasQueryTenant() && persisted.hasCoordinatorWork()
                        && work.getExited() && work.getToken() == old.getFencingToken()
                        && work.getDomainId().equals(action.getDomainId())
                        && work.getIncarnationId().equals(old.getOwnerIncarnation()),
                        "Different recovered Coordinator reservation");
            }
            case YIELD_OWNER, RETIRE_OWNER -> {
                var old = original.hasRetireOwner()
                        ? original.getRetireOwner().getExpected() : original.getYieldOwner().getExpected();
                requireSameGrant(old, persisted);
                require(!expires.isAfter(Instant.now()), "Different exact released owner");
            }
            case RESERVE_COORDINATOR_WORK, EXIT_COORDINATOR_WORK -> {
                var action = original.hasExitCoordinatorWork()
                        ? original.getExitCoordinatorWork() : original.getReserveCoordinatorWork();
                requireSameGrant(action.getExpected(), persisted);
                var work = persisted.getCoordinatorWork();
                // A historical receipt can arrive after expiry. Only reserve needs a positive lease interval.
                require(persisted.hasCoordinatorWork() && persisted.getRecoveryDrainState() == 0
                        && work.getToken() == anchor.getFencingToken()
                        && work.getDomainId().equals(action.getDomainId())
                        && work.getExited() == original.hasExitCoordinatorWork()
                        && (work.getExited() || expires.isAfter(acquired)), "Different exact Coordinator work");
            }
            default -> throw new IllegalArgumentException("Unexpected individual execution action");
        }
    }

    private static void requireFresh(ExecutionOwnerMutationRequest original, PersistedExecutionOwnership persisted,
            Instant acquired, Instant expires) {
        long lease;
        if (original.hasAcquireQualityRead()) {
            var read = original.getAcquireQualityRead();
            var parent = persisted.getQualityParent();
            require(persisted.hasQualityParent() && parent.getExecutionId().equals(read.getParentExecutionId())
                    && parent.getFencingToken() == read.getParentFencingToken()
                    && persisted.getQueryTenant().equals(read.getTenantId()),
                    "Different quality read parent or tenant");
            lease = read.getLeaseMillis();
        } else {
            var fresh = original.getAcquireFresh();
            require(!persisted.hasQualityParent() && fresh.hasTenantPermit() == persisted.hasQueryTenant()
                    && fresh.getTenantPermit().getTenantId().equals(persisted.getQueryTenant()),
                    "Different fresh execution tenant permit");
            lease = fresh.getLeaseMillis();
        }
        require(persisted.getVersion() == 1 && persisted.getRecoveryDrainState() == 0
                && !persisted.hasCoordinatorWork() && expires.equals(acquired.plusMillis(lease)),
                "Different fresh execution receipt");
    }

    private static void requireSameGrant(ExecutionExpectedOwner old, PersistedExecutionOwnership persisted) {
        var anchor = persisted.getAnchor();
        require(old.getVersion() < Long.MAX_VALUE && persisted.getVersion() == old.getVersion() + 1
                && anchor.getFencingToken() == old.getFencingToken()
                && anchor.getOwnerId().equals(old.getOwnerId())
                && anchor.getOwnerIncarnation().equals(old.getOwnerIncarnation()), "Different exact execution grant");
    }

    private void requireBulkRoster(ExecutionOwnerMutationRequest original, List<CurrentExecutionAnchor> anchors) {
        boolean renewal = original.hasRenewOwned();
        int bound = renewal ? maxAnchors : original.getClaimExpired().getMaxBatch();
        require(anchors.size() <= bound && anchors.size() <= maxAnchors, "Oversized atomic owner roster");
        long leaseMillis = renewal ? original.getRenewOwned().getLeaseMillis()
                : original.getClaimExpired().getLeaseMillis();
        Instant deadline = MetaWireCodec.decodeInstant(original.getAbsoluteDeadline());
        ByteString previous = null;
        Instant commonExpiry = null;
        var tokens = new HashSet<Long>();
        for (var anchor : anchors) {
            requireAnchor(anchor, anchor.getExecutionId());
            requireOwn(anchor);
            var acquired = MetaWireCodec.decodeInstant(anchor.getAcquiredAt());
            var expires = MetaWireCodec.decodeInstant(anchor.getExpiresAt());
            // A renewal preserves acquisition and sets expiry from its apply time. A delayed receipt
            // may already be expired, so compare to the original command deadline even during lookup.
            if (renewal) {
                Instant applied = expires.minusMillis(leaseMillis);
                require(!applied.isBefore(acquired) && applied.isBefore(deadline), "Invalid renewal apply time");
            }
            ByteString id = ByteString.copyFromUtf8(anchor.getExecutionId());
            require(tokens.add(anchor.getFencingToken()) && expires.isAfter(acquired)
                    && (commonExpiry == null || commonExpiry.equals(expires))
                    && (renewal || expires.equals(acquired.plusMillis(leaseMillis)))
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
        var anchor = value.getAnchor();
        requireAnchor(anchor, executionId);
        requireQueryBinding(value, anchor);
        if (!value.hasCoordinatorWork()) return;
        var work = value.getCoordinatorWork();
        ExecutionOwnerIntentCodec.requireWorkDomain(work.getDomainId());
        AnchorIdentity.requireProcess(anchor.getOwnerId(), work.getIncarnationId());
        require(work.hasToken() && work.getToken() > 0 && work.hasExited() && value.getVersion() > 1,
                "Invalid persisted Coordinator work");
        requireWorkGrant(work, anchor.getFencingToken(), anchor.getOwnerIncarnation());
        require(work.getExited()
                || (value.hasQueryTenant() && !value.getRetired() && value.getRecoveryDrainState() == 0),
                "Active Coordinator work requires a charged execution outside recovery");
    }

    private static void requireQueryBinding(PersistedExecutionOwnership value, CurrentExecutionAnchor anchor) {
        if (value.hasQueryTenant()) requireTenantId(value.getQueryTenant());
        if (value.hasQualityParent()) {
            var parent = value.getQualityParent();
            ExecutionOwnerIntentCodec.requireQualityParent(
                    anchor.getExecutionId(), parent.getExecutionId(), parent.getFencingToken());
            require(value.hasQueryTenant() && parent.getFencingToken() < anchor.getFencingToken()
                    && !value.hasCoordinatorWork(), "Invalid original quality read ownership");
        }
    }

    private static void requireWorkGrant(ExecutionCoordinatorWork work, long token, String incarnation) {
        // A replacement can retain an earlier marker only once the original process has exited.
        require(work.getToken() == token ? work.getIncarnationId().equals(incarnation)
                : work.getToken() < token && work.getExited(), "Coordinator work does not match execution grant");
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
        return unary(method, request, absolute, () -> {}, validation);
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request, Instant absolute,
            Runnable onDispatch, Consumer<S> validation) {
        requireRequestSize(request);
        return MetaUnaryInvoker.invoke(selected, method, request, MetaCallDeadline.start(absolute, CAP), onDispatch,
                "Invalid exact execution owner result", validation);
    }
}
