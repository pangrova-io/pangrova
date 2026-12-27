package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.ExecutionOwnerClient;
import org.pangrova.metastore.client.ExecutionOwnerOperation;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.persistence.query.api.exception.TenantCapacityExceededException;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionClaimExpired;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.ExecutionRenewOwned;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwned;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Sole Meta-backed Coordinator execution-owner store in Meta mode.
 * MetaServer's ExecutionOwnerService commits individual fencing tokens, lease duration,
 * bounded ownership, global budget occupancy and optional tenant permits together.
 * There is no PostgreSQL execution-anchor fallback.
 */
@ThreadSafe
final class MetaExecutionAnchorStore implements ExecutionAnchorStore {
    private static final Logger LOG = LoggerFactory.getLogger(MetaExecutionAnchorStore.class);
    private final ExecutionRosterGate roster = new ExecutionRosterGate();
    private static final Duration STATUS_BUDGET = Duration.ofSeconds(5);

    record Authority(ExecutionOwnerClient client, CoordinatorProcessFence fence,
            Optional<CoordinatorMembershipSession> membership, Runnable requireReady) {
        Authority {
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(fence, "fence");
            Objects.requireNonNull(membership, "membership");
            Objects.requireNonNull(requireReady, "requireReady");
        }
    }

    private final Supplier<Authority> authority;
    private final int maxAnchors;
    private final MetaCoordinatorWork coordinatorWork;
    private volatile Authority selected;
    // Local suppression only. Never infer a committed operation from a current-owner read.
    private final Set<String> granting = new HashSet<>();
    private final Map<String, ExecutionOwnerOperation> unresolved = new LinkedHashMap<>();
    private final Map<String, Withheld> withheld = new LinkedHashMap<>();

    private enum Release {
        YIELD, RETIRE, LOCALLY_DRAINED, RECOVERED_RETIRE;

        boolean canDefer() { return this == RETIRE || this == LOCALLY_DRAINED; }
    }

    private record ConditionalRelease(Release action, long version, int drainState) {}

    // Only a fresh grant never delivered to the caller or a locally completed grant carries
    // release intent. An undelivered takeover may still own predecessor work.
    private record Withheld(long revision, ExecutionAnchor grant, Optional<ConditionalRelease> release) {
        static Withheld pending(long revision, PersistedExecutionOwnership owner, Release action) {
            var cleanup = new ConditionalRelease(action, owner.getVersion(), owner.getRecoveryDrainState());
            return new Withheld(revision, anchor(owner.getAnchor()), Optional.of(cleanup));
        }

        boolean canCheck(ExecutionAnchor renewed, long renewalRevision) {
            return renewed != null && release.isPresent() && Long.compareUnsigned(renewalRevision, revision) > 0
                    && sameGrant(grant, renewed);
        }
    }

    private record ReleaseCheck(Withheld pending, ExecutionAnchor renewed) {}

    private static boolean sameGrant(ExecutionAnchor before, ExecutionAnchor after) {
        return before.executionId().equals(after.executionId()) && before.ownerId().equals(after.ownerId())
                && before.ownerIncarnation().equals(after.ownerIncarnation())
                && before.fencingToken() == after.fencingToken() && before.acquiredAt().equals(after.acquiredAt());
    }

    MetaExecutionAnchorStore(Supplier<Authority> authority, int maxAnchors, ProcessIncarnationStore.Identity process) {
        this.authority = Objects.requireNonNull(authority, "authority");
        this.coordinatorWork = new MetaCoordinatorWork(process);
        if (maxAnchors <= 0) throw new IllegalArgumentException("Invalid Meta execution anchor bound");
        this.maxAnchors = maxAnchors;
    }

    @Override
    public Optional<ExecutionAnchor> tryAcquire(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration) {
        return roster.shared((absolute, budget) -> {
            requireIdentity(executionId, ownerId, ownerIncarnation, leaseDuration);
            Authority current = authority();
            requireReady(current, budget);
            requireOwnProcess(current, ownerId, ownerIncarnation);
            requireSettled(executionId);
            var observed = readPersisted(current, executionId, absolute);
            requireReady(current, budget);
            requireSettled(executionId);
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId()).setExecutionId(executionId);
            if (observed.isPresent()) {
                var owner = observed.orElseThrow();
                if (owner.getRetired() || live(owner)) return Optional.empty();
                action.setReplaceExpired(ExecutionReplaceExpired.newBuilder()
                        .setExpected(expected(owner)).setLeaseMillis(leaseDuration.toMillis()));
            } else {
                action.setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(leaseDuration.toMillis()));
            }
            return grant(current, current.client().begin(action.build(), absolute), budget, leaseDuration)
                    .stream().findFirst();
        });
    }

    @Override
    public Optional<QueryAcquisition> tryAcquireLimitedQuery(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration, String tenantId, int maxConcurrentQueries) {
        return roster.shared((absolute, budget) -> {
            requireIdentity(executionId, ownerId, ownerIncarnation, leaseDuration);
            Authority current = authority();
            requireOwnProcess(current, ownerId, ownerIncarnation);
            // Only a fresh execution can reserve a slot. A prior owner, even expired, cannot be adopted here.
            var permit = ExecutionTenantPermit.newBuilder().setTenantId(Objects.requireNonNull(tenantId, "tenantId"))
                    .setMaxConcurrentQueries(maxConcurrentQueries);
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId()).setExecutionId(executionId)
                    .setAcquireFresh(ExecutionAcquireFresh.newBuilder()
                            .setLeaseMillis(leaseDuration.toMillis()).setTenantPermit(permit)).build();
            return grant(current, current.client().begin(action, absolute), budget, leaseDuration).stream()
                    .findFirst().map(anchor -> new QueryAcquisition(anchor, OptionalLong.empty()));
        });
    }

    @Override
    public Optional<QueryAcquisition> tryAcquireQualityRead(String executionId, ExecutionAnchor parent,
            Duration leaseDuration, String tenantId) {
        throw new UnsupportedOperationException("Meta execution anchors do not model quality-read parent links");
    }

    @Override
    public List<ExecutionAnchor> renewOwned(String ownerId, String ownerIncarnation, Duration leaseDuration) {
        return roster.shared((absolute, budget) -> {
            Objects.requireNonNull(leaseDuration, "leaseDuration");
            if (leaseDuration.isZero() || leaseDuration.isNegative()) {
                throw new IllegalArgumentException("Invalid execution renewal lease");
            }
            Authority current = selected;
            if (current == null) return List.of();
            requireOwnProcess(current, ownerId, ownerIncarnation);
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId())
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(leaseDuration.toMillis()))
                    .build();
            requireRegistered(current);
            resolveOutstanding();
            requireRegistered(current);
            budget.requireLive();
            var response = submit(current.client().begin(action, absolute));
            // Existing work can renew during drain, but a delayed receipt cannot extend its lease.
            requireRegistered(current);
            budget.requireLive();
            if (response.hasRejected()) {
                throw new IllegalStateException(
                        "Meta execution renewal rejected: " + response.getRejected().getReason());
            }
            if (!response.hasReceipt()) throw new IllegalStateException("Missing exact Meta execution renewal receipt");
            var receipt = response.getReceipt();
            if (receipt.hasOwnedLeaseCapacity()) return List.of();
            if (!receipt.hasRenewedOwned()) throw new IllegalStateException("Unexpected Meta execution renewal result");
            var renewed = liveRoster(current, receipt.getRenewedOwned().getAnchorsList(), leaseDuration);
            var published = recoverWithheld(current, renewed, receipt.getAppliedRevision(), budget);
            requireRegistered(current);
            budget.requireLive();
            Instant now = Instant.now();
            for (var value : published) requireLiveGrant(current, value, leaseDuration, now);
            return published;
        });
    }

    /** Exactly one live accepted statement may enter local execution under a fresh work reservation. */
    boolean reserveCoordinatorStatement(ExecutionAnchor grant, Instant admissionExpiry) {
        return roster.shared(admissionExpiry, (absolute, budget) -> {
            Objects.requireNonNull(grant, "grant");
            var current = authority();
            requireOwnProcess(current, grant.ownerId(), grant.ownerIncarnation());
            requireReady(current, budget);
            requireSettled(grant.executionId());
            var observed = readOwnership(current, grant.executionId(), absolute, 0);
            var before = observed.getOwner();
            if (!observed.hasOwner() || !coordinatorWork.matches(grant, before) || !live(before)
                    || before.hasCoordinatorWork()) return false;
            var expiry = instant(before.getAnchor().getExpiresAt());
            if (expiry.isBefore(grant.expiresAt())) return false;
            budget.limit(expiry);
            Instant limit = expiry.isBefore(absolute) ? expiry : absolute;
            var request = reservation(before);
            reserve(request);
            try {
                requireReady(current, budget);
                var response = submit(current.client().begin(request, limit));
                if (response.hasRejected()
                        && response.getRejected().getReason() == ExecutionOwnerRejected.Reason.CONFLICT) {
                    // Only a definitive rejection permits a new CAS. A concurrent renewal can advance the same
                    // grant, but cannot authorize a different owner, a second reservation or a longer dispatch budget.
                    requireReady(current, budget);
                    var fresh = readOwnership(current, grant.executionId(), limit, observed.getApplied().getIndex());
                    var renewed = fresh.getOwner();
                    if (!fresh.hasOwner() || !MetaWireCodec.later(observed.getApplied(), fresh.getApplied())
                            || !coordinatorWork.matches(grant, renewed) || renewed.hasCoordinatorWork()
                            || renewed.getVersion() <= before.getVersion()
                            || !instant(renewed.getAnchor().getExpiresAt()).isAfter(expiry)) return false;
                    requireReady(current, budget);
                    observed = fresh;
                    response = submit(current.client().begin(reservation(renewed), limit));
                }
                if (response.hasRejected()) {
                    return switch (response.getRejected().getReason()) {
                        case PROTECTED, CONFLICT, CAPACITY -> false;
                        default -> throw new IllegalStateException(
                                "Coordinator work reservation rejected: " + response.getRejected().getReason());
                    };
                }
                MetaCoordinatorWork.requireCommitted(response, observed);
                requireReady(current, budget);
                return true;
            } finally {
                synchronized (this) {
                    granting.remove(grant.executionId());
                }
            }
        });
    }

    private ExecutionOwnerMutationRequest reservation(PersistedExecutionOwnership before) {
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(before.getAnchor().getExecutionId())
                .setOperationId(operationId()).setReserveCoordinatorWork(coordinatorWork.action(expected(before)))
                .build();
    }

    @Override
    public boolean release(ExecutionAnchor anchor) {
        return finish(anchor, Release.RETIRE);
    }

    /** Record only the joined statement. A pending journal terminal still owns the grant and its charge. */
    void recordCoordinatorExit(ExecutionAnchor grant) {
        roster.shared((absolute, budget) -> {
            Authority current = authority();
            requireOwnProcess(current, grant.ownerId(), grant.ownerIncarnation());
            requireRegistered(current);
            var observed = drainedOwnership(current, grant, absolute);
            if (observed.isEmpty() || !coordinatorWork.matches(grant, observed.orElseThrow().getOwner())) {
                throw new IllegalStateException("Coordinator exit requires the original execution grant");
            }
            return null;
        });
    }

    private Optional<ExecutionOwnershipObservation> drainedOwnership(Authority current, ExecutionAnchor grant,
            Instant absolute) {
        requireSettled(grant.executionId());
        var observed = readOwnership(current, grant.executionId(), absolute, 0);
        if (!observed.hasOwner()) return Optional.empty();
        var persisted = observed.getOwner();
        if (!persisted.hasCoordinatorWork()) return Optional.of(observed);
        if (!coordinatorWork.matches(grant, persisted) || !coordinatorWork.ownsMarker(persisted)) {
            return Optional.empty();
        }
        return Optional.of(persisted.getCoordinatorWork().getExited()
                ? observed : confirmLocalExit(current, observed, absolute));
    }

    private boolean finish(ExecutionAnchor anchor, Release release) {
        return roster.shared((absolute, budget) -> {
            Objects.requireNonNull(anchor, "anchor");
            Authority current = authority();
            requireRegistered(current);
            if (!anchor.ownerId().equals(actionOwner(current).getIdentity().getCoordinatorId())
                    || !anchor.ownerIncarnation().equals(actionOwner(current).getIdentity().getIncarnation())) {
                return false;
            }
            ExecutionOwnershipObservation observation;
            if (release == Release.LOCALLY_DRAINED) {
                var drained = drainedOwnership(current, anchor, absolute);
                if (drained.isEmpty()) return false;
                observation = drained.orElseThrow();
            } else {
                observation = readOwnership(current, anchor.executionId(), absolute, 0);
            }
            if (!observation.hasOwner()) return false;
            var persisted = observation.getOwner();
            if (release != Release.YIELD && persisted.hasCoordinatorWork()
                    && !persisted.getCoordinatorWork().getExited()) {
                return false;
            }
            if (!live(persisted)) return false;
            var actual = anchor(persisted.getAnchor());
            if (!sameGrant(anchor, actual) || actual.expiresAt().isBefore(anchor.expiresAt())) return false;
            requireRegistered(current);
            // A newer lease may have raced the local close. Never mutate a substituted version here.
            if (!actual.equals(anchor) || release != Release.YIELD && !observation.getRetirementReady()) {
                if (release.canDefer()) deferRetirement(observation);
                return false;
            }
            var action = releaseAction(persisted, release);
            var response = submit(current.client().begin(action, absolute));
            if (response.hasRejected()) {
                var reason = response.getRejected().getReason();
                if (reason == ExecutionOwnerRejected.Reason.CONFLICT
                        || reason == ExecutionOwnerRejected.Reason.PROTECTED) {
                    if (release.canDefer()) deferRetirement(observation);
                    return false;
                }
                throw new IllegalStateException(
                        "Meta execution release rejected: " + response.getRejected().getReason());
            }
            requireReleased(response, persisted);
            return true;
        });
    }

    private ExecutionOwnershipObservation confirmLocalExit(Authority current, ExecutionOwnershipObservation observed,
            Instant absolute) {
        var owner = observed.getOwner();
        String executionId = owner.getAnchor().getExecutionId();
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(executionId)
                .setOperationId(operationId()).setExitCoordinatorWork(coordinatorWork.action(expected(owner))).build();
        requireRegistered(current);
        var response = submit(current.client().begin(request, absolute));
        if (response.hasRejected()) {
            // Returning false would drop local ownership before exit. Existing cleanup must retain the grant
            // and reselect its current version, e.g. after a concurrent renewal won the CAS.
            throw new IllegalStateException("Coordinator work exit rejected: " + response.getRejected().getReason());
        }
        MetaCoordinatorWork.requireCommitted(response, observed);
        requireRegistered(current);
        var selectedOwner = readOwnership(current, executionId, absolute, response.getReceipt().getAppliedRevision());
        coordinatorWork.requireExit(selectedOwner, response);
        return selectedOwner;
    }

    private synchronized void deferRetirement(ExecutionOwnershipObservation observation) {
        var pending = Withheld.pending(observation.getApplied().getIndex(), observation.getOwner(), Release.RETIRE);
        String id = pending.grant().executionId();
        var existing = withheld.get(id);
        if (existing != null && sameGrant(existing.grant(), pending.grant())) return;
        requireSettled(id);
        if (withheld.size() + granting.size() + unresolved.size() >= maxAnchors) {
            throw new IllegalStateException("Meta execution retirement exceeds local pending bound");
        }
        withheld.put(id, pending);
    }

    private static ExecutionOwnerMutationRequest releaseAction(PersistedExecutionOwnership persisted, Release release) {
        var action = ExecutionOwnerMutationRequest.newBuilder()
                .setOperationId(operationId()).setExecutionId(persisted.getAnchor().getExecutionId());
        var predecessor = expected(persisted);
        return switch (release) {
            case RETIRE, LOCALLY_DRAINED, RECOVERED_RETIRE ->
                action.setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(predecessor)).build();
            case YIELD -> action.setYieldOwner(ExecutionYieldOwner.newBuilder().setExpected(predecessor)).build();
        };
    }

    private static void requireReleased(ExecutionOwnerMutationResponse response, PersistedExecutionOwnership prior) {
        if (!response.hasReceipt() || !response.getReceipt().hasAnchor()) {
            throw new IllegalStateException("Missing exact Meta execution release receipt");
        }
        var released = response.getReceipt().getAnchor();
        if (released.getRecoveryDrainState() != prior.getRecoveryDrainState()
                || !released.getAnchor().getAcquiredAt().equals(prior.getAnchor().getAcquiredAt())) {
            throw new IllegalStateException("Changed Meta execution recovery state or acquisition during release");
        }
    }

    @Override
    public boolean releaseLocallyDrainedQuery(ExecutionAnchor anchor) {
        return finish(anchor, Release.LOCALLY_DRAINED);
    }

    @Override
    public boolean releaseDrainedQuery(ExecutionAnchor anchor, boolean remoteShuffle) {
        // Recovery retains its renewable claim and owns the next remote drain check.
        return finish(anchor, Release.RECOVERED_RETIRE);
    }

    @Override
    public boolean yield(ExecutionAnchor anchor) {
        return finish(anchor, Release.YIELD);
    }

    @Override
    public int yieldOwned(String ownerId, String ownerIncarnation) {
        return roster.exclusive((absolute, budget) -> {
            Authority current = selected;
            if (current == null) return 0;
            requireOwnProcess(current, ownerId, ownerIncarnation);
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId()).setYieldOwned(ExecutionYieldOwned.getDefaultInstance()).build();
            var response = submit(current.client().begin(action, absolute));
            if (response.hasRejected()) {
                throw new IllegalStateException(
                        "Meta owned execution yield rejected: " + response.getRejected().getReason());
            }
            if (!response.hasReceipt()) throw new IllegalStateException("Missing exact Meta yielded-owner receipt");
            var receipt = response.getReceipt();
            if (receipt.hasOwnedLeaseCapacity()) return 0;
            if (!receipt.hasYieldedOwned() || !receipt.getYieldedOwned().hasCount()) {
                throw new IllegalStateException("Unexpected Meta owned execution yield result");
            }
            return Math.toIntExact(receipt.getYieldedOwned().getCount());
        });
    }

    @Override
    public List<ExecutionAnchor> claimExpired(String newOwnerId, String newOwnerIncarnation,
            Duration leaseDuration, int maxBatchSize) {
        return roster.exclusive((absolute, budget) -> {
            Objects.requireNonNull(newOwnerId, "newOwnerId");
            Objects.requireNonNull(newOwnerIncarnation, "newOwnerIncarnation");
            Objects.requireNonNull(leaseDuration, "leaseDuration");
            if (newOwnerId.isBlank() || newOwnerIncarnation.isBlank() || leaseDuration.isZero()
                    || leaseDuration.isNegative() || maxBatchSize <= 0) {
                throw new IllegalArgumentException("Invalid Meta expired execution claim");
            }
            Authority current = authority();
            requireReady(current, budget);
            requireOwnProcess(current, newOwnerId, newOwnerIncarnation);
            if (maxBatchSize > maxAnchors) {
                throw new IllegalArgumentException("Expired execution claim exceeds selected client bound");
            }
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId())
                    .setClaimExpired(ExecutionClaimExpired.newBuilder()
                            .setLeaseMillis(leaseDuration.toMillis()).setMaxBatch(maxBatchSize))
                    .build();
            return grant(current, current.client().begin(action, absolute), budget, leaseDuration);
        });
    }

    @Override
    public boolean isQueryRetired(String executionId) {
        return roster.shared((absolute, budget) -> {
            Objects.requireNonNull(executionId, "executionId");
            return readPersisted(authority(), executionId, absolute)
                    .map(PersistedExecutionOwnership::getRetired).orElse(false);
        });
    }

    @Override
    public Optional<ExecutionAnchor> current(String executionId) {
        return roster.shared((absolute, budget) -> {
            Objects.requireNonNull(executionId, "executionId");
            Authority current = authority();
            requireSettled(executionId);
            var observed = readPersisted(current, executionId, absolute);
            if (observed.isEmpty()) return Optional.empty();
            var persisted = observed.orElseThrow();
            var actual = persisted.getAnchor();
            var process = current.fence().getIdentity();
            if (actual.getOwnerId().equals(process.getCoordinatorId())
                    && actual.getOwnerIncarnation().equals(process.getIncarnation())) {
                requireSettled(executionId);
                requireRegistered(current);
            }
            return live(persisted) ? Optional.of(anchor(actual)) : Optional.empty();
        });
    }

    private List<ExecutionAnchor> grant(Authority current, ExecutionOwnerOperation operation,
            MetaCallDeadline budget, Duration leaseDuration) {
        var original = operation.original();
        reserve(original);
        ExecutionOwnerMutationReceipt receipt = null;
        boolean delivered = false;
        try {
            requireReady(current, budget);
            var response = submit(operation);
            if (response.hasReceipt()) receipt = response.getReceipt();
            // Status can settle an original after its dispatch window has closed. Returning contention
            // on that path would allow the query registry to adopt the same process's current lease.
            requireReady(current, budget);
            if (response.hasRejected()) {
                var reason = response.getRejected().getReason();
                return switch (reason) {
                    case TENANT_CAPACITY -> {
                        var permit = original.getAcquireFresh().getTenantPermit();
                        throw new TenantCapacityExceededException(
                                permit.getTenantId(), permit.getMaxConcurrentQueries());
                    }
                    case CONFLICT, PROTECTED, CAPACITY -> List.of();
                    default -> throw new IllegalStateException("Meta execution owner rejected grant: " + reason);
                };
            }
            if (receipt == null) throw new IllegalStateException("Missing exact Meta execution grant receipt");
            var result = liveRoster(current, granted(receipt), leaseDuration);
            requireReady(current, budget);
            delivered = true;
            return result;
        } finally {
            synchronized (this) {
                if (!delivered && receipt != null) withhold(operation, receipt);
                granting.remove(original.getExecutionId());
            }
        }
    }

    private static List<CurrentExecutionAnchor> granted(ExecutionOwnerMutationReceipt receipt) {
        if (receipt.hasClaimedExpired()) return receipt.getClaimedExpired().getAnchorsList();
        if (receipt.hasAnchor()) return List.of(receipt.getAnchor().getAnchor());
        throw new IllegalStateException("Unexpected Meta execution grant receipt");
    }

    private synchronized void requireSettled(String executionId) {
        var bulk = unresolved.get("");
        if (granting.contains(executionId) || granting.contains("") || unresolved.containsKey(executionId)
                || (bulk != null && bulk.original().hasClaimExpired()) || withheld.containsKey(executionId)) {
            throw new IllegalStateException("Meta execution grant has pending delivery or release");
        }
    }

    private synchronized void reserve(ExecutionOwnerMutationRequest original) {
        var executionId = original.getExecutionId();
        requireSettled(executionId);
        int count = original.hasClaimExpired() ? original.getClaimExpired().getMaxBatch() : 1;
        // A process-wide renewal owns no per-query slot. It can overlap a local work reservation.
        var bulk = unresolved.get("");
        int pending = unresolved.size();
        if (original.hasReserveCoordinatorWork() && bulk != null && bulk.original().hasRenewOwned()) pending--;
        if ((executionId.isEmpty() && (!granting.isEmpty() || !unresolved.isEmpty()))
                || count > maxAnchors - granting.size() - pending - withheld.size()) {
            throw new IllegalStateException("Meta execution grant conflicts with pending work or exceeds bound");
        }
        granting.add(executionId);
    }

    private void withhold(ExecutionOwnerOperation operation, ExecutionOwnerMutationReceipt receipt) {
        var original = operation.original();
        long revision = receipt.getAppliedRevision();
        if (original.hasAcquireFresh()) {
            var release = original.getAcquireFresh().hasTenantPermit() ? Release.RETIRE : Release.YIELD;
            withheld.put(original.getExecutionId(), Withheld.pending(revision, receipt.getAnchor(), release));
            return;
        }
        for (var value : granted(receipt)) {
            withheld.put(value.getExecutionId(), new Withheld(revision, anchor(value), Optional.empty()));
        }
    }

    // Unresolved grants and releases fence roster changes. A work marker fences only its own execution.
    // Bound each tick to one status read, rotating markers so one missing receipt cannot starve the rest.
    private void resolveOutstanding() {
        ExecutionOwnerOperation operation;
        synchronized (this) {
            if (unresolved.isEmpty()) return;
            operation = unresolved.values().stream().filter(value -> !value.isCoordinatorWork())
                    .findFirst().orElseGet(() -> unresolved.values().iterator().next());
            if (operation.isCoordinatorWork()) {
                String id = operation.original().getExecutionId();
                unresolved.put(id, unresolved.remove(id));
            }
        }
        if (operation.isCoordinatorWork()) {
            resolveWorkMarker(operation);
            return;
        }
        var original = operation.original();
        if (original.hasRenewOwned()) {
            // A recovered renewal can only clear the fence. Publish grants from this tick's new receipt.
            if (!operation.reconcileRenewal(statusDeadline(), authority().membership())) {
                throw new IllegalStateException("Original execution renewal remains unresolved");
            }
            synchronized (this) {
                unresolved.remove(original.getExecutionId(), operation);
            }
            return;
        }
        var receipt = resolveUnknown(operation, null, statusDeadline()).getReceipt();
        synchronized (this) {
            if (original.hasAcquireFresh() || original.hasReplaceExpired() || original.hasClaimExpired()) {
                withhold(operation, receipt);
            }
            unresolved.remove(original.getExecutionId(), operation);
        }
    }

    private void resolveWorkMarker(ExecutionOwnerOperation operation) {
        String id = operation.original().getExecutionId();
        try {
            if (operation.reconcileCoordinatorWork(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(1)),
                    authority().membership())) {
                synchronized (this) {
                    unresolved.remove(id, operation);
                }
            }
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code != io.grpc.Status.Code.UNAVAILABLE && code != io.grpc.Status.Code.DEADLINE_EXCEEDED) {
                throw new IllegalStateException("Meta execution work status RPC failed: " + code, failure);
            }
            LOG.warn("event=meta_execution_work_pending queryId={} code={}", id, code, failure);
        }
    }

    private List<ExecutionAnchor> recoverWithheld(Authority current, List<ExecutionAnchor> renewed,
            long revision, MetaCallDeadline budget) {
        ReleaseCheck check = null;
        var published = new ArrayList<ExecutionAnchor>();
        synchronized (this) {
            if (withheld.isEmpty()) return renewed;
            var live = new LinkedHashMap<Long, ExecutionAnchor>();
            for (var value : renewed) {
                live.put(value.fencingToken(), value);
                var hidden = withheld.get(value.executionId());
                if (hidden == null || hidden.grant().fencingToken() != value.fencingToken()) {
                    published.add(value);
                }
            }
            // The complete, strictly newer all-live receipt also proves expiry or succession.
            withheld.values().removeIf(entry -> Long.compareUnsigned(revision, entry.revision()) > 0
                    && !live.containsKey(entry.grant().fencingToken()));
            for (var hidden : withheld.values()) {
                var value = live.get(hidden.grant().fencingToken());
                if (hidden.canCheck(value, revision)) {
                    check = new ReleaseCheck(hidden, value);
                    break;
                }
            }
            // Rotate even blocked rows. One observation and at most one release fit this renewal tick.
            if (check != null) {
                String id = check.renewed().executionId();
                withheld.put(id, withheld.remove(id));
            }
        }
        if (check != null && budget.remainingNanos() > Duration.ofSeconds(2).toNanos()) {
            try {
                releaseDeferred(current, check, revision, MetaCallDeadline.absoluteAfter(Duration.ofSeconds(1)));
            } catch (StatusRuntimeException | IllegalStateException failure) {
                LOG.error("event=meta_execution_release_pending queryId={} fencingToken={}",
                        check.renewed().executionId(), check.renewed().fencingToken(), failure);
            }
        }
        return List.copyOf(published);
    }

    private void releaseDeferred(Authority current, ReleaseCheck check, long revision, Instant absolute) {
        requireRegistered(current);
        var renewed = check.renewed();
        var expected = check.pending().release().orElseThrow();
        var observation = readOwnership(current, renewed.executionId(), absolute, revision);
        var observed = observation.getOwner();
        if (!observation.hasOwner() || !live(observed) || observed.getRecoveryDrainState() != expected.drainState()
                || observed.getVersion() <= expected.version() || !renewed.equals(anchor(observed.getAnchor()))) {
            throw new IllegalStateException("Renewed execution changed before conditional release");
        }
        if (expected.action() == Release.RETIRE && !observation.getRetirementReady()) return;
        requireRegistered(current);
        var next = Withheld.pending(observation.getApplied().getIndex(), observed, expected.action());
        synchronized (this) {
            if (withheld.get(renewed.executionId()) != check.pending()
                    || unresolved.containsKey(renewed.executionId())) return;
            withheld.put(renewed.executionId(), next);
        }
        var action = releaseAction(observed, expected.action());
        var response = submit(current.client().begin(action, absolute), absolute);
        requireReleased(response, observed);
        synchronized (this) {
            withheld.remove(renewed.executionId(), next);
        }
    }

    private Optional<PersistedExecutionOwnership> readPersisted(Authority current, String executionId,
            Instant absolute) {
        var observation = readOwnership(current, executionId, absolute, 0);
        return observation.hasOwner() ? Optional.of(observation.getOwner()) : Optional.empty();
    }

    private ExecutionOwnershipObservation readOwnership(Authority current, String executionId,
            Instant absolute, long minimumRevision) {
        ReadExecutionOwnershipResponse response = current.client().read(executionId, absolute);
        if (response.hasUnavailable()) {
            throw new IllegalStateException(
                    "Meta execution ownership unavailable: " + response.getUnavailable().getReason());
        }
        if (!response.hasObservation()) throw new IllegalStateException("Missing Meta execution ownership observation");
        var observation = response.getObservation();
        if (Long.compareUnsigned(observation.getApplied().getIndex(), minimumRevision) < 0) {
            throw new IllegalStateException("Meta execution ownership observation predates renewal");
        }
        if (!observation.hasOwner() && !observation.hasMissing()) {
            throw new IllegalStateException("Missing Meta execution ownership value");
        }
        return observation;
    }

    private ExecutionOwnerMutationResponse submit(ExecutionOwnerOperation operation) {
        return submit(operation, null);
    }

    private ExecutionOwnerMutationResponse submit(ExecutionOwnerOperation operation, Instant statusLimit) {
        try {
            var response = operation.submit();
            if (response.hasUnavailable()) return resolveUnknown(operation, null, statusLimit);
            return response;
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (operation.unresolved() && (code == io.grpc.Status.Code.UNAVAILABLE
                    || code == io.grpc.Status.Code.DEADLINE_EXCEEDED)) {
                return resolveUnknown(operation, failure, statusLimit);
            }
            throw new IllegalStateException("Meta execution owner RPC failed: " + code, failure);
        } finally {
            if (operation.unresolved()) {
                synchronized (this) {
                    unresolved.put(operation.original().getExecutionId(), operation);
                }
            }
        }
    }

    private ExecutionOwnerMutationResponse resolveUnknown(ExecutionOwnerOperation operation, Throwable original,
            Instant statusLimit) {
        if (!operation.unresolved()) {
            throw new IllegalStateException("Meta execution owner outcome is unavailable", original);
        }
        try {
            ResolveExecutionOwnerResponse resolved = operation.resolve(
                    statusLimit == null ? statusDeadline() : statusLimit);
            if (resolved.hasReceipt()) return ExecutionOwnerMutationResponse.newBuilder()
                    .setReceipt(resolved.getReceipt()).build();
            if (resolved.hasUnavailable()) {
                throw new IllegalStateException("Meta execution owner status unavailable: "
                        + resolved.getUnavailable().getReason(), original);
            }
            throw new IllegalStateException("Exact Meta execution owner outcome remains unresolved", original);
        } catch (StatusRuntimeException failure) {
            throw new IllegalStateException("Meta execution owner status RPC failed: "
                    + failure.getStatus().getCode(), failure);
        }
    }

    private Authority authority() {
        Authority cached = selected;
        if (cached != null) return cached;
        synchronized (this) {
            if (selected == null) selected = Objects.requireNonNull(authority.get(), "Meta execution authority");
            return selected;
        }
    }

    private CoordinatorProcessFence actionOwner(Authority current) {
        return current.fence();
    }

    private Authority requireRegistered(Authority current) {
        var active = Objects.requireNonNull(authority.get(), "Meta execution authority");
        if (active.client() != current.client() || !active.fence().equals(current.fence())) {
            throw new IllegalStateException("Meta execution authority changed its selected process fence");
        }
        return active;
    }

    private void requireReady(Authority current, MetaCallDeadline budget) {
        requireRegistered(current).requireReady().run();
        budget.requireLive();
    }

    private void requireOwnProcess(Authority current, String ownerId, String ownerIncarnation) {
        var identity = actionOwner(current).getIdentity();
        if (!identity.getCoordinatorId().equals(ownerId)
                || !identity.getIncarnation().equals(ownerIncarnation)) {
            throw new IllegalArgumentException(
                    "Meta execution anchor owner differs from the selected Coordinator process");
        }
    }

    private static void requireIdentity(String executionId, String ownerId, String ownerIncarnation,
            Duration leaseDuration) {
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(ownerId, "ownerId");
        Objects.requireNonNull(ownerIncarnation, "ownerIncarnation");
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        if (executionId.isBlank() || executionId.length() > 128 || ownerId.isBlank() || ownerIncarnation.isBlank()
                || leaseDuration.toMillis() <= 0) {
            throw new IllegalArgumentException("Invalid Meta execution acquisition");
        }
    }

    // A same-microsecond yield or retirement can close a persisted row with no live interval.
    private static boolean live(PersistedExecutionOwnership owner) {
        return !owner.getRetired() && instant(owner.getAnchor().getExpiresAt()).isAfter(Instant.now());
    }

    private static ExecutionAnchor anchor(CurrentExecutionAnchor value) {
        return new ExecutionAnchor(value.getExecutionId(), value.getOwnerId(), value.getOwnerIncarnation(),
                value.getFencingToken(), instant(value.getAcquiredAt()), instant(value.getExpiresAt()));
    }

    private List<ExecutionAnchor> liveRoster(Authority current, List<CurrentExecutionAnchor> values,
            Duration leaseDuration) {
        var result = new ArrayList<ExecutionAnchor>(values.size());
        for (var value : values) result.add(anchor(value));
        Instant now = Instant.now();
        for (var grant : result) requireLiveGrant(current, grant, leaseDuration, now);
        return List.copyOf(result);
    }

    private void requireLiveGrant(Authority current, ExecutionAnchor grant, Duration leaseDuration, Instant now) {
        requireOwnProcess(current, grant.ownerId(), grant.ownerIncarnation());
        if (grant.acquiredAt().isAfter(now) || !grant.expiresAt().isAfter(now)
                || Duration.between(now, grant.expiresAt()).compareTo(leaseDuration) > 0) {
            throw new IllegalStateException("Meta execution grant outside its live lease");
        }
    }

    private static ExecutionExpectedOwner expected(PersistedExecutionOwnership persisted) {
        var anchor = persisted.getAnchor();
        if (!persisted.hasVersion() || persisted.getVersion() <= 0 || !anchor.hasFencingToken()
                || anchor.getFencingToken() <= 0) {
            throw new IllegalStateException("Persisted Meta execution ownership lacks its exact version or token");
        }
        return ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken())
                .setVersion(persisted.getVersion()).build();
    }

    private static ByteString operationId() {
        return ByteString.copyFromUtf8(UUID.randomUUID().toString());
    }

    private static Instant statusDeadline() {
        return Instant.now().plus(STATUS_BUDGET).truncatedTo(ChronoUnit.MICROS);
    }

    private static Instant instant(AnchorInstant value) {
        return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano());
    }
}
