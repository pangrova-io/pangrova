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
import org.pangrova.persistence.query.api.lifecycle.ShuffleCleanupIntentStore;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionAcquireQualityRead;
import org.pangrova.protocol.meta.v1.ExecutionClaimExpired;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.ExecutionRecoverCoordinatorWork;
import org.pangrova.protocol.meta.v1.ExecutionRenewOwned;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionSealShuffle;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwned;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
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
import java.util.function.Consumer;
import java.util.function.Function;

import static org.pangrova.server.coordinator.bootstrap.MetaExecutionGrants.anchor;
import static org.pangrova.server.coordinator.bootstrap.MetaExecutionGrants.expected;
import static org.pangrova.server.coordinator.bootstrap.MetaExecutionGrants.granted;
import static org.pangrova.server.coordinator.bootstrap.MetaExecutionGrants.live;
import static org.pangrova.server.coordinator.bootstrap.MetaExecutionGrants.sameGrant;

/**
 * Sole Meta-backed Coordinator execution-owner store in Meta mode.
 * MetaServer's ExecutionOwnerService commits individual fencing tokens, lease duration,
 * bounded ownership, global budget occupancy and optional tenant permits together.
 * There is no PostgreSQL execution-anchor fallback.
 */
@ThreadSafe
final class MetaExecutionAnchorStore implements ExecutionAnchorStore, ExecutionAnchorStore.OriginalReadRecovery,
        ShuffleCleanupIntentStore {
    private static final Logger LOG = LoggerFactory.getLogger(MetaExecutionAnchorStore.class);
    private final ExecutionRosterGate roster = new ExecutionRosterGate();
    private static final int MAX_RELEASE_CHECKS = 32;
    private static final Duration RELEASE_BUDGET = Duration.ofSeconds(1);
    private static final Duration STATUS_BUDGET = Duration.ofSeconds(5);

    record Authority(ExecutionOwnerClient client, CoordinatorProcessFence fence,
            Optional<CoordinatorMembershipSession> membership, Consumer<MetaCallDeadline> requireReady) {
        Authority {
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(fence, "fence");
            Objects.requireNonNull(membership, "membership");
            Objects.requireNonNull(requireReady, "requireReady");
        }
    }

    private final Function<MetaCallDeadline, Authority> authority;
    private final int maxAnchors;
    private final MetaCoordinatorWork coordinatorWork;
    private final Optional<CoordinatorReservations> reservations;
    private final Function<String, QueryStateMachine> localQuery;
    private volatile Authority selected;
    // Local suppression only. Never infer a committed operation from a current-owner read.
    private final Set<String> granting = new HashSet<>();
    private final Map<String, ExecutionOwnerOperation> unresolved = new LinkedHashMap<>();
    private final Map<String, Withheld> withheld = new LinkedHashMap<>();

    // Only exact receipts are reusable. A seal is monotonic until retirement, but the right to
    // act on it is not: every caller still needs a current read under the original process and token.
    private record ShuffleSeal(long token, long priorVersion, long revision, boolean hasScope) {}
    private final Map<String, ShuffleSeal> seals = new LinkedHashMap<>();

    private enum Release {
        YIELD, RETIRE, LOCALLY_DRAINED, RECOVERED_RETIRE;

        boolean canDefer() { return this == RETIRE || this == LOCALLY_DRAINED; }
    }

    // Batch claims omit versions. Pin an undelivered takeover on a current read before
    // a later renewal can yield its lease. Predecessor work never authorizes retirement.
    private record Withheld(long revision, ExecutionAnchor grant, OptionalLong version,
            int drainState, Optional<MetaExecutionGrants.TenantCharge> binding, Optional<Release> release) {
        static Withheld pending(long revision, PersistedExecutionOwnership owner, Release action) {
            return new Withheld(revision, anchor(owner.getAnchor()), OptionalLong.of(owner.getVersion()),
                    owner.getRecoveryDrainState(), Optional.of(MetaExecutionGrants.TenantCharge.of(owner)),
                    Optional.of(action));
        }

        boolean canCheck(ExecutionAnchor renewed, long renewalRevision) {
            return renewed != null && Long.compareUnsigned(renewalRevision, revision) > 0
                    && sameGrant(grant, renewed);
        }
    }

    private record ReleaseCheck(Withheld pending, ExecutionAnchor renewed) {}

    MetaExecutionAnchorStore(Function<MetaCallDeadline, Authority> authority, int maxAnchors,
            ProcessIncarnationStore.Identity process) {
        this(authority, maxAnchors, process, id -> null);
    }

    MetaExecutionAnchorStore(Function<MetaCallDeadline, Authority> authority, int maxAnchors,
            ProcessIncarnationStore.Identity process, Function<String, QueryStateMachine> localQuery) {
        this(authority, maxAnchors, process, localQuery, Optional.empty());
    }

    MetaExecutionAnchorStore(Function<MetaCallDeadline, Authority> authority, int maxAnchors,
            ProcessIncarnationStore process, Function<String, QueryStateMachine> localQuery) {
        this(authority, maxAnchors, process.identity(), localQuery, Optional.of(new CoordinatorReservations(process)));
    }

    private MetaExecutionAnchorStore(Function<MetaCallDeadline, Authority> authority, int maxAnchors,
            ProcessIncarnationStore.Identity process, Function<String, QueryStateMachine> localQuery,
            Optional<CoordinatorReservations> reservations) {
        this.reservations = reservations;
        this.localQuery = Objects.requireNonNull(localQuery, "localQuery");
        this.authority = Objects.requireNonNull(authority, "authority");
        this.coordinatorWork = new MetaCoordinatorWork(process, maxAnchors);
        if (maxAnchors <= 0) throw new IllegalArgumentException("Invalid Meta execution anchor bound");
        this.maxAnchors = maxAnchors;
    }

    @Override
    public Optional<ExecutionAnchor> tryAcquire(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration) {
        return acquireOrReplace(executionId, ownerId, ownerIncarnation, leaseDuration, Optional.empty());
    }

    @Override
    public Optional<ExecutionAnchor> claimOriginalRead(OriginalRead original, String ownerId,
            String ownerIncarnation, Duration leaseDuration) {
        return acquireOrReplace(original.queryId(), ownerId, ownerIncarnation, leaseDuration, Optional.of(original));
    }

    private Optional<ExecutionAnchor> acquireOrReplace(String executionId, String ownerId, String ownerIncarnation,
            Duration leaseDuration, Optional<OriginalRead> original) {
        return roster.changeLease((absolute, budget) -> {
            MetaExecutionGrants.requireIdentity(executionId, ownerId, ownerIncarnation, leaseDuration);
            Authority current = authority(budget);
            requireReady(current, budget);
            MetaExecutionGrants.requireOwnProcess(current.fence(), ownerId, ownerIncarnation);
            requireSettled(executionId);
            var cut = readOwnership(current, executionId, absolute, 0);
            var observed = cut.hasOwner() ? Optional.of(cut.getOwner()) : Optional.<PersistedExecutionOwnership>empty();
            // Generic jobs never acquire a tenant's retained SQL slot by guessing its execution ID.
            if (original.isEmpty() && observed.filter(PersistedExecutionOwnership::hasQueryTenant).isPresent()) {
                return Optional.empty();
            }
            if (original.isPresent()) {
                if (observed.isEmpty()) return Optional.empty();
                var previous = original.orElseThrow();
                var row = observed.orElseThrow();
                var held = row.getAnchor();
                if (!cut.getResumableShuffle() || !row.hasQueryTenant() || !row.getQueryTenant().equals(previous.tenant())
                        || row.hasQualityParent() || row.getRetired() || row.getRecoveryDrainState() != 0
                        || row.hasCoordinatorWork() && !row.getCoordinatorWork().getExited()
                        || !held.getExecutionId().equals(previous.queryId())
                        || !held.getOwnerId().equals(previous.ownerId())
                        || !held.getOwnerIncarnation().equals(previous.incarnation())
                        || held.getFencingToken() != previous.token()
                        || MetaWireCodec.decodeInstant(held.getExpiresAt())
                                .isAfter(MetaWireCodec.decodeInstant(cut.getObservedAt()))) {
                    return Optional.empty();
                }
            }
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
            return grant(current, current.client().begin(action.build(), absolute), budget, leaseDuration, observed)
                    .anchors().stream().findFirst();
        });
    }

    @Override
    public Optional<QueryAcquisition> tryAcquireQuery(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration, String tenantId) {
        // The signed tenant ceiling is enforced at apply even without a tighter local cap.
        return tryAcquireLimitedQuery(executionId, ownerId, ownerIncarnation, leaseDuration, tenantId, Integer.MAX_VALUE);
    }

    @Override
    public Optional<QueryAcquisition> tryAcquireLimitedQuery(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration, String tenantId, int maxConcurrentQueries) {
        return roster.changeLease((absolute, budget) -> {
            MetaExecutionGrants.requireIdentity(executionId, ownerId, ownerIncarnation, leaseDuration);
            Authority current = authority(budget);
            MetaExecutionGrants.requireOwnProcess(current.fence(), ownerId, ownerIncarnation);
            // Only a fresh execution can reserve a slot. A prior owner, even expired, cannot be adopted here.
            var permit = ExecutionTenantPermit.newBuilder().setTenantId(Objects.requireNonNull(tenantId, "tenantId"))
                    .setMaxConcurrentQueries(maxConcurrentQueries);
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId()).setExecutionId(executionId)
                    .setAcquireFresh(ExecutionAcquireFresh.newBuilder()
                            .setLeaseMillis(leaseDuration.toMillis()).setTenantPermit(permit)).build();
            return grant(current, current.client().begin(action, absolute), budget, leaseDuration, Optional.empty())
                    .query();
        });
    }

    @Override
    public Optional<QueryAcquisition> tryAcquireQualityRead(String executionId, ExecutionAnchor parent,
            Duration leaseDuration, String tenantId) {
        return roster.changeLease((absolute, budget) -> {
            Objects.requireNonNull(parent, "parent");
            MetaExecutionGrants.requireIdentity(
                    executionId, parent.ownerId(), parent.ownerIncarnation(), leaseDuration);
            Authority current = authority(budget);
            MetaExecutionGrants.requireOwnProcess(current.fence(), parent.ownerId(), parent.ownerIncarnation());
            requireSettled(parent.executionId());
            var deadline = coordinatorWork.dispatchDeadline(parent, absolute);
            budget.limit(deadline);
            // The server checks the live original parent, its accepted query and its one active child
            // atomically. A renewed parent can still have the same fence as the caller's initial grant.
            var child = ExecutionAcquireQualityRead.newBuilder().setParentExecutionId(parent.executionId())
                    .setParentFencingToken(parent.fencingToken()).setTenantId(Objects.requireNonNull(tenantId))
                    .setLeaseMillis(leaseDuration.toMillis());
            var action = ExecutionOwnerMutationRequest.newBuilder().setOperationId(operationId())
                    .setExecutionId(executionId).setAcquireQualityRead(child).build();
            return grant(current, current.client().begin(action, deadline), budget, leaseDuration, Optional.empty())
                    .query();
        });
    }

    @Override
    public List<ExecutionAnchor> renewOwned(String ownerId, String ownerIncarnation, Duration leaseDuration) {
        var retired = new ArrayList<ExecutionAnchor>();
        try {
            return renewRoster(ownerId, ownerIncarnation, leaseDuration, retired);
        } finally {
            // Notify after releasing the roster gate, including receipts committed before a later
            // renewal failed. Never wake drain observers on a missing row or on the expiry of a lease.
            for (var grant : retired) {
                var query = localQuery.apply(grant.executionId());
                var original = query == null ? null : query.journalGrant();
                if (original != null && sameGrant(original, grant)) query.confirmPhysicalRetirement();
            }
        }
    }

    private List<ExecutionAnchor> renewRoster(String ownerId, String ownerIncarnation, Duration leaseDuration,
            List<ExecutionAnchor> retired) {
        return roster.renewLeases((absolute, budget) -> {
            Objects.requireNonNull(leaseDuration, "leaseDuration");
            if (leaseDuration.isZero() || leaseDuration.isNegative()) {
                throw new IllegalArgumentException("Invalid execution renewal lease");
            }
            var pending = reservations.filter(CoordinatorReservations::pending);
            Authority current = pending.isPresent() ? authority(budget) : selected;
            if (current == null) return List.of();
            MetaExecutionGrants.requireOwnProcess(current.fence(), ownerId, ownerIncarnation);
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId())
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(leaseDuration.toMillis()))
                    .build();
            requireRegistered(current, budget);
            resolveOutstanding(current, retired);
            requireRegistered(current, budget);
            budget.requireLive();
            var response = submit(current.client().begin(action, absolute));
            // Existing work can renew during drain, but a delayed receipt cannot extend its lease.
            requireRegistered(current, budget);
            budget.requireLive();
            if (response.hasRejected()) {
                throw new IllegalStateException(
                        "Meta execution renewal rejected: " + response.getRejected().getReason());
            }
            if (!response.hasReceipt()) throw new IllegalStateException("Missing exact Meta execution renewal receipt");
            var receipt = response.getReceipt();
            if (receipt.hasOwnedLeaseCapacity()) return List.of();
            if (!receipt.hasRenewedOwned()) throw new IllegalStateException("Unexpected Meta execution renewal result");
            var renewed = MetaExecutionGrants.liveRoster(current.fence(),
                    receipt.getRenewedOwned().getAnchorsList(), leaseDuration);
            var published = recoverWithheld(current, renewed, receipt.getAppliedRevision(), budget, retired);
            if (pending.isPresent()) recoverOne(pending.orElseThrow(), current, absolute, budget);
            requireRegistered(current, budget);
            budget.requireLive();
            Instant now = Instant.now();
            for (var value : published) {
                MetaExecutionGrants.requireLiveGrant(current.fence(), value, leaseDuration, now);
            }
            return published;
        });
    }

    /** Exactly one live accepted statement may enter local execution under a fresh work reservation. */
    boolean reserveCoordinatorStatement(ExecutionAnchor grant, Instant admissionExpiry) {
        return roster.shared(admissionExpiry, (absolute, budget) -> {
            Objects.requireNonNull(grant, "grant");
            var current = authority(budget);
            MetaExecutionGrants.requireOwnProcess(current.fence(), grant.ownerId(), grant.ownerIncarnation());
            requireReady(current, budget);
            requireSettled(grant.executionId());
            var observed = readOwnership(current, grant.executionId(), absolute, 0);
            var before = observed.getOwner();
            if (!observed.hasOwner() || !before.hasQueryTenant() || !coordinatorWork.matches(grant, before)
                    || !live(before) || before.hasCoordinatorWork()) return false;
            var expiry = MetaWireCodec.decodeInstant(before.getAnchor().getExpiresAt());
            if (expiry.isBefore(grant.expiresAt())) return false;
            budget.limit(expiry);
            Instant limit = expiry.isBefore(absolute) ? expiry : absolute;
            var request = reservation(before);
            reserve(request);
            try {
                requireReady(current, budget);
                var response = reserveWork(current, request, limit);
                if (response.hasRejected()
                        && response.getRejected().getReason() == ExecutionOwnerRejected.Reason.CONFLICT) {
                    // Only a definitive rejection permits a new CAS. A concurrent renewal can advance the same
                    // grant, but cannot authorize a different owner, a second reservation or a longer dispatch budget.
                    requireReady(current, budget);
                    var fresh = readOwnership(current, grant.executionId(), limit, observed.getApplied().getIndex());
                    if (!coordinatorWork.canReserveAfterRenewal(grant, observed, fresh)) return false;
                    requireReady(current, budget);
                    observed = fresh;
                    response = reserveWork(current, reservation(fresh.getOwner()), limit);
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
                coordinatorWork.reserved(grant, admissionExpiry);
                return true;
            } finally {
                synchronized (this) {
                    granting.remove(grant.executionId());
                }
            }
        });
    }

    private ExecutionOwnerMutationResponse reserveWork(Authority current, ExecutionOwnerMutationRequest request,
            Instant limit) {
        reservations.ifPresent(store -> store.save(request));
        var response = submit(current.client().begin(request, limit));
        if (response.hasRejected()) {
            reservations.ifPresent(store -> store.clear(request.getReserveCoordinatorWork().getExpected()
                    .getFencingToken()));
        }
        return response;
    }

    /** One bounded reconciliation per renewal. Only the original operation may resolve an unknown mutation. */
    private void recoverOne(CoordinatorReservations pending, Authority current, Instant absolute,
            MetaCallDeadline budget) {
        var request = pending.next();
        var saved = request.getReserveCoordinatorWork();
        var old = saved.getExpected();
        if (!old.getOwnerId().equals(current.fence().getIdentity().getCoordinatorId())) return;
        synchronized (this) {
            if (!unresolved.isEmpty()) return;
        }
        requireReady(current, budget);
        var observed = readOwnership(current, request.getExecutionId(), absolute, 0);
        if (!observed.hasOwner()) return;
        var owner = observed.getOwner();
        var anchor = owner.getAnchor();
        var work = owner.getCoordinatorWork();
        if (owner.getRetired() || work.getExited()) {
            pending.resolved(request);
            return;
        }
        if (!owner.hasCoordinatorWork() || work.getToken() != old.getFencingToken()
                || !work.getDomainId().equals(saved.getDomainId())
                || !work.getIncarnationId().equals(old.getOwnerIncarnation())
                || !anchor.getOwnerId().equals(old.getOwnerId())
                || !anchor.getOwnerIncarnation().equals(old.getOwnerIncarnation())
                || anchor.getFencingToken() != old.getFencingToken()
                || MetaWireCodec.decodeInstant(anchor.getExpiresAt())
                        .isAfter(MetaWireCodec.decodeInstant(observed.getObservedAt()))) return;

        var command = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(request.getExecutionId())
                .setOperationId(operationId()).setRecoverCoordinatorWork(ExecutionRecoverCoordinatorWork.newBuilder()
                        .setExpected(expected(owner)).setDomainId(saved.getDomainId())
                        .setReservationOperationId(request.getOperationId().toStringUtf8())).build();
        requireReady(current, budget);
        var response = submit(current.client().begin(command, absolute), absolute);
        if (response.hasRejected()) {
            var reason = response.getRejected().getReason();
            if (reason == ExecutionOwnerRejected.Reason.PROTECTED || reason == ExecutionOwnerRejected.Reason.CONFLICT) {
                return;
            }
            throw new IllegalStateException("Coordinator recovery rejected: " + reason);
        }
        var receipt = response.getReceipt();
        if (!receipt.hasAnchor() || !receipt.getAnchor().getQueryTenant().equals(owner.getQueryTenant())
                || Long.compareUnsigned(receipt.getAppliedRevision(), observed.getApplied().getIndex()) <= 0) {
            throw new IllegalStateException("Coordinator recovery lost tenant or original read cut");
        }
        pending.resolved(request);
    }

    private ExecutionOwnerMutationRequest reservation(PersistedExecutionOwnership before) {
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(before.getAnchor().getExecutionId())
                .setOperationId(operationId()).setReserveCoordinatorWork(coordinatorWork.action(expected(before)))
                .build();
    }

    @Override
    public void markPending(ExecutionAnchor grant) {
        sealShuffle(grant, false);
    }

    @Override
    public boolean completeWithoutScope(ExecutionAnchor grant) {
        return !sealShuffle(grant, false);
    }

    @Override
    public boolean prepareProvenRecovery(ExecutionAnchor grant) {
        return sealShuffle(grant, true);
    }

    private boolean sealShuffle(ExecutionAnchor grant, boolean recovery) {
        return roster.changeLease((absolute, budget) -> {
            String id = grant.executionId();
            var current = authority(budget);
            MetaExecutionGrants.requireOwnProcess(current.fence(), grant.ownerId(), grant.ownerIncarnation());
            requireRegistered(current, budget);
            requireSettled(id);
            var observed = readOwnership(current, id, absolute, 0);
            var owner = observed.getOwner();
            if (!observed.hasOwner() || !live(owner) || owner.getRecoveryDrainState() != (recovery ? 1 : 0)
                    || !MetaExecutionGrants.sameOrRenewed(grant, anchor(owner.getAnchor()))) {
                throw new IllegalStateException("Shuffle seal requires the original live execution grant");
            }
            var work = owner.getCoordinatorWork();
            if (recovery && owner.hasCoordinatorWork()
                    && (!work.getExited() || work.getToken() >= grant.fencingToken())) {
                throw new IllegalStateException("Shuffle recovery requires the predecessor's confirmed exit");
            }
            Instant expiry = MetaWireCodec.decodeInstant(owner.getAnchor().getExpiresAt());
            Instant observedAt = MetaWireCodec.decodeInstant(observed.getObservedAt());
            if (grant.acquiredAt().isAfter(observedAt) || !expiry.isAfter(observedAt)) {
                throw new IllegalStateException("Shuffle grant is outside the observed lease interval");
            }
            budget.limit(expiry);
            requireRegistered(current, budget);
            budget.requireLive();
            ExecutionOwnerMutationRequest request;
            synchronized (this) {
                requireSettled(id);
                var sealed = seals.get(id);
                if (sealed != null && sealed.token() == grant.fencingToken()) {
                    if (owner.getVersion() <= sealed.priorVersion()
                            || Long.compareUnsigned(observed.getApplied().getIndex(), sealed.revision()) < 0) {
                        throw new IllegalStateException("Execution observation predates Shuffle seal");
                    }
                    return sealed.hasScope();
                }
                request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(id).setOperationId(operationId())
                        .setSealShuffle(ExecutionSealShuffle.newBuilder().setExpected(expected(owner))).build();
                reserve(request);
            }
            try {
                var limit = expiry.isBefore(absolute) ? expiry : absolute;
                var response = submit(current.client().begin(request, limit), limit);
                if (!response.hasReceipt()) {
                    throw new IllegalStateException("Shuffle seal rejected: " + response.getRejected().getReason());
                }
                var receipt = response.getReceipt();
                if (Long.compareUnsigned(receipt.getAppliedRevision(), observed.getApplied().getIndex()) <= 0) {
                    throw new IllegalStateException("Shuffle seal did not advance the execution read cut");
                }
                var seal = rememberSeal(request, receipt);
                requireRegistered(current, budget);
                budget.requireLive();
                return seal.hasScope();
            } finally {
                synchronized (this) {
                    granting.remove(id);
                }
            }
        });
    }

    private synchronized ShuffleSeal rememberSeal(ExecutionOwnerMutationRequest original,
            ExecutionOwnerMutationReceipt receipt) {
        var expected = original.getSealShuffle().getExpected();
        var seal = new ShuffleSeal(expected.getFencingToken(), expected.getVersion(),
                receipt.getAppliedRevision(), receipt.getShuffleSealed().getHasScope());
        seals.put(original.getExecutionId(), seal);
        if (seals.size() > maxAnchors) seals.remove(seals.keySet().iterator().next());
        return seal;
    }

    @Override
    public boolean release(ExecutionAnchor anchor) {
        return finish(anchor, Release.RETIRE);
    }

    /** Record only the joined statement. A pending journal terminal still owns the grant and its charge. */
    void recordCoordinatorExit(ExecutionAnchor grant) {
        roster.shared((absolute, budget) -> {
            Authority current = authority(budget);
            MetaExecutionGrants.requireOwnProcess(current.fence(), grant.ownerId(), grant.ownerIncarnation());
            requireRegistered(current, budget);
            var observed = drainedOwnership(current, grant, absolute, budget);
            if (observed.isEmpty()
                    || !coordinatorWork.matches(grant, observed.orElseThrow().observation().getOwner())) {
                throw new IllegalStateException("Coordinator exit requires the original execution grant");
            }
            return null;
        });
    }

    private record DrainedOwnership(ExecutionOwnershipObservation observation, ExecutionAnchor releaseGrant) {}

    private Optional<DrainedOwnership> drainedOwnership(Authority current, ExecutionAnchor grant,
            Instant absolute, MetaCallDeadline budget) {
        requireSettled(grant.executionId());
        var observed = readOwnership(current, grant.executionId(), absolute, 0);
        if (!observed.hasOwner()) return Optional.empty();
        var persisted = observed.getOwner();
        if (!persisted.hasCoordinatorWork()) return Optional.of(new DrainedOwnership(observed, grant));
        if (!coordinatorWork.matches(grant, persisted) || !coordinatorWork.ownsMarker(persisted)) {
            return Optional.empty();
        }
        var joined = persisted.getCoordinatorWork().getExited()
                ? new DrainedOwnership(observed, grant) : confirmLocalExit(current, grant, observed, absolute, budget);
        coordinatorWork.exited(grant);
        reservations.ifPresent(locators -> locators.clear(grant.fencingToken()));
        return Optional.of(joined);
    }

    private boolean finish(ExecutionAnchor anchor, Release release) {
        return roster.changeLease((absolute, budget) -> {
            Objects.requireNonNull(anchor, "anchor");
            Authority current = authority(budget);
            requireRegistered(current, budget);
            if (!anchor.ownerId().equals(current.fence().getIdentity().getCoordinatorId())
                    || !anchor.ownerIncarnation().equals(current.fence().getIdentity().getIncarnation())) {
                return false;
            }
            ExecutionOwnershipObservation observation;
            var releaseGrant = anchor;
            if (release == Release.LOCALLY_DRAINED) {
                var drained = drainedOwnership(current, anchor, absolute, budget);
                if (drained.isEmpty()) return false;
                var joined = drained.orElseThrow();
                observation = joined.observation();
                releaseGrant = joined.releaseGrant();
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
            requireRegistered(current, budget);
            // A newer lease may have raced the local close. Never mutate a substituted version here.
            if (!actual.equals(releaseGrant) || release != Release.YIELD && !observation.getRetirementReady()) {
                if (release.canDefer()) deferRetirement(observation);
                return false;
            }
            var action = releaseAction(persisted, release);
            var response = submit(current.client().begin(action, absolute),
                    release == Release.LOCALLY_DRAINED ? absolute : null);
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
            MetaExecutionGrants.requireReleased(response, persisted);
            if (action.hasRetireOwner()) recordRetirement(response.getReceipt());
            coordinatorWork.exited(anchor);
            return true;
        });
    }

    private DrainedOwnership confirmLocalExit(Authority current, ExecutionAnchor grant,
            ExecutionOwnershipObservation observed, Instant absolute, MetaCallDeadline budget) {
        String id = grant.executionId();
        var releaseGrant = grant;
        var response = submitExit(current, observed.getOwner(), absolute, budget);
        if (response.hasRejected() && response.getRejected().getReason() == ExecutionOwnerRejected.Reason.CONFLICT) {
            // An explicit CAS rejection permits one re-selection. Missing or uncertain receipts stay fenced.
            requireRegistered(current, budget);
            requireSettled(id);
            var fresh = readOwnership(current, id, absolute, observed.getApplied().getIndex());
            requireRegistered(current, budget);
            requireSettled(id);
            switch (coordinatorWork.exitSuccessor(grant, observed, fresh)) {
                case EXITED -> {
                    return new DrainedOwnership(fresh, grant);
                }
                case RENEWED -> {
                    observed = fresh;
                    releaseGrant = anchor(fresh.getOwner().getAnchor());
                    response = submitExit(current, fresh.getOwner(), absolute, budget);
                }
                default -> throw new IllegalStateException("Coordinator work exit conflict is unresolved");
            }
        }
        if (response.hasRejected()) {
            throw new IllegalStateException("Coordinator work exit rejected: " + response.getRejected().getReason());
        }
        MetaCoordinatorWork.requireCommitted(response, observed);
        requireRegistered(current, budget);
        var confirmed = readOwnership(current, id, absolute, response.getReceipt().getAppliedRevision());
        coordinatorWork.requireExit(confirmed, response);
        // A second renewal may advance just the row version within the same clock tick.
        // The reconfirmed lease is eligible for immediate retirement only at the exact exit receipt.
        return new DrainedOwnership(confirmed,
                confirmed.getOwner().equals(response.getReceipt().getAnchor()) ? releaseGrant : grant);
    }

    private ExecutionOwnerMutationResponse submitExit(Authority current, PersistedExecutionOwnership owner,
            Instant absolute, MetaCallDeadline budget) {
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(owner.getAnchor().getExecutionId())
                .setOperationId(operationId()).setExitCoordinatorWork(coordinatorWork.action(expected(owner))).build();
        requireRegistered(current, budget);
        return submit(current.client().begin(request, absolute), absolute);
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

    private static void recordRetirement(ExecutionOwnerMutationReceipt receipt) {
        var owner = receipt.getAnchor();
        if (!owner.getRetired()) throw new IllegalStateException("Retirement receipt retained a live owner");
        LOG.info("event=meta_execution_retired queryHash={} revision={}",
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(owner.getAnchor().getExecutionId()),
                receipt.getAppliedRevision());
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
            MetaExecutionGrants.requireOwnProcess(current.fence(), ownerId, ownerIncarnation);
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
            coordinatorWork.yieldedAll();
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
            Authority current = authority(budget);
            requireReady(current, budget);
            MetaExecutionGrants.requireOwnProcess(current.fence(), newOwnerId, newOwnerIncarnation);
            if (maxBatchSize > maxAnchors) {
                throw new IllegalArgumentException("Expired execution claim exceeds selected client bound");
            }
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId())
                    .setClaimExpired(ExecutionClaimExpired.newBuilder()
                            .setLeaseMillis(leaseDuration.toMillis()).setMaxBatch(maxBatchSize))
                    .build();
            return grant(current, current.client().begin(action, absolute), budget, leaseDuration, Optional.empty()).anchors();
        });
    }

    @Override
    public boolean isQueryRetired(String executionId) {
        return roster.shared((absolute, budget) -> {
            Objects.requireNonNull(executionId, "executionId");
            return readPersisted(authority(budget), executionId, absolute)
                    .map(PersistedExecutionOwnership::getRetired).orElse(false);
        });
    }

    @Override
    public Optional<ExecutionAnchor> current(String executionId) {
        return roster.shared((absolute, budget) -> {
            Objects.requireNonNull(executionId, "executionId");
            Authority current = authority(budget);
            requireSettled(executionId);
            var observed = readPersisted(current, executionId, absolute);
            if (observed.isEmpty()) return Optional.empty();
            var persisted = observed.orElseThrow();
            var actual = persisted.getAnchor();
            var process = current.fence().getIdentity();
            if (actual.getOwnerId().equals(process.getCoordinatorId())
                    && actual.getOwnerIncarnation().equals(process.getIncarnation())) {
                requireSettled(executionId);
                requireRegistered(current, budget);
            }
            return live(persisted) ? Optional.of(anchor(actual)) : Optional.empty();
        });
    }

    private record Grant(List<ExecutionAnchor> anchors, OptionalLong publicationRevision) {
        Optional<QueryAcquisition> query() {
            return anchors.stream().findFirst().map(anchor ->
                    new QueryAcquisition(anchor, OptionalLong.of(publicationRevision.orElseThrow())));
        }
    }

    private Grant grant(Authority current, ExecutionOwnerOperation operation,
            MetaCallDeadline budget, Duration leaseDuration, Optional<PersistedExecutionOwnership> previous) {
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
                    case CONFLICT, PROTECTED, CAPACITY -> {
                        LOG.warn("event=meta_execution_grant_denied executionId={} action={} reason={}",
                                original.getExecutionId(), original.getActionCase(), reason);
                        yield new Grant(List.of(), OptionalLong.empty());
                    }
                    default -> throw new IllegalStateException("Meta execution owner rejected grant: " + reason);
                };
            }
            if (receipt == null) throw new IllegalStateException("Missing exact Meta execution grant receipt");
            if (previous.isPresent() && !MetaExecutionGrants.TenantCharge.of(previous.orElseThrow())
                    .matches(receipt.getAnchor())) {
                throw new IllegalStateException("Replacement changed the original execution binding");
            }
            var result = MetaExecutionGrants.liveRoster(current.fence(), granted(receipt), leaseDuration);
            requireReady(current, budget);
            delivered = true;
            return new Grant(result, receipt.hasPublicationRevision()
                    ? OptionalLong.of(receipt.getPublicationRevision()) : OptionalLong.empty());
        } finally {
            synchronized (this) {
                if (!delivered && receipt != null) withhold(operation, receipt);
                granting.remove(original.getExecutionId());
            }
        }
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
        if ((original.hasReserveCoordinatorWork() || original.hasSealShuffle())
                && bulk != null && bulk.original().hasRenewOwned()) pending--;
        if ((executionId.isEmpty() && (!granting.isEmpty() || !unresolved.isEmpty()))
                || count > maxAnchors - granting.size() - pending - withheld.size()) {
            throw new IllegalStateException("Meta execution grant conflicts with pending work or exceeds bound");
        }
        granting.add(executionId);
    }

    private void withhold(ExecutionOwnerOperation operation, ExecutionOwnerMutationReceipt receipt) {
        var original = operation.original();
        long revision = receipt.getAppliedRevision();
        if (original.hasAcquireFresh() || original.hasAcquireQualityRead()) {
            var release = original.hasAcquireQualityRead() || original.getAcquireFresh().hasTenantPermit()
                    ? Release.RETIRE : Release.YIELD;
            withheld.put(original.getExecutionId(), Withheld.pending(revision, receipt.getAnchor(), release));
            return;
        }
        var version = receipt.hasAnchor() ? OptionalLong.of(receipt.getAnchor().getVersion()) : OptionalLong.empty();
        var binding = receipt.hasAnchor() ? Optional.of(MetaExecutionGrants.TenantCharge.of(receipt.getAnchor()))
                : Optional.<MetaExecutionGrants.TenantCharge>empty();
        for (var value : granted(receipt)) {
            withheld.put(value.getExecutionId(), new Withheld(revision, anchor(value), version, 1, binding,
                    Optional.empty()));
        }
    }

    private static boolean fencesRoster(ExecutionOwnerOperation operation) {
        return !operation.isCoordinatorWork() && !operation.isShuffleSeal();
    }

    // Unresolved grants and releases fence roster changes. Markers and seals fence only their execution.
    // Bound each tick to one status read, rotating markers so one missing receipt cannot starve the rest.
    private void resolveOutstanding(Authority current, List<ExecutionAnchor> retired) {
        ExecutionOwnerOperation operation;
        synchronized (this) {
            if (unresolved.isEmpty()) return;
            operation = unresolved.values().stream().filter(MetaExecutionAnchorStore::fencesRoster)
                    .findFirst().orElseGet(() -> unresolved.values().iterator().next());
            if (!fencesRoster(operation)) {
                String id = operation.original().getExecutionId();
                unresolved.put(id, unresolved.remove(id));
            }
        }
        if (!fencesRoster(operation)) {
            resolveLocalEffect(current, operation);
            return;
        }
        var original = operation.original();
        ResolveExecutionOwnerResponse status;
        try {
            status = operation.reconcileOwnership(
                    MetaCallDeadline.absoluteAfter(STATUS_BUDGET), current.membership());
        } catch (StatusRuntimeException failure) {
            throw new IllegalStateException("Meta execution owner status RPC failed: "
                    + failure.getStatus().getCode(), failure);
        }
        if (operation.unresolved()) {
            throw new IllegalStateException("Original execution ownership remains unresolved");
        }
        if (original.hasRetireOwner() && status.hasReceipt()) recordRetirement(status.getReceipt());
        synchronized (this) {
            if (original.hasRetireOwner() && status.hasReceipt()) {
                var pending = withheld.get(original.getExecutionId());
                var committed = status.getReceipt().getAnchor().getAnchor();
                // A released anchor can have a zero-length interval. Match the exact pending
                // predecessor by its globally unique token instead of minting a live grant.
                if (pending != null && pending.grant().fencingToken() == committed.getFencingToken()) {
                    retired.add(pending.grant());
                }
            }
            // A proven absence releases only this local fence. Only an exact historical receipt
            // can hide an undelivered grant. Never publish old leases from a recovered renewal.
            if (status.hasReceipt() && (original.hasAcquireFresh() || original.hasAcquireQualityRead()
                    || original.hasReplaceExpired() || original.hasClaimExpired())) {
                withhold(operation, status.getReceipt());
            }
            unresolved.remove(original.getExecutionId(), operation);
        }
    }

    private void resolveLocalEffect(Authority current, ExecutionOwnerOperation operation) {
        String id = operation.original().getExecutionId();
        try {
            var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(1));
            if (operation.isShuffleSeal()) {
                var status = operation.reconcileOwnership(deadline, current.membership());
                if (operation.unresolved()) return;
                if (status.hasReceipt()) rememberSeal(operation.original(), status.getReceipt());
            } else if (!operation.reconcileCoordinatorWork(deadline, current.membership())) {
                return;
            }
            synchronized (this) {
                unresolved.remove(id, operation);
            }
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code != io.grpc.Status.Code.UNAVAILABLE && code != io.grpc.Status.Code.DEADLINE_EXCEEDED) {
                throw new IllegalStateException("Meta execution effect status RPC failed: " + code, failure);
            }
            LOG.warn("event=meta_execution_effect_pending queryId={} action={} code={}",
                    id, operation.original().getActionCase(), code, failure);
        }
    }

    private List<ExecutionAnchor> recoverWithheld(Authority current, List<ExecutionAnchor> renewed,
            long revision, MetaCallDeadline budget, List<ExecutionAnchor> retired) {
        var checks = new ArrayList<ReleaseCheck>();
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
                    checks.add(new ReleaseCheck(hidden, value));
                    if (checks.size() == MAX_RELEASE_CHECKS) break;
                }
            }
        }
        if (!checks.isEmpty()) checkReleases(current, checks, revision, budget, retired);
        return List.copyOf(published);
    }

    private void checkReleases(Authority current, List<ReleaseCheck> checks, long revision, MetaCallDeadline budget,
            List<ExecutionAnchor> retired) {
        long reserve = budget.remainingNanos() - RELEASE_BUDGET.toNanos();
        if (reserve <= RELEASE_BUDGET.toNanos()) return;
        var absolute = MetaCallDeadline.absoluteAfter(RELEASE_BUDGET);
        var releaseBudget = MetaCallDeadline.start(absolute, RELEASE_BUDGET);
        for (var check : checks) {
            if (budget.remainingNanos() <= reserve) return;
            String id = check.renewed().executionId();
            synchronized (this) {
                // Rotate only attempted rows. A slow peer cannot starve the rest of the roster.
                if (withheld.get(id) != check.pending()) continue;
                withheld.put(id, withheld.remove(id));
            }
            try {
                releaseDeferred(current, check, revision, absolute, releaseBudget, retired);
            } catch (StatusRuntimeException | IllegalStateException failure) {
                LOG.error("event=meta_execution_release_pending queryId={} fencingToken={}",
                        id, check.renewed().fencingToken(), failure);
                // Preserve one unresolved release at a time for the next renewal to reconcile.
                return;
            }
        }
    }

    private void releaseDeferred(Authority current, ReleaseCheck check, long revision,
            Instant absolute, MetaCallDeadline budget, List<ExecutionAnchor> retired) {
        requireRegistered(current, budget);
        var renewed = check.renewed();
        var pending = check.pending();
        var observation = readOwnership(current, renewed.executionId(), absolute, revision);
        var observed = observation.getOwner();
        if (!observation.hasOwner() || !live(observed) || !renewed.equals(anchor(observed.getAnchor()))
                || observed.getRecoveryDrainState() != pending.drainState()
                || pending.binding().isPresent() && !pending.binding().orElseThrow().matches(observed)
                || (pending.version().isPresent() && observed.getVersion() <= pending.version().getAsLong())) {
            throw new IllegalStateException("Renewed execution changed before conditional release");
        }
        var release = pending.release().orElse(Release.YIELD);
        if (release == Release.RETIRE && !observation.getRetirementReady()) return;
        requireRegistered(current, budget);
        var next = Withheld.pending(observation.getApplied().getIndex(), observed, release);
        synchronized (this) {
            if (withheld.get(renewed.executionId()) != check.pending()
                    || unresolved.containsKey(renewed.executionId())) return;
            withheld.put(renewed.executionId(), next);
        }
        if (pending.release().isEmpty()) return;
        var action = releaseAction(observed, release);
        var response = submit(current.client().begin(action, absolute), absolute);
        MetaExecutionGrants.requireReleased(response, observed);
        if (action.hasRetireOwner()) recordRetirement(response.getReceipt());
        if (release == Release.RETIRE) retired.add(renewed);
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
            if (response.hasUnavailable()) {
                var request = operation.original();
                LOG.warn("event=meta_execution_outcome_unavailable executionId={} action={} reason={}",
                        request.getExecutionId(), request.getActionCase(), response.getUnavailable().getReason());
                return resolveUnknown(operation, null, statusLimit);
            }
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
            Instant deadline = MetaCallDeadline.absoluteAfter(STATUS_BUDGET);
            ResolveExecutionOwnerResponse resolved = operation.resolve(
                    statusLimit != null && statusLimit.isBefore(deadline) ? statusLimit : deadline);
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

    private Authority authority(MetaCallDeadline budget) {
        Authority cached = selected;
        if (cached != null) return cached;
        synchronized (this) {
            if (selected == null) {
                selected = Objects.requireNonNull(authority.apply(budget), "Meta execution authority");
            }
            return selected;
        }
    }

    private Authority requireRegistered(Authority current, MetaCallDeadline budget) {
        var active = Objects.requireNonNull(authority.apply(budget), "Meta execution authority");
        if (active.client() != current.client() || !active.fence().equals(current.fence())) {
            throw new IllegalStateException("Meta execution authority changed its selected process fence");
        }
        return active;
    }

    private void requireReady(Authority current, MetaCallDeadline budget) {
        requireRegistered(current, budget).requireReady().accept(budget);
        budget.requireLive();
    }

    private static ByteString operationId() {
        return ByteString.copyFromUtf8(UUID.randomUUID().toString());
    }
}
