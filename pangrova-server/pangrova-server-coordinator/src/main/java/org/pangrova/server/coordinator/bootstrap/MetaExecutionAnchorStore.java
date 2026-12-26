package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.ExecutionOwnerClient;
import org.pangrova.metastore.client.ExecutionOwnerOperation;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionClaimExpired;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionRenewOwned;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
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
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Sole Meta-backed Coordinator execution-owner store in Meta mode.
 * Individual fencing tokens, lease duration, bounded ownership and global
 * budget occupancy are committed by MetaServer's ExecutionOwnerService.
 * There is no PostgreSQL execution-anchor fallback.
 */
@ThreadSafe
final class MetaExecutionAnchorStore implements ExecutionAnchorStore {
    private static final Logger LOG = LoggerFactory.getLogger(MetaExecutionAnchorStore.class);
    private static final Duration OPERATION_BUDGET = Duration.ofSeconds(8);
    private static final Duration STATUS_BUDGET = Duration.ofSeconds(5);

    record Authority(ExecutionOwnerClient client, CoordinatorProcessFence fence, Runnable requireReady) {
        Authority {
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(fence, "fence");
            Objects.requireNonNull(requireReady, "requireReady");
        }
    }

    private final Supplier<Authority> authority;
    private final int maxAnchors;
    private volatile Authority selected;
    // Local suppression only. Never infer a committed operation from a current-owner read.
    private final Set<String> granting = new HashSet<>();
    private final Map<String, ExecutionOwnerOperation> unresolved = new LinkedHashMap<>();
    private final Map<String, Withheld> withheld = new LinkedHashMap<>();

    private record Withheld(ExecutionOwnerOperation operation, long revision, ExecutionAnchor grant) {
        boolean matchesFresh(ExecutionAnchor renewed, long renewalRevision) {
            return renewed != null && operation.original().hasAcquireFresh()
                    && Long.compareUnsigned(renewalRevision, revision) > 0
                    && grant.executionId().equals(renewed.executionId())
                    && grant.ownerId().equals(renewed.ownerId())
                    && grant.ownerIncarnation().equals(renewed.ownerIncarnation())
                    && grant.fencingToken() == renewed.fencingToken()
                    && grant.acquiredAt().equals(renewed.acquiredAt());
        }
    }

    MetaExecutionAnchorStore(Supplier<Authority> authority, int maxAnchors) {
        this.authority = Objects.requireNonNull(authority, "authority");
        if (maxAnchors <= 0) throw new IllegalArgumentException("Invalid Meta execution anchor bound");
        this.maxAnchors = maxAnchors;
    }

    @Override
    public Optional<ExecutionAnchor> tryAcquire(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration) {
        requireIdentity(executionId, ownerId, ownerIncarnation, leaseDuration);
        Instant absolute = deadline();
        var budget = MetaCallDeadline.start(absolute, OPERATION_BUDGET);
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
            var existing = anchor(owner.getAnchor());
            if (existing.expiresAt().isAfter(Instant.now())) return Optional.empty();
            action.setReplaceExpired(ExecutionReplaceExpired.newBuilder()
                    .setExpected(expected(owner)).setLeaseMillis(leaseDuration.toMillis()));
        } else {
            action.setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(leaseDuration.toMillis()));
        }
        return grant(current, current.client().begin(action.build(), absolute), budget, leaseDuration)
                .stream().findFirst();
    }

    @Override
    public Optional<QueryAcquisition> tryAcquireLimitedQuery(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration, String tenantId, int maxConcurrentQueries) {
        throw new UnsupportedOperationException(
                "Meta execution anchors do not model PostgreSQL tenant concurrency slots");
    }

    @Override
    public Optional<QueryAcquisition> tryAcquireQualityRead(String executionId, ExecutionAnchor parent,
            Duration leaseDuration, String tenantId) {
        throw new UnsupportedOperationException("Meta execution anchors do not model quality-read parent links");
    }

    @Override
    public List<ExecutionAnchor> renewOwned(String ownerId, String ownerIncarnation, Duration leaseDuration) {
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
        Instant absolute = deadline();
        var budget = MetaCallDeadline.start(absolute, OPERATION_BUDGET);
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
    }

    @Override
    public boolean release(ExecutionAnchor anchor) {
        Objects.requireNonNull(anchor, "anchor");
        Authority current = authority();
        var observed = readPersisted(current, anchor.executionId(), deadline());
        if (observed.isEmpty()) return false;
        var persisted = observed.orElseThrow();
        var actual = anchor(persisted.getAnchor());
        if (!actual.equals(anchor) || !actual.ownerId().equals(actionOwner(current).getIdentity().getCoordinatorId())
                || !actual.ownerIncarnation().equals(actionOwner(current).getIdentity().getIncarnation())
                || !actual.expiresAt().isAfter(Instant.now())) {
            return false;
        }
        var action = ExecutionOwnerMutationRequest.newBuilder()
                .setOperationId(operationId()).setExecutionId(anchor.executionId())
                .setYieldOwner(ExecutionYieldOwner.newBuilder().setExpected(expected(persisted)))
                .build();
        var response = submit(current.client().begin(action, deadline()));
        if (response.hasRejected()) {
            int reason = response.getRejected().getReasonValue();
            if (reason == 4 || reason == 5) return false;
            throw new IllegalStateException(
                    "Meta execution release rejected: " + response.getRejected().getReason());
        }
        if (!response.hasReceipt() || !response.getReceipt().hasAnchor()) {
            throw new IllegalStateException("Missing exact Meta execution release receipt");
        }
        return true;
    }

    @Override
    public boolean releaseLocallyDrainedQuery(ExecutionAnchor anchor) {
        return release(anchor);
    }

    @Override
    public boolean releaseDrainedQuery(ExecutionAnchor anchor, boolean remoteShuffle) {
        return release(anchor);
    }

    @Override
    public boolean yield(ExecutionAnchor anchor) {
        return release(anchor);
    }

    @Override
    public int yieldOwned(String ownerId, String ownerIncarnation) {
        Authority current = selected;
        if (current == null) return 0;
        requireOwnProcess(current, ownerId, ownerIncarnation);
        var action = ExecutionOwnerMutationRequest.newBuilder()
                .setOperationId(operationId()).setYieldOwned(ExecutionYieldOwned.getDefaultInstance()).build();
        var response = submit(current.client().begin(action, deadline()));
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
    }

    @Override
    public List<ExecutionAnchor> claimExpired(String newOwnerId, String newOwnerIncarnation,
            Duration leaseDuration, int maxBatchSize) {
        Objects.requireNonNull(newOwnerId, "newOwnerId");
        Objects.requireNonNull(newOwnerIncarnation, "newOwnerIncarnation");
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        if (newOwnerId.isBlank() || newOwnerIncarnation.isBlank() || leaseDuration.isZero()
                || leaseDuration.isNegative() || maxBatchSize <= 0) {
            throw new IllegalArgumentException("Invalid Meta expired execution claim");
        }
        Instant absolute = deadline();
        var budget = MetaCallDeadline.start(absolute, OPERATION_BUDGET);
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
    }

    @Override
    public boolean isQueryRetired(String executionId) {
        Objects.requireNonNull(executionId, "executionId");
        var observed = readPersisted(authority(), executionId, deadline());
        if (observed.isEmpty()) return true;
        return !anchor(observed.orElseThrow().getAnchor()).expiresAt().isAfter(Instant.now());
    }

    @Override
    public Optional<ExecutionAnchor> current(String executionId) {
        Objects.requireNonNull(executionId, "executionId");
        Authority current = authority();
        requireSettled(executionId);
        var observed = readPersisted(current, executionId, deadline());
        if (observed.isEmpty()) return Optional.empty();
        var anchor = anchor(observed.orElseThrow().getAnchor());
        var process = current.fence().getIdentity();
        if (anchor.ownerId().equals(process.getCoordinatorId())
                && anchor.ownerIncarnation().equals(process.getIncarnation())) {
            requireSettled(executionId);
            requireRegistered(current);
        }
        return anchor.expiresAt().isAfter(Instant.now()) ? Optional.of(anchor) : Optional.empty();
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
                int reason = response.getRejected().getReasonValue();
                if (reason == 4 || reason == 5 || reason == 6) return List.of();
                throw new IllegalStateException(
                        "Meta execution owner rejected grant: " + response.getRejected().getReason());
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
            throw new IllegalStateException("Meta execution grant is unresolved or not delivered");
        }
    }

    private synchronized void reserve(ExecutionOwnerMutationRequest original) {
        var executionId = original.getExecutionId();
        requireSettled(executionId);
        int count = original.hasClaimExpired() ? original.getClaimExpired().getMaxBatch() : 1;
        if ((executionId.isEmpty() && (!granting.isEmpty() || !unresolved.isEmpty()))
                || count > maxAnchors - granting.size() - unresolved.size() - withheld.size()) {
            throw new IllegalStateException("Meta execution grant conflicts with pending work or exceeds bound");
        }
        granting.add(executionId);
    }

    private void withhold(ExecutionOwnerOperation operation, ExecutionOwnerMutationReceipt receipt) {
        for (var value : granted(receipt)) {
            withheld.put(value.getExecutionId(), new Withheld(operation, receipt.getAppliedRevision(), anchor(value)));
        }
    }

    // The client also fences process-wide mutations while an original is unknown. Only a status read
    // of that exact original can clear the fence. A late answer never becomes a new grant.
    private void resolveOutstanding() {
        ExecutionOwnerOperation operation;
        synchronized (this) {
            if (unresolved.isEmpty()) return;
            operation = unresolved.values().iterator().next();
        }
        var receipt = resolveUnknown(operation, null, statusDeadline()).getReceipt();
        var original = operation.original();
        synchronized (this) {
            if (original.hasAcquireFresh() || original.hasReplaceExpired() || original.hasClaimExpired()) {
                withhold(operation, receipt);
            }
            unresolved.remove(original.getExecutionId(), operation);
        }
    }

    private List<ExecutionAnchor> recoverWithheld(Authority current, List<ExecutionAnchor> renewed,
            long revision, MetaCallDeadline budget) {
        ExecutionAnchor recover = null;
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
                if (hidden.matchesFresh(value, revision)) {
                    recover = value;
                    break;
                }
            }
            // A changed or unavailable row cannot starve other independent recoveries.
            if (recover != null) withheld.put(recover.executionId(), withheld.remove(recover.executionId()));
        }
        // Bound cleanup to one previously unissued fresh lease per tick, after renewing existing work.
        // A recovery claim can carry a predecessor's work. Never infer its physical exit from a grant.
        if (recover != null && budget.remainingNanos() > Duration.ofSeconds(2).toNanos()) {
            try {
                yieldUndelivered(current, recover, revision, MetaCallDeadline.absoluteAfter(Duration.ofSeconds(1)));
            } catch (StatusRuntimeException | IllegalStateException failure) {
                LOG.error("event=meta_undelivered_grant_pending queryId={} fencingToken={}",
                        recover.executionId(), recover.fencingToken(), failure);
            }
        }
        return List.copyOf(published);
    }

    private void yieldUndelivered(Authority current, ExecutionAnchor renewed, long revision, Instant absolute) {
        requireRegistered(current);
        var observed = readPersisted(current, renewed.executionId(), absolute, revision).orElseThrow(
                () -> new IllegalStateException("Missing freshly renewed execution"));
        if (observed.getRecoveryDrainState() != 0 || observed.getVersion() <= 1
                || !renewed.equals(anchor(observed.getAnchor())) || !renewed.expiresAt().isAfter(Instant.now())) {
            throw new IllegalStateException("Undelivered execution changed before conditional yield");
        }
        requireRegistered(current);
        var action = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(renewed.executionId())
                .setOperationId(operationId()).setYieldOwner(ExecutionYieldOwner.newBuilder()
                        .setExpected(expected(observed))).build();
        var response = submit(current.client().begin(action, absolute), absolute);
        if (!response.hasReceipt()) throw new IllegalStateException("Undelivered execution yield rejected");
        synchronized (this) {
            var entry = withheld.get(renewed.executionId());
            if (entry != null && entry.grant().fencingToken() == renewed.fencingToken()) {
                withheld.remove(renewed.executionId());
            }
        }
    }

    private Optional<PersistedExecutionOwnership> readPersisted(Authority current, String executionId,
            Instant absolute) {
        return readPersisted(current, executionId, absolute, 0);
    }

    private Optional<PersistedExecutionOwnership> readPersisted(Authority current, String executionId,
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
        if (observation.hasOwner()) return Optional.of(observation.getOwner());
        if (observation.hasMissing()) return Optional.empty();
        throw new IllegalStateException("Missing Meta execution ownership value");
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
            if (code == io.grpc.Status.Code.UNAVAILABLE || code == io.grpc.Status.Code.DEADLINE_EXCEEDED) {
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

    private static Instant deadline() {
        return Instant.now().plus(OPERATION_BUDGET).truncatedTo(ChronoUnit.MICROS);
    }

    private static Instant statusDeadline() {
        return Instant.now().plus(STATUS_BUDGET).truncatedTo(ChronoUnit.MICROS);
    }

    private static Instant instant(AnchorInstant value) {
        return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano());
    }
}
