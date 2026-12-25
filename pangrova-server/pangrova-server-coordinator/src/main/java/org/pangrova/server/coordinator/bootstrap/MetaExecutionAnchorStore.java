package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.ExecutionOwnerClient;
import org.pangrova.metastore.client.ExecutionOwnerOperation;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionClaimExpired;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionRenewOwned;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwned;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Sole Meta-backed Coordinator execution-owner store in Meta mode.
 * Individual fencing tokens, lease duration, bounded ownership and global
 * budget occupancy are committed by MetaServer's ExecutionOwnerService.
 * There is no PostgreSQL execution-anchor fallback.
 */
final class MetaExecutionAnchorStore implements ExecutionAnchorStore {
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

    MetaExecutionAnchorStore(Supplier<Authority> authority, int maxAnchors) {
        this.authority = Objects.requireNonNull(authority, "authority");
        if (maxAnchors <= 0) throw new IllegalArgumentException("Invalid Meta execution anchor bound");
        this.maxAnchors = maxAnchors;
    }

    @Override
    public Optional<ExecutionAnchor> tryAcquire(String executionId, String ownerId,
            String ownerIncarnation, Duration leaseDuration) {
        requireIdentity(executionId, ownerId, ownerIncarnation, leaseDuration);
        Authority current = authority();
        current.requireReady().run();
        requireOwnProcess(current, ownerId, ownerIncarnation);
        var observed = readPersisted(current, executionId);
        if (observed.isPresent()) {
            var owner = observed.orElseThrow();
            var existing = anchor(owner.getAnchor());
            if (existing.expiresAt().isAfter(Instant.now())) return Optional.empty();
            var action = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(operationId()).setExecutionId(executionId)
                    .setReplaceExpired(ExecutionReplaceExpired.newBuilder()
                            .setExpected(expected(owner)).setLeaseMillis(leaseDuration.toMillis()))
                    .build();
            return acquireOrReplace(current, action, leaseDuration);
        }
        var action = ExecutionOwnerMutationRequest.newBuilder()
                .setOperationId(operationId()).setExecutionId(executionId)
                .setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(leaseDuration.toMillis()))
                .build();
        return acquireOrReplace(current, action, leaseDuration);
    }

    private Optional<ExecutionAnchor> acquireOrReplace(Authority current, ExecutionOwnerMutationRequest action,
            Duration leaseDuration) {
        var operation = current.client().begin(action, deadline());
        ExecutionOwnerMutationResponse response = submit(operation);
        if (response.hasRejected()) {
            int reason = response.getRejected().getReasonValue();
            if (reason == 4 || reason == 5 || reason == 6) return Optional.empty();
            throw new IllegalStateException(
                    "Meta execution owner rejected exact acquisition: " + response.getRejected().getReason());
        }
        if (!response.hasReceipt() || !response.getReceipt().hasAnchor()) {
            throw new IllegalStateException("Missing exact Meta execution acquisition receipt");
        }
        var persisted = response.getReceipt().getAnchor();
        var acquired = anchor(persisted.getAnchor());
        if (!acquired.ownerId().equals(actionOwner(current).getIdentity().getCoordinatorId())
                || acquired.expiresAt().isAfter(Instant.now().plus(leaseDuration).plusSeconds(5))) {
            throw new IllegalStateException("Meta execution acquisition receipt changed its exact owner or lease");
        }
        return Optional.of(acquired);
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
        var response = submit(current.client().begin(action, deadline()));
        if (response.hasRejected()) {
            throw new IllegalStateException(
                    "Meta execution renewal rejected: " + response.getRejected().getReason());
        }
        if (!response.hasReceipt()) throw new IllegalStateException("Missing exact Meta execution renewal receipt");
        var receipt = response.getReceipt();
        if (receipt.hasOwnedLeaseCapacity()) return List.of();
        if (!receipt.hasRenewedOwned()) throw new IllegalStateException("Unexpected Meta execution renewal result");
        return anchors(receipt.getRenewedOwned().getAnchorsList());
    }

    @Override
    public boolean release(ExecutionAnchor anchor) {
        Objects.requireNonNull(anchor, "anchor");
        Authority current = authority();
        var observed = readPersisted(current, anchor.executionId());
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
        Authority current = authority();
        current.requireReady().run();
        requireOwnProcess(current, newOwnerId, newOwnerIncarnation);
        if (maxBatchSize > maxAnchors) {
            throw new IllegalArgumentException("Expired execution claim exceeds selected client bound");
        }
        var action = ExecutionOwnerMutationRequest.newBuilder()
                .setOperationId(operationId())
                .setClaimExpired(ExecutionClaimExpired.newBuilder()
                        .setLeaseMillis(leaseDuration.toMillis()).setMaxBatch(maxBatchSize))
                .build();
        var response = submit(current.client().begin(action, deadline()));
        if (response.hasRejected()) {
            int reason = response.getRejected().getReasonValue();
            if (reason == 4 || reason == 5 || reason == 6) return List.of();
            throw new IllegalStateException(
                    "Meta expired execution claim rejected: " + response.getRejected().getReason());
        }
        if (!response.hasReceipt() || !response.getReceipt().hasClaimedExpired()) {
            throw new IllegalStateException("Missing exact Meta expired execution claim receipt");
        }
        return anchors(response.getReceipt().getClaimedExpired().getAnchorsList());
    }

    @Override
    public boolean isQueryRetired(String executionId) {
        Objects.requireNonNull(executionId, "executionId");
        var observed = readPersisted(authority(), executionId);
        if (observed.isEmpty()) return true;
        return !anchor(observed.orElseThrow().getAnchor()).expiresAt().isAfter(Instant.now());
    }

    @Override
    public Optional<ExecutionAnchor> current(String executionId) {
        Objects.requireNonNull(executionId, "executionId");
        var observed = readPersisted(authority(), executionId);
        if (observed.isEmpty()) return Optional.empty();
        var anchor = anchor(observed.orElseThrow().getAnchor());
        return anchor.expiresAt().isAfter(Instant.now()) ? Optional.of(anchor) : Optional.empty();
    }

    private Optional<PersistedExecutionOwnership> readPersisted(Authority current, String executionId) {
        ReadExecutionOwnershipResponse response = current.client().read(executionId, deadline());
        if (response.hasUnavailable()) {
            throw new IllegalStateException(
                    "Meta execution ownership unavailable: " + response.getUnavailable().getReason());
        }
        if (!response.hasObservation()) throw new IllegalStateException("Missing Meta execution ownership observation");
        var observation = response.getObservation();
        if (observation.hasOwner()) return Optional.of(observation.getOwner());
        if (observation.hasMissing()) return Optional.empty();
        throw new IllegalStateException("Missing Meta execution ownership value");
    }

    private ExecutionOwnerMutationResponse submit(ExecutionOwnerOperation operation) {
        try {
            var response = operation.submit();
            if (response.hasUnavailable()) return resolveUnknown(operation, response.getUnavailable().getReason());
            return response;
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code == io.grpc.Status.Code.UNAVAILABLE || code == io.grpc.Status.Code.DEADLINE_EXCEEDED) {
                return resolveUnknown(operation, null, failure);
            }
            throw new IllegalStateException("Meta execution owner RPC failed: " + code, failure);
        }
    }

    private ExecutionOwnerMutationResponse resolveUnknown(ExecutionOwnerOperation operation, Object reason) {
        return resolveUnknown(operation, reason, null);
    }

    private ExecutionOwnerMutationResponse resolveUnknown(ExecutionOwnerOperation operation, Object reason,
            Throwable original) {
        if (!operation.unresolved()) {
            throw new IllegalStateException("Meta execution owner outcome is unavailable", original);
        }
        try {
            ResolveExecutionOwnerResponse resolved = operation.resolve(statusDeadline());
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

    private static List<ExecutionAnchor> anchors(List<CurrentExecutionAnchor> values) {
        var result = new ArrayList<ExecutionAnchor>(values.size());
        for (var value : values) result.add(anchor(value));
        return List.copyOf(result);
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
