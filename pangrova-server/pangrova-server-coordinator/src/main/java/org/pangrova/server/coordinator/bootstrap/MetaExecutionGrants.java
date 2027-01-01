package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Converts persisted leases and checks the exact grants a Coordinator can deliver to its runtime. */
final class MetaExecutionGrants {
    private MetaExecutionGrants() {}

    /** A permit owner and a linked reader share the tenant but never the same release scope. */
    record TenantCharge(String tenant, String parent, long parentToken) {
        static TenantCharge of(PersistedExecutionOwnership owner) {
            var link = owner.getQualityParent();
            return new TenantCharge(owner.getQueryTenant(), link.getExecutionId(), link.getFencingToken());
        }

        boolean matches(PersistedExecutionOwnership owner) {
            return equals(of(owner));
        }
    }

    static boolean sameGrant(ExecutionAnchor before, ExecutionAnchor after) {
        return before.executionId().equals(after.executionId()) && before.ownerId().equals(after.ownerId())
                && before.ownerIncarnation().equals(after.ownerIncarnation())
                && before.fencingToken() == after.fencingToken() && before.acquiredAt().equals(after.acquiredAt());
    }

    /** A renewal may extend this exact grant. A changed identity or shortened lease cannot replace it. */
    static boolean sameOrRenewed(ExecutionAnchor original, ExecutionAnchor current) {
        return current != null && sameGrant(original, current) && !current.expiresAt().isBefore(original.expiresAt());
    }

    static List<CurrentExecutionAnchor> granted(ExecutionOwnerMutationReceipt receipt) {
        if (receipt.hasClaimedExpired()) return receipt.getClaimedExpired().getAnchorsList();
        if (receipt.hasAnchor()) return List.of(receipt.getAnchor().getAnchor());
        throw new IllegalStateException("Unexpected Meta execution grant receipt");
    }

    static void requireOwnProcess(CoordinatorProcessFence fence, String ownerId, String ownerIncarnation) {
        var identity = fence.getIdentity();
        if (!identity.getCoordinatorId().equals(ownerId)
                || !identity.getIncarnation().equals(ownerIncarnation)) {
            throw new IllegalArgumentException(
                    "Meta execution anchor owner differs from the selected Coordinator process");
        }
    }

    static void requireIdentity(String executionId, String ownerId, String ownerIncarnation,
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
    static boolean live(PersistedExecutionOwnership owner) {
        return !owner.getRetired()
                && MetaWireCodec.decodeInstant(owner.getAnchor().getExpiresAt()).isAfter(Instant.now());
    }

    static ExecutionAnchor anchor(CurrentExecutionAnchor value) {
        return new ExecutionAnchor(value.getExecutionId(), value.getOwnerId(), value.getOwnerIncarnation(),
                value.getFencingToken(), MetaWireCodec.decodeInstant(value.getAcquiredAt()),
                MetaWireCodec.decodeInstant(value.getExpiresAt()));
    }

    static List<ExecutionAnchor> liveRoster(CoordinatorProcessFence fence,
            List<CurrentExecutionAnchor> values, Duration leaseDuration) {
        var result = new ArrayList<ExecutionAnchor>(values.size());
        for (var value : values) result.add(anchor(value));
        Instant now = Instant.now();
        for (var grant : result) requireLiveGrant(fence, grant, leaseDuration, now);
        return List.copyOf(result);
    }

    static void requireLiveGrant(CoordinatorProcessFence fence, ExecutionAnchor grant,
            Duration leaseDuration, Instant now) {
        requireOwnProcess(fence, grant.ownerId(), grant.ownerIncarnation());
        if (grant.acquiredAt().isAfter(now) || !grant.expiresAt().isAfter(now)
                || Duration.between(now, grant.expiresAt()).compareTo(leaseDuration) > 0) {
            throw new IllegalStateException("Meta execution grant outside its live lease");
        }
    }

    static void requireReleased(ExecutionOwnerMutationResponse response, PersistedExecutionOwnership prior) {
        if (!response.hasReceipt() || !response.getReceipt().hasAnchor()) {
            throw new IllegalStateException("Missing exact Meta execution release receipt");
        }
        var released = response.getReceipt().getAnchor();
        if (!TenantCharge.of(prior).matches(released)
                || released.getRecoveryDrainState() != prior.getRecoveryDrainState()
                || released.hasCoordinatorWork() != prior.hasCoordinatorWork()
                || !released.getCoordinatorWork().equals(prior.getCoordinatorWork())
                || !released.getAnchor().getAcquiredAt().equals(prior.getAnchor().getAcquiredAt())) {
            throw new IllegalStateException("Changed Meta execution recovery state or acquisition during release");
        }
    }

    static ExecutionExpectedOwner expected(PersistedExecutionOwnership persisted) {
        var anchor = persisted.getAnchor();
        if (!persisted.hasVersion() || persisted.getVersion() <= 0 || !anchor.hasFencingToken()
                || anchor.getFencingToken() <= 0) {
            throw new IllegalStateException("Persisted Meta execution ownership lacks its exact version or token");
        }
        return ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken())
                .setVersion(persisted.getVersion()).build();
    }
}
