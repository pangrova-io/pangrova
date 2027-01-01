package org.pangrova.shuffle.server;

import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange;
import org.pangrova.shuffle.security.enums.CapabilityOperation;
import org.pangrova.shuffle.server.ShuffleObjectStorage.ManifestWriteReceipt;

import static org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupCommand;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupLease;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupPlan;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupReceipt;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupStart;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeCommand;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeResult;
import static org.pangrova.shuffle.server.ShuffleServiceModel.PublishedPartition;
import static org.pangrova.shuffle.server.ShuffleServiceModel.RegisterCommand;

/** Durable allocation, finalization, and cleanup transaction boundary. */
interface ShuffleLifecycleStore extends ShuffleCleanupStore, AutoCloseable {

    /** Opens the exact finalized partition and durably pins its objects in one transaction. */
    default ReadAdmission openRead(String queryId, ExecutionOwnerIdentity owner, String shuffleId, int partitionId,
            long startSequence, long readUntilMs, long drainMillis) {
        return openRead(queryId, owner, shuffleId, partitionId, startSequence, null, readUntilMs, drainMillis);
    }

    ReadAdmission openRead(String queryId, ExecutionOwnerIdentity owner, String shuffleId, int partitionId,
            long startSequence, ReadRange range, long readUntilMs, long drainMillis);

    /** The provider path preserves the exact consumer attempt through acquisition and subsequent frame admission. */
    default ReadAdmission openTaskRead(TaskAttemptId consumer, String shuffleId, int partitionId,
            long startSequence, ReadRange range, long readUntilMs, long drainMillis) {
        return openRead(consumer.getQueryOrJobId(), consumer.getExecutionOwner(),
                shuffleId, partitionId, startSequence, range, readUntilMs, drainMillis);
    }

    default long grantTaskReadWindow(TaskAttemptId consumer, String shuffleId, long readUntilMs, UUID id) {
        return grantReadWindow(consumer.getQueryOrJobId(), consumer.getExecutionOwner(), id);
    }

    /** Renews frame and object-read admission under the exact live owner and pin. */
    long grantReadWindow(String queryId, ExecutionOwnerIdentity owner, UUID id);

    record ReadPin(UUID id, long protectedForMillis) {}

    record ReadAdmission(PublishedPartition published, ReadPin pin) {}

    void releaseRead(UUID id);

    /** Requires the exact owner to hold a live execution anchor open for data admission. */
    void requireLiveOwner(String queryId, ExecutionOwnerIdentity owner);

    /** Fenced Coordinator recovery of cleanup access, including the original terminal receipt. */
    void recoverCleanupAccess(
            String queryId, ExecutionOwnerIdentity owner, long expiresAtMs);

    /** Fenced Coordinator recovery of a registered or finalized shuffle. */
    void recoverFinalizeAccess(
            String shuffleId, ExecutionOwnerIdentity owner, long expiresAtMs);

    /** Fenced monotonic renewal of durable shuffle and query-scope expiry. */
    void renewAccess(
            String queryId,
            String shuffleId,
            ExecutionOwnerIdentity owner,
            long expiresAtMs);

    /** Ordinary data renewal or the bounded, read-only authorization for a reserved original result. */
    long renewTaskAccess(String shuffleId, ExecutionOwnerIdentity owner, long expiresAtMs,
            TaskAttemptId attempt, CapabilityOperation operation, boolean coordinatorPeer);

    Allocation register(RegisterCommand command);

    Optional<Allocation> findAllocation(String shuffleId);

    FinalizeResult finalizeShuffle(FinalizeCommand command);

    /** Reads only exact original finalized metadata; it cannot transfer any allocation authority. */
    FinalizeResult observeFinalized(ShuffleServiceModel.FinalizedObservation request);

    String beginManifestWrite(Allocation allocation, String objectKey, long recoveryDelayMs);

    void settleManifestWrite(String reservation, String shuffleId, String objectKey);

    /** Acknowledges an exact PUT that the object store rejected, including after reservation expiry. */
    void settleRejectedManifestWrite(String reservation, String shuffleId, String objectKey);

    @Override
    void close();
}

/** Durable cleanup claim, paging, lease-renewal, and completion boundary. */
interface ShuffleCleanupStore {

    /** Settles an expired manifest PUT using the exact reservation on the stored object. */
    void settleVisibleManifestWrites(String shuffleId, List<ManifestWriteReceipt> receipts);

    /** Claims one durable prefix tombstone for a bounded compensation sweep. */
    Optional<String> claimUncertainSweep(String owner, long leaseMillis);

    /** Extends the exact sweep owner's lease before the next object-storage page. */
    void renewUncertainSweep(String shuffleId, String owner, long leaseMillis);

    /** Retires a completed final sweep or schedules another pass for an unresolved prefix. */
    void completeUncertainSweep(String shuffleId, String owner, long intervalMillis);

    CleanupStart beginCleanup(CleanupCommand command, CleanupLease lease);

    Optional<CleanupPlan> beginExpiredCleanup(CleanupLease lease);

    List<String> cleanupShuffles(
            CleanupPlan plan, String after, int limit, CleanupLease lease);

    void renewCleanup(CleanupPlan plan, CleanupLease lease);

    CleanupReceipt completeCleanup(CleanupPlan plan);
}

/** Executes one cleanup under a renewable durable lease using bounded pages. */
final class ShuffleCleanupCoordinator {
    private static final int PAGE_SIZE = 1_000;
    private static final long LEASE_MILLIS = 5 * 60 * 1_000L;
    private static final long UNCERTAIN_SWEEP_INTERVAL_MILLIS = 30_000L;

    private final ShuffleCleanupStore store;
    private final ShuffleObjectStorage objects;
    private final Clock clock;

    ShuffleCleanupCoordinator(
            ShuffleCleanupStore store,
            ShuffleObjectStorage objects,
            Clock clock) {
        this.store = store;
        this.objects = objects;
        this.clock = clock;
    }

    CleanupReceipt cleanup(CleanupCommand command) {
        String owner = UUID.randomUUID().toString();
        CleanupStart start = store.beginCleanup(command, lease(owner));
        return start instanceof CleanupPlan plan ? execute(plan) : (CleanupReceipt) start;
    }

    int recoverInterrupted(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("cleanup recovery limit must be positive");
        }
        int recovered = 0;
        while (recovered < limit) {
            String owner = UUID.randomUUID().toString();
            Optional<CleanupPlan> plan = store.beginExpiredCleanup(lease(owner));
            if (plan.isEmpty()) {
                break;
            }
            execute(plan.orElseThrow());
            recovered++;
        }
        return recovered;
    }

    int sweepUncertainPrefixes(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("uncertain sweep limit must be positive");
        }
        int swept = 0;
        while (swept < limit) {
            String owner = UUID.randomUUID().toString();
            Optional<String> shuffleId = store.claimUncertainSweep(owner, LEASE_MILLIS);
            if (shuffleId.isEmpty()) {
                break;
            }
            String id = shuffleId.orElseThrow();
            do {
                store.renewUncertainSweep(id, owner, LEASE_MILLIS);
            } while (deleteObjectPage(id, true));
            store.completeUncertainSweep(id, owner, UNCERTAIN_SWEEP_INTERVAL_MILLIS);
            swept++;
        }
        return swept;
    }

    private CleanupReceipt execute(CleanupPlan plan) {
        // The sealed scope authorizes the exact prefixes. Strongly consistent storage listing
        // includes both accepted objects and uploads that never entered the batch inventory.
        deleteObjectPrefixes(plan);
        return store.completeCleanup(plan);
    }

    private void deleteObjectPrefixes(CleanupPlan plan) {
        String shuffleAfter = null;
        while (true) {
            List<String> shuffleIds = store.cleanupShuffles(plan, shuffleAfter, PAGE_SIZE, lease(plan.leaseOwner()));
            for (String shuffleId : shuffleIds) {
                deleteObjectPrefix(plan, shuffleId);
            }
            if (shuffleIds.size() < PAGE_SIZE) return;
            shuffleAfter = shuffleIds.get(shuffleIds.size() - 1);
        }
    }

    private void deleteObjectPrefix(CleanupPlan plan, String shuffleId) {
        do {
            store.renewCleanup(plan, lease(plan.leaseOwner()));
        } while (deleteObjectPage(shuffleId, plan.recoverWrites()));
    }

    private boolean deleteObjectPage(String shuffleId, boolean recoverWrites) {
        // A deleted version is not a stable continuation marker. The next bounded page starts at the prefix.
        var page = objects.listVersions(shuffleId + "/", PAGE_SIZE);
        if (recoverWrites) {
            String nodePrefix = ShufflePartitionManifest.nodePrefix(shuffleId);
            var receipts = page.versions().stream()
                    .filter(version -> !version.deleteMarker() && version.key().startsWith(nodePrefix))
                    .map(objects::manifestWriteReceipt).flatMap(Optional::stream).toList();
            if (!receipts.isEmpty()) {
                store.settleVisibleManifestWrites(shuffleId, receipts);
            }
        }
        objects.deleteVersions(shuffleId + "/", page.versions());
        return page.truncated();
    }

    private CleanupLease lease(String owner) {
        long now = clock.millis();
        return new CleanupLease(owner, now, Math.addExact(now, LEASE_MILLIS));
    }
}
