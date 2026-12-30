package org.pangrova.shuffle.server;

import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.util.HashSet;
import java.util.Set;

/** Exposes deterministic time, authorization changes and CAS contention at the ledger boundary. */
final class ShuffleLedgerFixture implements MetaShuffleLedger {
    private final Set<TaskAttemptId> producers = new HashSet<>();
    private long now;
    private long revision = 1;
    private long ownerExpiry;
    private boolean retired;

    void retire() {
        retired = true;
        allocation = new Allocation(allocation.identity(), allocation.owner(), allocation.shape(),
                allocation.capabilityExpiresAtMs(), allocation.cleanupExpiresAtMs(), allocation.metadataVersion(),
                ShuffleAllocationState.CLEANING);
        revision++;
    }

    @Override
    public Snapshot readRetired(String id) { return retired ? readRetiring(id) : null; }
    private Allocation allocation;
    private byte[] batches = new byte[0];
    private Runnable beforeCommit = () -> {};

    ShuffleLedgerFixture(Allocation allocation, long now, long ownerExpiry) {
        this.allocation = allocation;
        this.now = now;
        this.ownerExpiry = ownerExpiry;
    }

    void authorize(TaskAttemptId attempt) {
        ShuffleAccessControl.requireProducerAttempt(allocation, attempt, -1);
        producers.add(attempt);
    }

    void revoke() {
        ownerExpiry = now;
    }

    void advance(long millis) {
        now = Math.addExact(now, millis);
    }

    void beforeCommit(Runnable action) {
        beforeCommit = action;
    }

    @Override
    public Snapshot read(String id) {
        if (retired || now >= ownerExpiry) throw new SecurityException("Owner lost");
        return readRetiring(id);
    }

    @Override
    public Snapshot readProducer(String id, TaskAttemptId task) {
        if (!producers.contains(task)) throw new SecurityException("Unissued attempt");
        return read(id);
    }

    @Override
    public Snapshot readOriginal(String id, ExecutionOwnerIdentity observingOwner) {
        if (allocation.owner().getFencingToken() >= observingOwner.getFencingToken()) {
            throw new SecurityException("Invalid successor");
        }
        return readRetiring(id);
    }

    @Override
    public Snapshot readRetiring(String id) {
        if (!allocation.identity().shuffleId().equals(id)) throw new IllegalArgumentException("Foreign shuffle");
        return new Snapshot(allocation, revision, now, ownerExpiry, batches);
    }

    @Override
    public void commit(Snapshot expected, byte[] next, boolean changed, boolean finalized, long validUntil) {
        var action = beforeCommit;
        beforeCommit = () -> {};
        action.run();
        if (now >= validUntil || now >= ownerExpiry) throw new SecurityException("Lost authority at commit");
        replace(expected, next);
        allocation = new Allocation(allocation.identity(), allocation.owner(), allocation.shape(),
                allocation.capabilityExpiresAtMs(), allocation.cleanupExpiresAtMs(),
                allocation.metadataVersion() + (changed ? 1 : 0),
                finalized ? ShuffleAllocationState.FINALIZED : allocation.state());
    }

    @Override
    public void settle(Snapshot expected, byte[] next) {
        MetaShuffleBatches.requireSettlement(expected, next);
        replace(expected, next);
    }

    void replace(Snapshot expected, byte[] next) {
        if (expected.revision() != revision) throw new IllegalStateException("Concurrent metadata change");
        revision++;
        batches = next.clone();
    }
}
