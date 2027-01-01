package org.pangrova.shuffle.server;

import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import org.pangrova.shuffle.server.ShuffleServiceModel.AllocationIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.AllocationShape;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.util.UUID;

/** Uses the production window issuer and codec at a controlled ledger revision. */
final class ReservedShuffleFixture {
    final String id;
    final ShuffleLedgerFixture ledger;
    private final MetaShuffleBatches batches;
    private final TaskAttemptId task;

    ReservedShuffleFixture(String id) {
        this.id = id;
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                .setOwnerIncarnation("boot").setFencingToken(1).build();
        var allocation = new Allocation(new AllocationIdentity(id, "q", 1, 2), owner,
                new AllocationShape(1, 1, new byte[32]), 100_000, 200_000, 1, ShuffleAllocationState.REGISTERED);
        ledger = new ShuffleLedgerFixture(allocation, 1, 100_000);
        batches = new MetaShuffleBatches(ledger);
        task = TaskAttemptId.newBuilder().setQueryOrJobId("q").setStageId(1).setPlanEpoch(2)
                .setPartitionId(0).setAttemptId(0).setFencingToken(7).setControlEpoch(3).setTaskId("p")
                .setExecutionOwner(owner).setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(UUID.randomUUID().toString())
                        .setIncarnationId(UUID.randomUUID().toString())).build();
        ledger.authorize(task);
    }

    UUID grant() {
        return UUID.fromString(batches.openWriteWindow(id, task, 60_000).reservation());
    }

    void settle(UUID reservation) {
        batches.settleWriteWindow(new ShuffleBatchStore.WriteGrant(reservation.toString(), 1, 1_000), id, task);
    }

    ShuffleBatchInventory inventory() {
        return MetaShuffleBatches.inventory(ledger.readRetiring(id));
    }

    long stages(ShuffleSubmissions.Phase phase) {
        return inventory().submissions.rows.values().stream().filter(entry -> entry.phase == phase).count();
    }
}
