package org.pangrova.worker.maintenance;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortResources;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

import java.util.Objects;
import java.util.function.Consumer;

/** Host Arrow suballocation for an already owned compaction stage; never a separate scheduler or ledger. */
final class WorkerCompactionNativeResources implements NativeSortResources, AutoCloseable {
    private final NativeSortBudget budget;
    private final RootAllocator allocator;
    private final NodeMemoryPool node;
    private final MemoryArbitrator arbitrator;
    private boolean inBatch;
    private boolean allocatorClosed;
    private boolean arbitratorReleased;
    private boolean nodeReleased;

    private WorkerCompactionNativeResources(NativeSortBudget budget, RootAllocator allocator,
            NodeMemoryPool node, MemoryArbitrator arbitrator) {
        this.budget = budget;
        this.allocator = allocator;
        this.node = node;
        this.arbitrator = arbitrator;
    }

    static WorkerCompactionNativeResources open(NativeSortBudget budget, StageResourceGrant grant,
            NodeMemoryPool node, MemoryArbitrator arbitrator) {
        budget.requireWithin(grant);
        Objects.requireNonNull(node, "Installed Worker node memory pool");
        Objects.requireNonNull(arbitrator, "Installed Worker memory arbitrator");
        long bytes = budget.hostArrowBytes();
        long nodeGranted = node.tryReserve(bytes);
        if (nodeGranted != bytes) {
            node.free(nodeGranted);
            throw new IllegalStateException("Compaction host Arrow memory is unavailable from the original node");
        }
        long sharedGranted = 0;
        try {
            // Actual pooled reservation, not a query allocation subject to the stale-query sweeper.
            // Velox growth consumes only its remaining allowance through the existing Native callback.
            sharedGranted = arbitrator.reserve(node, bytes);
            if (sharedGranted != bytes) {
                throw new IllegalStateException("Compaction host Arrow memory is unavailable from the shared budget");
            }
            return new WorkerCompactionNativeResources(budget, new RootAllocator(bytes), node, arbitrator);
        } catch (RuntimeException | Error failure) {
            arbitrator.release(node, sharedGranted);
            node.free(nodeGranted);
            throw failure;
        }
    }

    @Override public NativeSortBudget budget() {
        return budget;
    }

    @Override public void withArrowBatch(Schema schema, Consumer<VectorSchemaRoot> action) {
        Objects.requireNonNull(schema, "Arrow schema");
        Objects.requireNonNull(action, "Arrow batch action");
        synchronized (this) {
            if (allocatorClosed || inBatch) {
                throw new IllegalStateException("Compaction Arrow scope is busy or closed");
            }
            inBatch = true;
        }
        try (var batch = VectorSchemaRoot.create(schema, allocator)) {
            action.accept(batch);
        } finally {
            synchronized (this) {
                inBatch = false;
            }
        }
    }

    @Override public synchronized void close() {
        if (!allocatorClosed) {
            if (inBatch || allocator.getAllocatedMemory() != 0 || !allocator.getChildAllocators().isEmpty()) {
                throw new IllegalStateException("Compaction host Arrow resources have not joined");
            }
            allocator.close();
            allocatorClosed = true;
        }
        if (!arbitratorReleased) {
            arbitrator.release(node, budget.hostArrowBytes());
            arbitratorReleased = true;
        }
        if (!nodeReleased) {
            node.free(budget.hostArrowBytes());
            nodeReleased = true;
        }
    }
}
