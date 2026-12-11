package org.pangrova.worker.catalog;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

/** The original CDC task borrows its shared Worker memory and official versioned storage scope. */
final class WorkerRealtimeEventResources implements CatalogResourceResolver.RealtimeResources {
    private final WorkerRealtimeEventStage stage;
    private final RootAllocator allocator;
    private final NodeMemoryPool node;
    private final MemoryArbitrator arbitrator;
    private final long bytes;
    private boolean closed;

    private WorkerRealtimeEventResources(WorkerRealtimeEventStage stage, RootAllocator allocator,
            NodeMemoryPool node, MemoryArbitrator arbitrator, long bytes) {
        this.stage = stage;
        this.allocator = allocator;
        this.node = node;
        this.arbitrator = arbitrator;
        this.bytes = bytes;
    }

    static WorkerRealtimeEventResources open(TaskRequest original, RealtimeCdcOutputHandle handle,
            ObjectStoreExecutionBinding storage, RemoteTaskStatusReporter reporter, ObjectStoreAccessorFactory stores,
            NodeMemoryPool node, MemoryArbitrator arbitrator) {
        var allocation = RealtimeEventTaskContract.requireTask(original);
        RealtimeEventTaskContract.requireOriginalHandle(original.getCdcIngest(), handle.eventAllocation());
        var accepted = original.getCdcIngest().getRealtimeOutput().getAcceptedBase();
        if (!storage.getCatalog().equals(accepted.getCatalog())
                || !storage.getTenantId().equals(allocation.acceptedBase().tenant())) {
            throw new IllegalArgumentException("Event task differs from its exact leased storage deployment");
        }
        // The existing versioned source location independently checks the original non-secret scope.
        // Unqualified provider routes must remain closed rather than borrow an ordinary append capability.
        var location = WorkerStorageRevisionScope.sourceLocation(accepted.getDatasetUri(),
                accepted.getExactRevisionScopeSha256(), storage);
        var accessor = stores.accessor(location.profile());
        long bytes = Math.min(64L * 1024 * 1024, original.getResourceGrant().getNativeMemoryBytes());
        if (bytes <= 0) throw new IllegalArgumentException("Event stage requires an original Arrow memory grant");
        long nodeGranted = node.tryReserve(bytes);
        if (nodeGranted != bytes) {
            node.free(nodeGranted);
            throw new IllegalStateException("Event stage Arrow memory is unavailable from the original node budget");
        }
        long shared = 0;
        try {
            shared = arbitrator.reserve(node, bytes);
            if (shared != bytes) throw new IllegalStateException("Event stage shared Arrow memory is unavailable");
            var stage = new WorkerRealtimeEventStage(original, location, accessor,
                    new WorkerRealtimeEventSession(original, accepted.getDatasetUri(), reporter));
            return new WorkerRealtimeEventResources(stage, new RootAllocator(bytes), node, arbitrator, bytes);
        } catch (RuntimeException | Error failure) {
            arbitrator.release(node, shared);
            node.free(nodeGranted);
            throw failure;
        }
    }

    @Override public RealtimeCdcEventStage stage() { return stage; }
    @Override public BufferAllocator allocator() { return allocator; }

    @Override public synchronized void close() {
        if (closed) return;
        stage.close();
        // If a caller leaked an Arrow buffer, keep its real memory reservation held and fail the task.
        allocator.close();
        arbitrator.release(node, bytes);
        node.free(bytes);
        closed = true;
    }
}
