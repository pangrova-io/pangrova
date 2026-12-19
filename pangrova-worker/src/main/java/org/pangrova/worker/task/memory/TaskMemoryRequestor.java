package org.pangrova.worker.task.memory;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

/** Owns exact JVM and serialized-buffer reservations. Native charges its actual allocation callbacks. */
public final class TaskMemoryRequestor {
    private final MemoryArbitrator arbitrator;
    private final NodeMemoryPool nodePool;

    public TaskMemoryRequestor(MemoryArbitrator arbitrator, NodeMemoryPool nodePool) {
        this.arbitrator = java.util.Objects.requireNonNull(arbitrator, "arbitrator");
        this.nodePool = nodePool;
    }

    /** Reserves the complete JVM working set for an admitted SDK write or compaction stage. */
    public void requestMemoryForTask(TaskMemoryAccount account) {
        long bytes = account.requestedJvmHeapReservationBytes();
        if (bytes > 0) {
            reserveExact(account.jvmReservationKey(), bytes, "JVM heap", account.taskId());
            account.setReservedJvmHeap(bytes);
        }
    }

    /** Reserves the serialized-buffer allowance carried by the admitted task. */
    public void requestBufferMemory(TaskMemoryAccount account) {
        long bytes = account.canonicalBufferBytes();
        if (bytes <= 0 && account.requiresShuffleBuffer()) {
            throw new PangrovaException(PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED,
                    "Shuffle task requires a positive serialized-buffer grant: " + account.taskId());
        }
        if (bytes > 0) {
            reserveExact(account.bufferReservationKey(), bytes, "buffer", account.taskId());
            account.setAllocatedBufferMemory(bytes);
        }
    }

    private void reserveExact(String key, long bytes, String resource, String taskId) {
        if (nodePool != null) {
            long reserved = nodePool.tryReserve(bytes);
            if (reserved != bytes) {
                var failure = new PangrovaException(PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED,
                        "Task has insufficient node " + resource + " budget: " + taskId);
                ResourceCloser.closeAll(failure, () -> releaseNode(reserved));
                throw failure;
            }
        }
        try {
            long granted = arbitrator.requestMemory(key, bytes);
            if (granted != bytes) {
                var failure = new PangrovaException(PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED,
                        "Task requires its complete " + resource + " grant: " + taskId);
                if (granted > 0) ResourceCloser.closeAll(failure, () -> arbitrator.release(key, granted));
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, () -> releaseNode(bytes));
            throw failure;
        }
    }

    public void releaseTaskMemory(TaskMemoryAccount account) {
        release(account.jvmReservationKey(), account.takeReservedJvmHeap());
    }

    public void releaseBufferMemory(TaskMemoryAccount account) {
        release(account.bufferReservationKey(), account.takeAllocatedBufferMemory());
    }

    private void release(String key, long bytes) {
        if (bytes > 0) {
            ResourceCloser.closeAll(null, () -> arbitrator.release(key, bytes), () -> releaseNode(bytes));
        }
    }

    private void releaseNode(long bytes) {
        if (nodePool != null && bytes > 0) nodePool.free(bytes);
    }
}
