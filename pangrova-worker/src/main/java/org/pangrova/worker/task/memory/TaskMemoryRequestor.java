package org.pangrova.worker.task.memory;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.OptionalLong;

/**
 * Handles memory allocation and release for worker tasks via MemoryArbitrator,
 * with hierarchical budget enforcement through {@link NodeMemoryPool}.
 *
 * <p>Descriptor-only tasks reserve their memory through both budgets. For
 * canonical tasks, Native memory is a growth limit; the Native allocation
 * callback accounts for actual bytes through both budgets. Serialized buffers
 * and qualified JVM compaction are still exact up-front reservations.</p>
 */
public final class TaskMemoryRequestor {

    private static final Logger LOG = LoggerFactory.getLogger(TaskMemoryRequestor.class);

    private static final double BUFFER_MEMORY_FRACTION = 0.30;
    private static final long DEFAULT_BUFFER_MEMORY = 16L * 1024 * 1024;

    private final MemoryArbitrator arbitrator;
    private final double minAllocationRatio;
    private volatile org.pangrova.worker.resource.ResourceManager resourceManager;

    /** Hierarchical node memory pool for per-node budget enforcement. Nullable. */
    private volatile NodeMemoryPool nodeMemoryPool;

    public TaskMemoryRequestor(MemoryArbitrator arbitrator, double minAllocationRatio) {
        this.arbitrator = arbitrator;
        this.minAllocationRatio = minAllocationRatio;
    }

    /** Sets the resource manager for spill-on-pressure integration. */
    public void setResourceManager(org.pangrova.worker.resource.ResourceManager resourceManager) {
        this.resourceManager = resourceManager;
    }

    /** Sets the node memory pool for hierarchical budget enforcement. */
    public void setNodeMemoryPool(NodeMemoryPool pool) {
        this.nodeMemoryPool = pool;
    }

    /** Reserves descriptor or JVM compaction memory; canonical Native capacity grows on demand. */
    public void requestMemoryForTask(TaskMemoryAccount info) {
        long jvmReservation = info.requestedJvmHeapReservationBytes();
        if (jvmReservation > 0) {
            requestCompactionHeap(info, jvmReservation);
            return;
        }
        long requested = info.requestedNativeMemoryBytes();
        if (requested <= 0) {
            return;
        }

        // A canonical Native grant is a per-task *maximum*, not resident memory.
        // NativeMemoryCoordinator charges actual Velox growth through this same
        // arbitrator. Pre-reserving the maximum here charges every Native byte
        // twice and makes a single task monopolize the node before it allocates.
        // Serialized transport buffers remain exact admission reservations.
        if (info.isCanonical()) {
            return;
        }

        // Enforce node-level memory budget: reserve from NodeMemoryPool before
        // the arbitrator allocation to prevent queries from collectively exceeding
        // the node's physical memory capacity.
        NodeMemoryPool nodePool = this.nodeMemoryPool;
        long nodeReserved = reserveFromNodePool(nodePool, info, requested);

        long allocated;
        try {
            allocated = allocateWithSpill(info, requested);
        } catch (RuntimeException | Error failure) {
            rollbackNodeReservation(nodePool, nodeReserved, failure);
            throw failure;
        }

        info.setAllocatedMemory(allocated);

        // Reconcile node pool reservation with actual arbitrator allocation:
        // if the arbitrator gave less than requested, release the excess from
        // the node pool so the budget stays accurate.
        if (allocated < nodeReserved && nodePool != null) {
            nodePool.free(nodeReserved - allocated);
        }

        if (allocated < requested) {
            logPartialAllocation(info, allocated, requested);
            rejectIfBelowThreshold(info, allocated, requested);
        }
        LOG.debug("event=task_memory_allocated taskId={} allocated={} requested={} nodePoolEnforced={}",
                info.taskId(), allocated, requested, nodePool != null);
    }

    /**
     * Charge the complete granted working set through the already installed node and
     * arbitrator budgets. Maintenance does not preempt foreground work to obtain a grant;
     * its reserved allowance is not measured Native memory usage.
     */
    private void requestCompactionHeap(TaskMemoryAccount info, long requested) {
        NodeMemoryPool nodePool = this.nodeMemoryPool;
        long nodeReserved = reserveFromNodePool(nodePool, info, requested);
        long allocated;
        try {
            allocated = arbitrator.requestMemory(info.jvmReservationKey(), requested);
        } catch (RuntimeException | Error failure) {
            rollbackNodeReservation(nodePool, nodeReserved, failure);
            throw failure;
        }
        if (allocated != requested) {
            throw rejectPartialGrant(info.jvmReservationKey(), allocated, nodePool, nodeReserved,
                    "Compaction task requires its complete JVM heap grant: " + info.taskId());
        }
        info.setReservedJvmHeap(allocated);
    }

    private long allocateWithSpill(TaskMemoryAccount info, long requested) {
        long allocated = arbitrator.requestMemory(info.queryId(), requested);
        try {
            if (allocated < requested && resourceManager != null) {
                long reclaimed = resourceManager.handleMemoryPressure(requested - allocated);
                if (reclaimed > 0) {
                    long extra = arbitrator.requestMemory(info.queryId(), requested - allocated);
                    allocated += extra;
                    LOG.info("event=spill_reclaim_retry taskId={} reclaimed={} extraAllocated={}",
                            info.taskId(), reclaimed, extra);
                }
            }
            return allocated;
        } catch (RuntimeException | Error failure) {
            // The account only owns credit after this method returns. Roll back
            // any credit already granted before a pressure callback failed.
            try {
                arbitrator.release(info.queryId(), allocated);
            } catch (RuntimeException | Error cleanupFailure) {
                if (cleanupFailure != failure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            throw failure;
        }
    }

    /** Reserves the exact canonical transport-buffer grant through both memory budgets. */
    public void requestBufferMemory(TaskMemoryAccount info) {
        boolean shuffleTask = info.requiresShuffleBuffer();
        boolean canonicalTask = info.isCanonical();
        long requested = canonicalTask
                ? info.canonicalBufferBytes()
                : resolveBufferMemoryLimit(info);
        if (shuffleTask && requested <= 0) {
            throw new PangrovaException(PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED,
                    "Shuffle task requires a positive serialized-buffer grant: " + info.taskId());
        }
        if (requested <= 0) {
            return;
        }

        // Enforce node-level budget for buffer memory
        NodeMemoryPool nodePool = this.nodeMemoryPool;
        OptionalLong nodeReservation = reserveBufferFromNodePool(nodePool, info, requested, canonicalTask);
        if (nodeReservation.isEmpty()) {
            return;
        }
        long nodeReserved = nodeReservation.getAsLong();

        String bufferKey = "buffer:" + info.taskId();
        long allocated;
        try {
            allocated = arbitrator.requestMemory(bufferKey, requested);
        } catch (RuntimeException | Error failure) {
            rollbackNodeReservation(nodePool, nodeReserved, failure);
            throw failure;
        }

        if (canonicalTask && allocated != requested) {
            throw rejectPartialGrant(bufferKey, allocated, nodePool, nodeReserved,
                    "Canonical task requires its complete buffer grant: " + info.taskId());
        }

        // Reconcile node pool with actual allocation
        if (allocated < nodeReserved && nodePool != null) {
            nodePool.free(nodeReserved - allocated);
        }

        info.setAllocatedBufferMemory(allocated);
        LOG.debug("event=buffer_memory_allocated taskId={} allocated={} requested={}",
                info.taskId(), allocated, requested);
    }

    private PangrovaException rejectPartialGrant(String key, long allocated, NodeMemoryPool node,
            long nodeReserved, String message) {
        var failure = new PangrovaException(PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED, message);
        if (allocated > 0) {
            try {
                arbitrator.release(key, allocated);
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
        rollbackNodeReservation(node, nodeReserved, failure);
        return failure;
    }

    private static void rollbackNodeReservation(NodeMemoryPool node, long reserved, Throwable failure) {
        try {
            releaseNodePool(node, reserved);
        } catch (RuntimeException | Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }

    private static OptionalLong reserveBufferFromNodePool(
            NodeMemoryPool nodePool, TaskMemoryAccount info, long requested, boolean canonicalTask) {
        if (nodePool == null) {
            return OptionalLong.of(0);
        }
        long reserved = nodePool.tryReserve(requested);
        if (reserved == requested) {
            return OptionalLong.of(reserved);
        }
        releaseNodePool(nodePool, reserved);
        if (canonicalTask) {
            throw new PangrovaException(PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED,
                    "Canonical task has insufficient node buffer budget: " + info.taskId());
        }
        // Non-shuffle buffer memory is optional.
        LOG.warn("event=buffer_memory_node_pool_insufficient taskId={} requested={} available={}",
                info.taskId(), requested, nodePool.getFreeBytes());
        return OptionalLong.empty();
    }

    /** Releases the task memory previously reserved for the given task. */
    public void releaseTaskMemory(TaskMemoryAccount info) {
        long heap = info.takeReservedJvmHeap();
        if (heap > 0) {
            releaseOwnedGrant(info.jvmReservationKey(), heap);
        }
        long allocated = info.allocatedMemory();
        if (allocated > 0) {
            info.setAllocatedMemory(0); // Claim-and-reset for idempotent release
            arbitrator.release(info.queryId(), allocated);
            // Release from node pool to make budget available for other tasks
            releaseNodePool(this.nodeMemoryPool, allocated);
            LOG.debug("event=task_memory_released taskId={} bytes={}", info.taskId(), allocated);
        }
    }

    /** Releases the buffer memory previously reserved for the given task. */
    public void releaseBufferMemory(TaskMemoryAccount info) {
        long bufferMemory = info.takeAllocatedBufferMemory();
        if (bufferMemory > 0) {
            releaseOwnedGrant("buffer:" + info.taskId(), bufferMemory);
            LOG.debug("event=buffer_memory_released taskId={} bytes={}", info.taskId(), bufferMemory);
        }
    }

    private void releaseOwnedGrant(String key, long bytes) {
        try {
            arbitrator.release(key, bytes);
        } catch (RuntimeException | Error failure) {
            rollbackNodeReservation(nodeMemoryPool, bytes, failure);
            throw failure;
        }
        releaseNodePool(nodeMemoryPool, bytes);
    }

    private void rejectIfBelowThreshold(
            TaskMemoryAccount info, long allocated, long requested) {
        if (minAllocationRatio <= 0.0) {
            return;
        }
        double ratio = (double) allocated / requested;
        if (ratio < minAllocationRatio) {
            arbitrator.release(info.queryId(), allocated);
            info.setAllocatedMemory(0);
            // Release the node pool reservation that was reconciled to 'allocated'
            releaseNodePool(this.nodeMemoryPool, allocated);
            throw new PangrovaException(
                    PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED,
                    String.format("Task %s rejected: allocation ratio %.2f below minimum %.2f",
                            info.taskId(), ratio, minAllocationRatio));
        }
    }

    /**
     * Reserves memory from the node pool for hierarchical budget enforcement.
     * If the node pool cannot satisfy the full request, throws an exception
     * to reject the task before any arbitrator allocation occurs.
     *
     * @return bytes reserved from the node pool (0 if no node pool configured)
     */
    private long reserveFromNodePool(NodeMemoryPool nodePool, TaskMemoryAccount info, long requested) {
        if (nodePool == null) {
            return 0;
        }
        long reserved = nodePool.tryReserve(requested);
        if (reserved < requested) {
            if (reserved > 0) {
                nodePool.free(reserved);
            }
            throw new PangrovaException(
                    PangrovaErrorCode.RESOURCE_MEMORY_EXCEEDED,
                    String.format("Task %s rejected: insufficient node memory budget. "
                            + "requested=%d, available=%d, used=%d, max=%d",
                            info.taskId(), requested, nodePool.getFreeBytes(),
                            nodePool.getUsedBytes(), nodePool.getMaxBytes()));
        }
        return reserved;
    }

    /**
     * Releases memory back to the node pool. Safe to call with null pool or zero bytes.
     */
    private static void releaseNodePool(NodeMemoryPool nodePool, long bytes) {
        if (nodePool != null && bytes > 0) {
            nodePool.free(bytes);
        }
    }

    private long resolveBufferMemoryLimit(TaskMemoryAccount info) {
        long taskMemory = info.requestedNativeMemoryBytes();
        if (taskMemory > 0) {
            return (long) (taskMemory * BUFFER_MEMORY_FRACTION);
        }
        return DEFAULT_BUFFER_MEMORY;
    }

    private void logPartialAllocation(
            TaskMemoryAccount info, long allocated, long requested) {
        LOG.warn("event=partial_memory_allocation taskId={} stageId={} taskType={} allocated={} requested={}",
                info.taskId(), info.stageId(),
                info.taskType(), allocated, requested);
    }
}
