package org.pangrova.worker.task.memory;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tracks admitted memory and observed usage for Worker task reports.
 *
 * <p>The {@link MemoryArbitrator} accounts for actual Native allocations through
 * the Native allocation callback. A canonical task's Native grant is a hard
 * growth limit, not an up-front allocation. The {@link NodeMemoryPool} tracks
 * separately admitted Java transport-buffer reservations.</p>
 */
@ThreadSafe
public final class TaskMemoryAllocator {

    private static final Logger LOG = LoggerFactory.getLogger(TaskMemoryAllocator.class);

    private final MemoryArbitrator arbitrator;

    /** Hierarchical node memory pool for per-node budget enforcement. Nullable. */
    private final NodeMemoryPool nodePool;

    public TaskMemoryAllocator(MemoryArbitrator arbitrator) {
        this(arbitrator, null);
    }

    public TaskMemoryAllocator(MemoryArbitrator arbitrator, NodeMemoryPool nodePool) {
        this.arbitrator = arbitrator;
        this.nodePool = nodePool;
    }

    /**
     * Returns the authoritative memory arbitrator used for all accounting.
     * Exposed for debug assertions that verify single-source-of-truth invariant.
     */
    public MemoryArbitrator getArbitrator() {
        return arbitrator;
    }

    /**
     * Resolves the Native growth limit. Canonical grants are limits, whereas
     * descriptor-only compatibility tasks still use their up-front reservation.
     */
    public long resolveNativeMemoryLimit(TaskMemoryAccount info) {
        if (info.isCanonical()) {
            return info.requestedNativeMemoryBytes();
        }
        long allocated = info.allocatedMemory();
        if (allocated > 0) {
            return allocated;
        }
        return info.requestedNativeMemoryBytes();
    }

    /**
     * Returns the descriptor-only reservation. Canonical in-progress per-task
     * Native usage is not available through this JVM-side counter; terminal
     * reports use the captured Native task statistics instead.
     */
    public long resolveCurrentMemoryUsage(TaskMemoryAccount info) {
        return info.allocatedMemory();
    }

    /**
     * Returns the descriptor-only reservation for compatibility. Canonical
     * terminal peak usage comes from Native task statistics, not this limit.
     */
    public long resolvePeakMemoryUsage(TaskMemoryAccount info) {
        return info.allocatedMemory();
    }

    /** Usage ratio above which a memory pressure warning is logged. */
    private static final double MEMORY_WARNING_RATIO = 0.85;

    /**
     * Logs a warning when memory usage exceeds 85% of the allocated limit.
     */
    public void logMemoryWarningIfNeeded(TaskMemoryAccount info, long memoryBytes) {
        long allocated = resolveNativeMemoryLimit(info);
        if (allocated <= 0) {
            return;
        }
        double usageRatio = (double) memoryBytes / allocated;
        if (usageRatio >= MEMORY_WARNING_RATIO) {
            LOG.warn("event=memory_pressure_high taskId={} used={} max={} ratio={}",
                    info.taskId(), memoryBytes, allocated, usageRatio);
        }
    }

    /**
     * Debug assertion: verifies that the arbitrator's used memory is consistent
     * with expectations. Call this in debug/test mode to catch accounting drift.
     *
     * @param expectedUsed the expected used memory in the arbitrator
     * @throws AssertionError if the actual used memory differs from expected
     */
    public void assertMemoryConsistency(long expectedUsed) {
        long actual = arbitrator.getUsedMemory();
        assert actual == expectedUsed
                : "Memory accounting inconsistency: arbitrator.usedMemory=" + actual
                        + " expected=" + expectedUsed;
    }
}
