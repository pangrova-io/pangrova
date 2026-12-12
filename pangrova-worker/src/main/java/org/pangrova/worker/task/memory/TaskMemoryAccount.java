package org.pangrova.worker.task.memory;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-task JVM reservation ledger and immutable memory demand.
 *
 * <p>Canonical Native capacity is a growth limit, while serialized buffers
 * and qualified JVM compaction are admission reservations.
 * This account owns the counters; the task lifecycle owns admission and resource-release
 * sequencing. Native handles, execution state and release receipts are not
 * part of this memory owner.</p>
 */
@ThreadSafe
public final class TaskMemoryAccount {
    private final String taskId;
    private final String queryId;
    private final SubmitTaskRequest request;
    private final String taskType;
    private final AtomicLong allocatedMemory = new AtomicLong(0);
    private final AtomicLong reservedJvmHeap = new AtomicLong();
    private final AtomicLong allocatedBufferMemory = new AtomicLong(0);

    /** Creates one task's reservation ledger; memory demand is resolved when allocation is requested. */
    public TaskMemoryAccount(String taskId, String queryId,
                             SubmitTaskRequest request, String taskType) {
        this.taskId = taskId;
        this.queryId = queryId;
        this.request = request;
        this.taskType = taskType;
    }

    String taskId() { return taskId; }

    String queryId() { return queryId; }

    boolean isCanonical() { return request != null; }

    boolean requiresShuffleBuffer() {
        return request != null
                && request.taskRequest().hasExecutionOptions()
                && request.taskRequest().getExecutionOptions().hasShuffle();
    }

    long canonicalBufferBytes() {
        return request.taskRequest().getResourceGrant().getShuffleBufferBytes();
    }

    int stageId() {
        return request.taskRequest().getAttempt().getStageId();
    }

    String taskType() {
        return taskType;
    }

    /** Resolves the canonical grant from the canonical SubmitTaskRequest. */
    public long requestedNativeMemoryBytes() {
        if (request == null) {
            throw new IllegalStateException("task memory account requires a canonical SubmitTaskRequest");
        }
        return request.taskRequest().getResourceGrant().getNativeMemoryBytes();
    }

    /** Qualified JVM compaction uses a complete up-front working-set reservation, not Native growth. */
    public long requestedJvmHeapReservationBytes() {
        if (request != null && request.taskRequest().getTaskKind()
                == org.pangrova.protocol.v2.TaskKind.TASK_KIND_COMPACT_STAGE) {
            return request.taskRequest().getResourceGrant().getJvmHeapBytes();
        }
        return 0;
    }

    public long reservedJvmHeap() { return reservedJvmHeap.get(); }

    void setReservedJvmHeap(long bytes) { reservedJvmHeap.set(bytes); }

    long takeReservedJvmHeap() { return reservedJvmHeap.getAndSet(0); }

    String jvmReservationKey() { return "compact-heap:" + taskId; }

    public long allocatedMemory() { return allocatedMemory.get(); }

    public void setAllocatedMemory(long bytes) { allocatedMemory.set(bytes); }

    long takeAllocatedBufferMemory() { return allocatedBufferMemory.getAndSet(0); }

    public long allocatedBufferMemory() { return allocatedBufferMemory.get(); }

    public void setAllocatedBufferMemory(long bytes) { allocatedBufferMemory.set(bytes); }
}
