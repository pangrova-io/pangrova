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
    private final SubmitTaskRequest request;
    private final AtomicLong reservedJvmHeap = new AtomicLong();
    private final AtomicLong allocatedBufferMemory = new AtomicLong();

    public TaskMemoryAccount(String taskId, SubmitTaskRequest request) {
        this.taskId = java.util.Objects.requireNonNull(taskId, "taskId");
        this.request = java.util.Objects.requireNonNull(request, "request");
    }

    String taskId() { return taskId; }

    boolean requiresShuffleBuffer() {
        return request.taskRequest().hasExecutionOptions()
                && request.taskRequest().getExecutionOptions().hasShuffle();
    }

    long canonicalBufferBytes() {
        return request.taskRequest().getResourceGrant().getShuffleBufferBytes();
    }

    /** Returns the limit enforced when Native admits this task. */
    public long requestedNativeMemoryBytes() {
        return request.taskRequest().getResourceGrant().getNativeMemoryBytes();
    }

    /** Qualified SDK writing and JVM compaction use a complete up-front working-set reservation, not Native growth. */
    public long requestedJvmHeapReservationBytes() {
        var kind = request.taskRequest().getTaskKind();
        if (kind == org.pangrova.protocol.v2.TaskKind.TASK_KIND_COMPACT_STAGE
                || kind == org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE) {
            return request.taskRequest().getResourceGrant().getJvmHeapBytes();
        }
        return 0;
    }

    public long reservedJvmHeap() { return reservedJvmHeap.get(); }

    void setReservedJvmHeap(long bytes) { reservedJvmHeap.set(bytes); }

    long takeReservedJvmHeap() { return reservedJvmHeap.getAndSet(0); }

    String jvmReservationKey() { return "task-heap:" + taskId; }

    String bufferReservationKey() { return "buffer:" + taskId; }

    long takeAllocatedBufferMemory() { return allocatedBufferMemory.getAndSet(0); }

    public long allocatedBufferMemory() { return allocatedBufferMemory.get(); }

    void setAllocatedBufferMemory(long bytes) { allocatedBufferMemory.set(bytes); }
}
