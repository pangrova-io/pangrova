package org.pangrova.coordinator.scheduler.placement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.StageResourceGrant;

/** Live and deferred tasks charge the Velox pool and serialized output to one Worker reservation. */
@Internal
public final class TaskMemoryGrant {
    private static final long MAX_SHUFFLE_BUFFER_BYTES = 32L * 1024 * 1024;

    private TaskMemoryGrant() {}

    /** Reserves at most one quarter of the admitted bytes for the output queue. */
    public static StageResourceGrant.Builder serializedOutput(long admittedBytes) {
        long buffer = Math.min(admittedBytes / 4, MAX_SHUFFLE_BUFFER_BYTES);
        if (buffer <= 0) {
            throw new IllegalArgumentException("Task memory cannot fund the serialized output queue");
        }
        return StageResourceGrant.newBuilder()
                .setNativeMemoryBytes(admittedBytes - buffer)
                .setShuffleBufferBytes(buffer);
    }

    /** Split an admitted writer budget without borrowing from shuffle or adding unreserved capacity. */
    public static StageResourceGrant forWrite(StageResourceGrant grant, long requiredHeap, long maxNative) {
        if (requiredHeap < 0 || maxNative <= 0 || grant.getJvmHeapBytes() < 0) {
            throw new IllegalArgumentException("Invalid writer memory bounds");
        }
        long heap = Math.max(requiredHeap, grant.getJvmHeapBytes());
        long transfer = heap - grant.getJvmHeapBytes();
        if (grant.getNativeMemoryBytes() <= transfer) {
            throw new IllegalArgumentException("Worker budget cannot fund SDK heap and Native writer");
        }
        long nativeBytes = Math.min(maxNative, grant.getNativeMemoryBytes() - transfer);
        return grant.toBuilder().setNativeMemoryBytes(nativeBytes).setJvmHeapBytes(heap)
                .setCandidateBytes(Math.min(grant.getCandidateBytes(), nativeBytes)).build();
    }

    /** Returns the complete byte charge for placement and in-flight accounting. */
    public static long totalBytes(StageResourceGrant grant) {
        long nativeBytes = grant.getNativeMemoryBytes();
        long bufferBytes = grant.getShuffleBufferBytes();
        if (nativeBytes < 0 || bufferBytes < 0 || grant.getJvmHeapBytes() < 0) {
            throw new IllegalArgumentException("Task memory grant exceeds signed byte accounting");
        }
        return Math.addExact(Math.addExact(nativeBytes, bufferBytes), grant.getJvmHeapBytes());
    }
}
