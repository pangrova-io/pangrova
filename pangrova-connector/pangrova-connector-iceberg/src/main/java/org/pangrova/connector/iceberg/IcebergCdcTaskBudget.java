package org.pangrova.connector.iceberg;

import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;

/** Cumulative actual original CDC task storage budget, including every independent output readback. */
final class IcebergCdcTaskBudget {
    private final long deadline;
    private long reads;
    private long writes;

    IcebergCdcTaskBudget(TaskRequest request) {
        deadline = request.getDeadlineEpochMs();
        reads = request.getResourceGrant().getObjectStoreReadBytes();
        writes = request.getResourceGrant().getObjectStoreWriteBytes();
        if (reads <= 0 || writes <= 0) throw new IllegalArgumentException("Original CDC requires storage budgets");
    }

    synchronized void requireRead(long bytes) throws IOException {
        if (bytes <= 0 || bytes > reads) throw new IOException("Original Iceberg CDC read budget exhausted");
        reads -= bytes;
        active();
    }

    synchronized void requireWrite(long bytes) throws IOException {
        if (bytes <= 0 || bytes > writes) throw new IOException("Original Iceberg CDC write budget exhausted");
        writes -= bytes;
        active();
    }

    void active() {
        if (Thread.currentThread().isInterrupted() || deadline <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original Iceberg CDC task is no longer active");
        }
    }
}
