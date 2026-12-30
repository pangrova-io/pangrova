package org.pangrova.connector.iceberg;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** The already durable V156 task issuance is the sole pre-journal physical reservation. */
final class IcebergIssuedObjectWriter implements IcebergOriginalObjectTransfer.Upload {
    private final Set<String> allocated;
    private final IcebergOriginalObjectTransfer transfer;
    private final Set<String> submitted = ConcurrentHashMap.newKeySet();
    private final IcebergCdcTaskBudget cdcBudget;
    private long partitionRoom;

    IcebergIssuedObjectWriter(IcebergIssuedWrite allocation, IcebergOriginalObjectTransfer transfer,long originalBudget) {
        this(Set.copyOf(allocation.uris()), transfer, null, allocation.identityPartitions().isPresent() ? originalBudget : -1);
    }

    IcebergIssuedObjectWriter(IcebergCdcIssuedWrite allocation, IcebergOriginalObjectTransfer transfer,
            IcebergCdcTaskBudget budget) {
        this(Set.copyOf(allocation.uris()), transfer, Objects.requireNonNull(budget),-1);
    }

    private IcebergIssuedObjectWriter(Set<String> allocations, IcebergOriginalObjectTransfer transfer,
            IcebergCdcTaskBudget budget,long partitionRoom) {
        this.partitionRoom=partitionRoom;
        allocated = Set.copyOf(allocations);
        this.transfer = Objects.requireNonNull(transfer);
        cdcBudget = budget;
    }

    @Override
    public void chargeRange(long bytes) throws IOException {
        if (cdcBudget != null) cdcBudget.requireRead(bytes);
    }

    @Override
    public CatalogObjectMembership.Receipt upload(String uri, InputStream input, long size, String sha256)
            throws IOException {
        if (!allocated.contains(uri)) {
            throw new IllegalArgumentException("Worker may only write its original pre-issued Iceberg object");
        }
        Objects.requireNonNull(input);
        transfer.requireWritableTarget(uri, size);
        if (!submitted.add(uri)) {
            throw new IOException("Original issued Iceberg object has already started; do not resubmit");
        }
        synchronized(this) {
            if (partitionRoom>=0) {
                if (size<1 || size>partitionRoom) throw new IOException("Original partitioned Iceberg task exceeds its aggregate grant");
                partitionRoom-=size; // Also covers exactly one immutable readback; never refund an uncertain PUT.
            }
        }
        if (cdcBudget != null) {
            cdcBudget.requireWrite(size);
            cdcBudget.requireRead(size);
        }
        var original = transfer.putOriginal(uri, input, size);
        // An in-process receipt is not durable catalog ownership yet. A lost result leaves the original
        // V156 allocated task object held; the coordinator may adopt only the actual elected terminal envelope.
        return cdcBudget == null ? transfer.verify(uri, original, size, sha256)
                : transfer.verify(uri, original, size, sha256, cdcBudget::active);
    }
}
