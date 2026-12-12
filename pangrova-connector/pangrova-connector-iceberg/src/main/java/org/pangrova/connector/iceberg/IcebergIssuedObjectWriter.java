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

    IcebergIssuedObjectWriter(IcebergIssuedWrite allocation, IcebergOriginalObjectTransfer transfer) {
        this(Set.of(allocation.uri()), transfer, null);
    }

    IcebergIssuedObjectWriter(IcebergCdcIssuedWrite allocation, IcebergOriginalObjectTransfer transfer,
            IcebergCdcTaskBudget budget) {
        this(Set.copyOf(allocation.uris()), transfer, Objects.requireNonNull(budget));
    }

    private IcebergIssuedObjectWriter(Set<String> allocations, IcebergOriginalObjectTransfer transfer,
            IcebergCdcTaskBudget budget) {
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
