package org.pangrova.connector.iceberg;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergIssuedAppend;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/** The already durable V156 task issuance is the sole pre-journal physical reservation. */
final class IcebergIssuedObjectWriter implements IcebergOriginalObjectTransfer.Upload {
    private final IcebergIssuedAppend allocation;
    private final IcebergOriginalObjectTransfer transfer;
    private final AtomicBoolean submitted = new AtomicBoolean();

    IcebergIssuedObjectWriter(IcebergIssuedAppend allocation, IcebergOriginalObjectTransfer transfer) {
        this.allocation = Objects.requireNonNull(allocation);
        this.transfer = Objects.requireNonNull(transfer);
    }

    @Override
    public CatalogObjectMembership.Receipt upload(String uri, InputStream input, long size, String sha256)
            throws IOException {
        if (!allocation.uri().equals(uri)) {
            throw new IllegalArgumentException("Worker may only write its original pre-issued Iceberg object");
        }
        Objects.requireNonNull(input);
        transfer.requireWritableTarget(uri, size);
        if (!submitted.compareAndSet(false, true)) {
            throw new IOException("Original issued Iceberg object has already started; do not resubmit");
        }
        var original = transfer.putOriginal(uri, input, size);
        // An in-process receipt is not durable catalog ownership yet. A lost result leaves the original
        // V156 allocated task object held; the coordinator may adopt only the actual elected terminal envelope.
        return transfer.verify(uri, original, size, sha256);
    }
}
