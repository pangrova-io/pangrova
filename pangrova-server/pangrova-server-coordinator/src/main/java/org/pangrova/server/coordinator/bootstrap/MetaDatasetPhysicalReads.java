package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.ScheduledExecutorService;

/** One exact-revision read session. The same absolute deadline covers every provider body and its close. */
final class MetaDatasetPhysicalReads implements AutoCloseable {
    private final MetaSourceObjects route;
    private final ObjectStoreAccessor access;
    private final MetaDatasetPhysicalReceipt receipt;
    private final Runnable current;
    private final MetaCallDeadline budget;
    private final ScheduledExecutorService timer;

    MetaDatasetPhysicalReads(MetaSourceObjects route, MetaDatasetPhysicalReceipt receipt,
            Runnable current, MetaCallDeadline budget) {
        this.route = route;
        this.receipt = receipt;
        this.current = current;
        this.budget = budget;
        access = route.provider().accessor(route.location().profile());
        if (!access.supportsExactVersionReads() || !receipt.path()
                .equals(route.location().requireRevisionPath(access.storageType(), receipt.original()))) {
            throw new IllegalStateException("Changed physical Dataset provider route");
        }
        timer = ManagedExecutorFactory.newSingleThreadScheduledExecutor("dataset-physical-read");
    }

    byte[] range(long offset, int length) throws IOException {
        var bytes = new byte[length];
        read(offset, length, bytes);
        return bytes;
    }

    private void read(long offset, int length, byte[] buffer) throws IOException {
        current.run();
        int copied = ExactObjectRangeTransfer.copyBounded(access, route.location(), receipt.original(), offset, length,
                ByteBuffer.wrap(buffer, 0, length), this::remaining, timer, budget::requireLive);
        if (copied != length) throw new IOException("Incomplete physical Dataset range");
        current.run();
    }

    private Duration remaining() { return Duration.ofNanos(budget.remainingNanos()); }

    void verify() throws IOException {
        current.run();
        var original = receipt.original();
        var stat = access.statReservedRevision(route.location(), original, remaining());
        if (!receipt.path().equals(stat.path()) || original.sizeBytes() != stat.size()
                || !original.versionId().equals(stat.immutableVersionId())) {
            throw new IOException("Provider did not attest the original physical Dataset object");
        }
        current.run();
        var digest = Sha256Digests.sha256();
        var buffer = new byte[(int) Math.min(ExactObjectRangeTransfer.MAX_RANGE_BYTES, original.sizeBytes())];
        for (long offset = 0; offset < original.sizeBytes();) {
            int count = (int) Math.min(original.sizeBytes() - offset, buffer.length);
            read(offset, count, buffer);
            digest.update(buffer, 0, count);
            offset += count;
        }
        if (!receipt.root().checksum().equals(HexFormat.of().formatHex(digest.digest()))) {
            throw new IOException("Physical Dataset bundle differs from original content commitment");
        }
        current.run();
    }

    @Override public void close() {
        timer.shutdownNow();
    }
}
