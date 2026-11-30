package org.pangrova.worker.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.LongConsumer;

/**
 * Private exact ordinary-file range qualification on the shared filesystem SPI.
 * This is not registered as a Native read adapter: ordinary task admission remains closed.
 * Every range is synchronous, bounded, charged before entering the provider, and version-specific.
 */
final class ExactSourceFileReader implements AutoCloseable {
    static final int MAX_RANGE_BYTES = 8 * 1024 * 1024;
    private static final int COPY_BUFFER_BYTES = 64 * 1024;

    private final ObjectLocation location;
    private final ExactObjectRevision revision;
    private final ObjectStoreAccessorProvider provider;
    private final ObjectStoreAccessor accessor;
    private final LongConsumer reserve;
    private final Runnable checkpoint;
    private boolean closed;

    private ExactSourceFileReader(ObjectLocation location, ExactObjectRevision revision,
            ObjectStoreAccessorProvider provider, ObjectStoreAccessor accessor,
            LongConsumer reserve, Runnable checkpoint) {
        this.location = location;
        this.revision = revision;
        this.provider = provider;
        this.accessor = accessor;
        this.reserve = reserve;
        this.checkpoint = checkpoint;
    }

    /** Qualification only. Owner supplies the admitted byte grant and cancellation/fence checkpoint. */
    static ExactSourceFileReader open(DataSplit split, ObjectStoreExecutionBinding storage,
            LongConsumer reserve, Runnable checkpoint) {
        return open(split, storage, reserve, checkpoint,
                type -> ObjectStoreProviders.open(type, ExactSourceFileReader.class.getClassLoader()));
    }

    // Package-private transport seam permits real TLS provider fixtures with isolated trust.
    static ExactSourceFileReader open(DataSplit split, ObjectStoreExecutionBinding storage,
            LongConsumer reserve, Runnable checkpoint, Function<StorageType, ObjectStoreAccessorProvider> providers) {
        Objects.requireNonNull(reserve, "reserve");
        Objects.requireNonNull(checkpoint, "checkpoint");
        var revision = ExactSourceReadContract.require(split);
        var location = WorkerStorageRevisionScope.sourceFileLocation(split, storage);
        checkpoint.run();
        var provider = Objects.requireNonNull(providers.apply(revision.provider()), "provider");
        try {
            if (provider.storageType() != revision.provider()) {
                throw new IllegalStateException("Source file requires the exact qualified provider");
            }
            var accessor = provider.accessor(location.profile());
            if (!accessor.supportsExactVersionReads() || accessor.storageType() != revision.provider()) {
                throw new IllegalStateException("Source file provider has no exact historical range contract");
            }
            var stat = accessor.statRevision(location, revision);
            String path = location.requireRevisionPath(revision.provider(), revision);
            if (!path.equals(stat.path()) || !revision.versionId().equals(stat.immutableVersionId())
                    || revision.sizeBytes() != stat.size()) {
                throw new IllegalStateException("Exact source-file historical version or size differs");
            }
            checkpoint.run();
            return new ExactSourceFileReader(location, revision, provider, accessor, reserve, checkpoint);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, provider);
            throw failure;
        }
    }

    long size() {
        return revision.sizeBytes();
    }

    /**
     * Copies one exact range into caller-owned destination, with at most 64 KiB additional scratch.
     * A failed read advances no caller position; the caller must discard its incomplete bytes.
     * No latest-path read, cache, async prefetch or whole-file materialization is performed.
     */
    synchronized void readAt(long offset, int length, ByteBuffer destination) throws IOException {
        if (closed) throw new IllegalStateException("Exact source-file reader is closed");
        Objects.requireNonNull(destination, "destination");
        if (offset < 0 || length <= 0 || length > MAX_RANGE_BYTES
                || offset > revision.sizeBytes() || length > revision.sizeBytes() - offset
                || destination.isReadOnly() || destination.remaining() < length) {
            throw new IllegalArgumentException("Source-file range exceeds its admitted object or buffer");
        }
        checkpoint.run();
        reserve.accept(length);
        checkpoint.run();
        ByteBuffer target = destination.duplicate();
        byte[] buffer = new byte[Math.min(COPY_BUFFER_BYTES, length)];
        int remaining = length;
        try (var input = accessor.openRevisionRange(location, revision, offset, length)) {
            while (remaining > 0) {
                checkpoint.run();
                int read = input.read(buffer, 0, Math.min(buffer.length, remaining));
                if (read <= 0 || read > remaining) {
                    throw new IOException("Exact source-file range body is truncated or invalid");
                }
                target.put(buffer, 0, read);
                remaining -= read;
            }
            if (input.read() != -1) {
                throw new IOException("Exact source-file range body exceeds its admitted window");
            }
        }
        checkpoint.run();
        destination.position(target.position());
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            provider.close();
        }
    }
}
