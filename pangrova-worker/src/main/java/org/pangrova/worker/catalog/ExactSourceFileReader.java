package org.pangrova.worker.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionCallbackContext;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.BiFunction;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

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
    private Throwable closeFailure;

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

    /** Qualification only: the caller owns an already admitted Worker-enriched task, its byte grant and fence. */
    static ExactSourceFileReader open(TaskRequest task, int splitIndex, LongConsumer reserve, Runnable checkpoint) {
        return open(task, splitIndex, reserve, checkpoint,
                type -> ObjectStoreProviders.open(type, ExactSourceFileReader.class.getClassLoader()),
                System::currentTimeMillis);
    }

    // Test transport and clock seams use the same admitted task route as the dedicated default provider.
    static ExactSourceFileReader open(TaskRequest task, int splitIndex, LongConsumer reserve, Runnable checkpoint,
            Function<StorageType, ObjectStoreAccessorProvider> providers, LongSupplier clock) {
        return open(task, splitIndex, reserve, checkpoint, providers, clock,
                WorkerStorageRevisionScope::sourceFileLocation);
    }

    /** Private Paimon qualification only; the caller owns its retained publication and task drain. */
    static ExactSourceFileReader openRetainedPaimon(TaskRequest task, int splitIndex,
            PaimonRetainedFileRead retained, LongConsumer reserve, Runnable checkpoint,
            Function<StorageType, ObjectStoreAccessorProvider> providers, LongSupplier clock) {
        Objects.requireNonNull(retained);
        return open(task, splitIndex, reserve, checkpoint, providers, clock,
                (split, storage) -> WorkerStorageRevisionScope.retainedPaimonFileLocation(split, storage, retained));
    }

    private static ExactSourceFileReader open(TaskRequest task, int splitIndex, LongConsumer reserve,
            Runnable checkpoint, Function<StorageType, ObjectStoreAccessorProvider> providers, LongSupplier clock,
            BiFunction<DataSplit, ObjectStoreExecutionBinding, ObjectLocation> route) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(reserve, "reserve");
        Objects.requireNonNull(checkpoint, "checkpoint");
        Objects.requireNonNull(providers, "providers");
        Objects.requireNonNull(clock, "clock");
        if (splitIndex < 0 || splitIndex >= task.getSplitsCount() || !task.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Exact source-file requires its admitted task split");
        }
        // This is the existing canonical task authority shape; network admission remains a separate gate.
        CanonicalTaskRequests.validateCallback(ExecutionCallbackContext.newBuilder().setProtocol(task.getProtocol())
                .setSecurity(task.getSecurity()).setAttempt(task.getAttempt()).setResourceGrant(task.getResourceGrant())
                .setDeadlineEpochMs(task.getDeadlineEpochMs()).setTraceContext(task.getTraceContext()).build());
        long deadline = task.getDeadlineEpochMs();
        Runnable guarded = () -> {
            requireUnexpired(deadline, clock);
            checkpoint.run();
            requireUnexpired(deadline, clock);
        };
        guarded.run();
        var split = task.getSplits(splitIndex);
        var storage = selectStorage(task, split);
        return open(split, route.apply(split, storage), reserve, guarded, providers);
    }

    private static ObjectStoreExecutionBinding selectStorage(TaskRequest task, DataSplit split) {
        ObjectStoreExecutionBinding selected = null;
        for (var storage : task.getWorkerLocalStorageBindingsList()) {
            if (!storage.getCatalog().equals(split.getCatalog())
                    || !storage.getTenantId().equals(task.getSecurity().getTenantId())) continue;
            if (selected != null) throw new IllegalArgumentException("Duplicate exact source-file storage authority");
            selected = storage;
        }
        if (selected == null) {
            throw new IllegalArgumentException("Exact source-file task has no local storage authority");
        }
        return selected;
    }

    private static void requireUnexpired(long deadline, LongSupplier clock) {
        long now = clock.getAsLong();
        if (now < 0 || now >= deadline) throw new IllegalStateException("Exact source-file task deadline expired");
    }

    private static ExactSourceFileReader open(DataSplit split, ObjectLocation location,
            LongConsumer reserve, Runnable checkpoint, Function<StorageType, ObjectStoreAccessorProvider> providers) {
        var revision = ExactSourceReadContract.require(split);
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
            checkpoint.run();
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
            try {
                provider.close();
            } catch (RuntimeException | Error failure) {
                closeFailure = failure;
                throw failure;
            }
        } else if (closeFailure != null) {
            // A fresh exception preserves the original cleanup result without self-suppression in try-with-resources.
            throw new IllegalStateException("Exact source-file provider cleanup failed", closeFailure);
        }
    }
}
