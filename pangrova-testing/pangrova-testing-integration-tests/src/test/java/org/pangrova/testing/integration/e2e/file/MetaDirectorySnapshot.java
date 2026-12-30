package org.pangrova.testing.integration.e2e.file;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import org.pangrova.file.api.directory.FileDirectoryReference;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.persistence.file.api.directory.FileDirectoryIndex;

/**
 * Read one bounded, immutable cut from Meta before entering the consumer.
 * A page can be handed to only one consumer at a time. Neither the lock nor
 * the cursor holds a lease on a mutable directory after admission.
 */
final class MetaDirectorySnapshot implements AutoCloseable {
    private final ReentrantLock delivery;
    private final AtomicReference<List<FileStat>> files;
    private final int size;
    private final Instant deadline;
    private int offset;
    private volatile boolean exhausted;
    private volatile Thread consumer;

    private MetaDirectorySnapshot(FileDirectoryIndex index, FileDirectoryReference ref, int size,
            Instant deadline, ReentrantLock delivery) {
        if (size < 1 || size > 1000) throw new IllegalArgumentException("Invalid page size");
        this.size = size;
        this.deadline = Objects.requireNonNull(deadline, "deadline");
        this.delivery = Objects.requireNonNull(delivery, "delivery");
        remaining();
        files = new AtomicReference<>(List.copyOf(index.snapshot(ref)));
        remaining();
    }

    static MetaDirectorySnapshot open(FileDirectoryIndex index, FileDirectoryReference ref,
            int size, Instant deadline) {
        return open(index, ref, size, deadline, new ReentrantLock());
    }

    static MetaDirectorySnapshot open(FileDirectoryIndex index, FileDirectoryReference ref,
            int size, Instant deadline, ReentrantLock delivery) {
        return new MetaDirectorySnapshot(index, ref, size, deadline, delivery);
    }

    private long remaining() {
        long left = Duration.between(Instant.now(), deadline).toNanos();
        if (left <= 0) throw new FileStorageException("Directory read deadline exceeded");
        return left;
    }

    synchronized List<FileStat> nextPage() {
        if (exhausted) return List.of();
        if (released()) throw new IllegalStateException("Reader closed");
        consumer = Thread.currentThread();
        try {
            if (released()) throw new FileStorageException("Cancelled");
            if (!delivery.tryLock(remaining(), TimeUnit.NANOSECONDS)) {
                throw new FileStorageException("Directory read deadline exceeded");
            }
            try {
                remaining();
                var current = files.get();
                if (current == null) throw new FileStorageException("Cancelled");
                if (offset == current.size()) {
                    exhausted = true;
                    files.set(null);
                    return List.of();
                }
                int start = offset;
                offset = Math.min(current.size(), start + size);
                return List.copyOf(current.subList(start, offset));
            } finally {
                delivery.unlock();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            files.set(null);
            throw new FileStorageException("Directory read interrupted", interrupted);
        } catch (FileStorageException expired) {
            files.set(null);
            throw expired;
        } finally {
            synchronized (files) {
                consumer = null;
            }
        }
    }

    boolean released() {
        return files.get() == null;
    }

    void cancel() {
        close();
    }

    @Override
    public void close() {
        files.set(null);
        synchronized (files) {
            var active = consumer;
            if (active != null) active.interrupt();
        }
    }
}
