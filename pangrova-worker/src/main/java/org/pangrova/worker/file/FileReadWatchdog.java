package org.pangrova.worker.file;

import java.io.IOException;
import java.io.InputStream;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.ThreadSafe;

/** Owns opened read streams and their absolute-expiry alarms for one file endpoint. */
@ThreadSafe
final class FileReadWatchdog implements AutoCloseable {
    // Worker HTTP pool has 64 threads. Keep file reads below a quarter of that pool.
    static final int DEFAULT_MAX_READS = 16;
    private final ScheduledExecutorService alarms;
    private final Semaphore slots;
    private final Set<FileTransferDeadline> reads = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final AtomicReference<Throwable> cleanupFailure = new AtomicReference<>();
    private final CompletableFuture<Void> closeComplete = new CompletableFuture<>();

    FileReadWatchdog() {
        // A provider may block while closing an expired stream. Keep one expiry lane
        // per admitted read so its cleanup cannot delay unrelated read deadlines.
        this(ManagedExecutorFactory.newScheduledThreadPool("file-read-expiry", DEFAULT_MAX_READS));
    }

    /** Takes ownership of the supplied scheduler, including its shutdown. */
    FileReadWatchdog(ScheduledExecutorService alarms) {
        this(alarms, DEFAULT_MAX_READS);
    }

    FileReadWatchdog(ScheduledExecutorService alarms, int maxReads) {
        this.alarms = java.util.Objects.requireNonNull(alarms, "alarms");
        if (maxReads <= 0) throw new IllegalArgumentException("maxReads must be positive");
        this.slots = new Semaphore(maxReads);
    }

    /** Reserve before provider metadata/body requests without queuing an HTTP thread. */
    Reservation reserve() throws IOException {
        requireOpen();
        if (!slots.tryAcquire()) {
            throw new jakarta.ws.rs.ServiceUnavailableException("File read capacity is exhausted");
        }
        var reservation = new Reservation();
        try {
            requireOpen();
            return reservation;
        } catch (IOException failure) {
            reservation.close();
            throw failure;
        }
    }

    /** Takes ownership of the stream even when registration or alarm admission fails. */
    InputStream open(InputStream input, long deadline, LongSupplier clock) throws IOException {
        Reservation reservation;
        try {
            reservation = reserve();
        } catch (IOException | RuntimeException | Error failure) {
            try {
                input.close();
            } catch (IOException | RuntimeException | Error closeFailure) {
                if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
        return open(input, deadline, clock, reservation);
    }

    InputStream open(InputStream input, long deadline, LongSupplier clock, Reservation reservation) throws IOException {
        var read = new FileTransferDeadline(input, deadline, clock, this, reservation);
        reads.add(read);
        try {
            requireOpen();
            read.arm(alarms);
            requireOpen();
            return read;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                read.close();
            } catch (IOException | RuntimeException | Error closeFailure) {
                if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    /** One provider operation and, if started, its HTTP body writer share the same slot. */
    final class Reservation implements AutoCloseable {
        private boolean providerClosed;
        private boolean delivering;
        private boolean returned;
        private boolean cleanupFailed;

        synchronized void beginDelivery() throws IOException {
            if (providerClosed || delivering) throw new IOException("File read is closed or already delivering");
            delivering = true;
        }

        synchronized void finishDelivery() {
            delivering = false;
            releaseIfFinished();
        }

        @Override
        public synchronized void close() {
            providerClosed = true;
            releaseIfFinished();
        }

        synchronized void failedCleanup(Throwable failure) {
            cleanupFailed = true;
            providerClosed = true;
            rememberFailure(failure);
        }

        private void releaseIfFinished() {
            if (providerClosed && !delivering && !returned && !cleanupFailed) {
                returned = true;
                slots.release();
            }
        }
    }

    void released(FileTransferDeadline read, Throwable failure) {
        if (failure != null) rememberFailure(failure);
        reads.remove(read);
    }

    private void requireOpen() throws IOException {
        if (stopped.get()) throw new IOException("File read endpoint is closed");
    }

    @Override
    public void close() {
        if (stopped.compareAndSet(false, true)) {
            try {
                retire();
                closeComplete.complete(null);
            } catch (RuntimeException | Error failure) {
                closeComplete.completeExceptionally(failure);
            }
        }
        try {
            closeComplete.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException cause) throw cause;
            if (failure.getCause() instanceof Error cause) throw cause;
            throw new IllegalStateException("File read cleanup failed", failure.getCause());
        }
    }

    private void retire() {
        try {
            alarms.shutdownNow();
        } catch (RuntimeException failure) {
            rememberFailure(failure);
        }
        for (var read : reads) {
            try {
                read.close();
            } catch (IOException | RuntimeException | Error failure) {
                rememberFailure(failure);
            }
        }
        Throwable failure = cleanupFailure.get();
        if (failure instanceof Error error) throw error;
        if (failure != null) throw new IllegalStateException("File read cleanup failed", failure);
    }

    private void rememberFailure(Throwable failure) {
        cleanupFailure.updateAndGet(previous -> {
            if (previous == null || (failure instanceof Error && !(previous instanceof Error))) return failure;
            return previous;
        });
    }
}
