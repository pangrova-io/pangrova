package org.pangrova.worker.file;

import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Local owner for ordinary upload cleanup; only the original expired handles are eligible. */
final class FileMultipartSessions implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(FileMultipartSessions.class);
    static final int MAX_SCAN_PER_TICK = 512;
    static final int MAX_ABORTS_PER_TICK = 8;
    static final Duration DEFAULT_INTERVAL = Duration.ofMinutes(1);

    record ActiveUpload(MultipartUpload upload, FileAccessDescriptor authority, long expiresAt) {}

    record CleanupResult(int scanned, int attempted, int settled, int failed) {}

    private final ObjectStoreAccessorFactory accessors;
    private final LongSupplier clock;
    private final Map<String, ActiveUpload> uploads = new ConcurrentHashMap<>();
    private final ScheduledExecutorService maintenance;
    private final ScheduledFuture<?> scheduled;
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    private Iterator<Map.Entry<String, ActiveUpload>> cursor = Collections.emptyIterator();

    FileMultipartSessions(ObjectStoreAccessorFactory accessors, LongSupplier clock, Duration interval) {
        this.accessors = accessors;
        this.clock = clock;
        long milliseconds = interval.toMillis();
        if (milliseconds <= 0) throw new IllegalArgumentException("Multipart cleanup interval must be positive");
        maintenance = ManagedExecutorFactory.newSingleThreadScheduledExecutor("file-multipart-cleanup");
        scheduled = maintenance.scheduleWithFixedDelay(this::maintain, milliseconds, milliseconds,
                TimeUnit.MILLISECONDS);
    }

    void put(ActiveUpload active) {
        uploads.put(active.upload().uploadId(), active);
    }

    ActiveUpload get(String id) {
        return uploads.get(id);
    }

    void forget(String id) {
        uploads.remove(id);
    }

    /** A resumable weakly consistent scan, so persistent failures cannot hide later expired handles. */
    synchronized CleanupResult cleanupExpired() {
        if (stopped.get()) return new CleanupResult(0, 0, 0, 0);
        if (!cursor.hasNext()) cursor = uploads.entrySet().iterator();
        long now = clock.getAsLong();
        int scanned = 0;
        int attempted = 0;
        int settled = 0;
        int failed = 0;
        while (!stopped.get() && scanned < MAX_SCAN_PER_TICK
                && attempted < MAX_ABORTS_PER_TICK && cursor.hasNext()) {
            var entry = cursor.next();
            var active = entry.getValue();
            scanned++;
            if (active.expiresAt() > now || uploads.get(entry.getKey()) != active) continue;
            attempted++;
            try {
                accessors.accessor(active.upload().location().profile()).abortMultipart(active.upload());
                uploads.remove(entry.getKey(), active);
                settled++;
            } catch (RuntimeException failure) {
                failed++;
                LOG.warn("event=multipart_cleanup_pending failureType={}", failure.getClass().getSimpleName());
            }
        }
        return new CleanupResult(scanned, attempted, settled, failed);
    }

    private void maintain() {
        try {
            var result = cleanupExpired();
            if (result.attempted() > 0) {
                LOG.info("event=file_multipart_cleanup scanned={} attempted={} settled={} failed={}",
                        result.scanned(), result.attempted(), result.settled(), result.failed());
            }
        } catch (RuntimeException failure) {
            LOG.warn("event=file_multipart_cleanup_failed failureType={}", failure.getClass().getSimpleName());
        }
    }

    /** Stop new maintenance before joining entered provider calls; never abort nonexpired uploads on shutdown. */
    @Override
    public void close() {
        if (stopped.compareAndSet(false, true)) {
            boolean interrupted = false;
            try {
                scheduled.cancel(false);
                maintenance.shutdown();
                while (!maintenance.isTerminated()) {
                    try {
                        if (maintenance.awaitTermination(1, TimeUnit.MINUTES)) {
                            break;
                        }
                    } catch (InterruptedException ignored) {
                        // An interrupted shutdown thread cannot wait any longer: every later await throws
                        // on entry, so continuing the loop would spin at full CPU without draining.
                        interrupted = true;
                        break;
                    }
                }
                if (!maintenance.isTerminated()) {
                    LOG.warn("event=file_multipart_shutdown_drain_unconfirmed interrupted={}", interrupted);
                }
                synchronized (this) {
                    cursor = Collections.emptyIterator();
                    uploads.clear();
                }
                closed.complete(null);
            } catch (RuntimeException | Error failure) {
                closed.completeExceptionally(failure);
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
        closed.join();
    }
}
