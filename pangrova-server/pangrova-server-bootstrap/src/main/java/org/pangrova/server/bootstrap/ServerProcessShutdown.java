package org.pangrova.server.bootstrap;

import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.lifecycle.LifecycleGuard;
import org.pangrova.common.lifecycle.ResourceCloser;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Coordinates process exit with the thread starting the server. Startup owns rollback.
 * After startup the interrupted main thread and JVM hook share one shutdown.
 */
@ThreadSafe
public final class ServerProcessShutdown implements Runnable {
    private static final long JOIN_NANOS = TimeUnit.MINUTES.toNanos(1);
    private final CountDownLatch exitedStartup = new CountDownLatch(1);
    private final CountDownLatch exitedShutdown = new CountDownLatch(1);
    private final LifecycleGuard stopping = new LifecycleGuard();
    @GuardedBy("this")
    private Thread starter = Thread.currentThread();
    private volatile Runnable shutdown;
    private volatile Thread cleanupOwner;

    /** Publish the running server's process-exit action after startup has actually returned. */
    public void started(Runnable close) {
        Objects.requireNonNull(close, "close");
        endStartup();
        shutdown = close;
        exitedStartup.countDown();
    }

    /** Keep the startup failure and complete rollback before allowing the hook to return. */
    public void failed(Throwable failure, Runnable... rollback) {
        endStartup();
        boolean interrupted = Thread.interrupted();
        try {
            runCleanup(() -> ResourceCloser.closeAll(failure, rollback));
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            exitedStartup.countDown();
        }
    }

    private synchronized void endStartup() {
        if (starter != Thread.currentThread()) {
            throw new IllegalStateException("Only the process startup owner can complete startup");
        }
        starter = null;
    }

    private void runCleanup(Runnable close) {
        cleanupOwner = Thread.currentThread();
        try {
            close.run();
        } finally {
            cleanupOwner = null;
        }
    }

    @Override
    public void run() {
        if (cleanupOwner == Thread.currentThread()) {
            return;
        }
        boolean owner = false;
        boolean interrupted = Thread.interrupted();
        long startedAt = System.nanoTime();
        try {
            synchronized (this) {
                if (starter == Thread.currentThread()) {
                    throw new IllegalStateException("The startup owner cannot join its own startup");
                }
                owner = stopping.tryActivate();
                if (owner && starter != null) {
                    starter.interrupt();
                }
            }
            // JVM exit waits for hooks, even when a non-hook thread is already closing the server.
            var completion = owner ? exitedStartup : exitedShutdown;
            while (completion.getCount() != 0) {
                long remaining = JOIN_NANOS - (System.nanoTime() - startedAt);
                if (remaining <= 0) {
                    throw new IllegalStateException("Timed out joining process " + (owner ? "startup" : "shutdown"));
                }
                try {
                    completion.await(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
            if (owner && shutdown != null) {
                runCleanup(shutdown);
            }
        } finally {
            if (owner) {
                exitedShutdown.countDown();
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
