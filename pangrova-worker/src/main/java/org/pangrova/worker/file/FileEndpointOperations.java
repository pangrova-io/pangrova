package org.pangrova.worker.file;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** Retains the endpoint's borrowed provider across each joined synchronous file operation. */
final class FileEndpointOperations {
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);
    private final AtomicBoolean closing = new AtomicBoolean();
    private boolean retired;

    Lease enter() {
        requireOpen();
        var lock = lifecycle.readLock();
        lock.lock();
        try {
            requireOpen();
            return new Lease(lock);
        } catch (RuntimeException | Error failure) {
            lock.unlock();
            throw failure;
        }
    }

    private void requireOpen() {
        if (closing.get()) throw new IllegalStateException("File endpoint is closing");
    }

    /** Seal first, then join the actual synchronous calls before releasing any dependent provider. */
    void closeAfterDrain(Runnable retire) {
        if (lifecycle.getReadHoldCount() != 0) {
            throw new IllegalStateException("File endpoint cannot join its own active operation");
        }
        closing.set(true);
        var lock = lifecycle.writeLock();
        lock.lock();
        try {
            if (!retired) {
                retire.run();
                retired = true;
            }
        } finally {
            lock.unlock();
        }
    }

    static final class Lease implements AutoCloseable {
        private final ReentrantReadWriteLock.ReadLock lock;
        private boolean returned;

        Lease(ReentrantReadWriteLock.ReadLock lock) { this.lock = lock; }

        @Override public void close() {
            if (returned) return;
            returned = true;
            lock.unlock();
        }
    }
}
