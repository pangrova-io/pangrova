package org.pangrova.coordinator.query.statement;

import org.pangrova.coordinator.query.statement.enums.Result;
import org.pangrova.common.concurrency.ThreadSafe;

import javax.annotation.concurrent.GuardedBy;
import java.util.concurrent.TimeUnit;

/** One coalesced advisory notification per active compaction run, independent of durable settlement. */
@ThreadSafe
final class CompactionRunWakeup {

    @GuardedBy("this")
    private boolean signalled;
    @GuardedBy("this")
    private boolean closed;

    synchronized void signal() {
        if (!closed) {
            signalled = true;
            notifyAll();
        }
    }

    synchronized void close() {
        closed = true;
        notifyAll();
    }

    synchronized Result await(long timeoutMillis) throws InterruptedException {
        long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        long started = System.nanoTime();
        long remaining = timeoutNanos;
        while (!closed && !signalled && remaining > 0) {
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
            remaining = timeoutNanos - (System.nanoTime() - started);
        }
        if (closed) return Result.CLOSED;
        if (!signalled) return Result.TIMED_OUT;
        signalled = false;
        return Result.SIGNALLED;
    }
}
