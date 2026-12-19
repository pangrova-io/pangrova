package org.pangrova.worker.exchange;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Actual runnable ownership: cancellation of a Future is not an exit witness. */
final class ExternalShuffleInputPump implements Runnable {

    private final Runnable work;
    private final Object ownership = new Object();
    private final CountDownLatch exited = new CountDownLatch(1);
    private boolean claimed;
    private Thread runner;

    ExternalShuffleInputPump(Runnable work) {
        this.work = work;
    }

    @Override
    public void run() {
        synchronized (ownership) {
            if (claimed) return;
            claimed = true;
            runner = Thread.currentThread();
        }
        try {
            work.run();
        } finally {
            synchronized (ownership) {
                runner = null;
                exited.countDown();
            }
        }
    }

    void cancel() {
        synchronized (ownership) {
            if (!claimed) {
                claimed = true;
                exited.countDown();
            } else if (runner != null) {
                // Keep ownership until interrupt is delivered. The executor thread
                // must not move on to another task before cancellation reaches it.
                runner.interrupt();
            }
        }
    }

    void awaitExit(long deadlineNanos) throws InterruptedException {
        synchronized (ownership) {
            if (runner == Thread.currentThread()) {
                throw new IllegalStateException("An exchange input pump cannot join itself");
            }
        }
        long remaining = Math.max(0, deadlineNanos - System.nanoTime());
        if (!exited.await(remaining, TimeUnit.NANOSECONDS)) {
            throw new IllegalStateException("External shuffle input pump has not exited");
        }
    }
}
