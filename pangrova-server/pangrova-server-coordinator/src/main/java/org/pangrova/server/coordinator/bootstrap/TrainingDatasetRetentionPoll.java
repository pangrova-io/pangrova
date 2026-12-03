package org.pangrova.server.coordinator.bootstrap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Schedules another bounded retention pass only after the previous pass returns. */
final class TrainingDatasetRetentionPoll implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(TrainingDatasetRetentionPoll.class);
    private static final long IDLE_POLL_SECONDS = 60;
    private final ScheduledExecutorService scheduler;
    private final BooleanSupplier poll;
    private ScheduledFuture<?> next;
    private boolean closed;

    TrainingDatasetRetentionPoll(ScheduledExecutorService scheduler, BooleanSupplier poll) {
        this.scheduler = scheduler;
        this.poll = poll;
    }

    synchronized void start() {
        if (next == null) schedule(1);
    }

    private synchronized void schedule(long seconds) {
        if (!closed) next = scheduler.schedule(this::run, seconds, TimeUnit.SECONDS);
    }

    private void run() {
        boolean backlog = false;
        try {
            backlog = poll.getAsBoolean();
        } catch (RuntimeException failure) {
            LOG.warn("event=training_dataset_retention_poll_failed", failure);
        }
        schedule(backlog ? 1 : IDLE_POLL_SECONDS);
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (next != null) next.cancel(false);
    }
}
