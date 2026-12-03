package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class TrainingDatasetRetentionPollTest {
    @Test
    void backlogReschedulesOnePassAndIdleOrUnavailableWorkWaits() {
        var delays = new ArrayList<Long>();
        var pending = new ArrayList<Runnable>();
        var scheduler = new ScheduledThreadPoolExecutor(1) {
            @Override
            public ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit) {
                delays.add(unit.toSeconds(delay));
                pending.add(task);
                return super.schedule(task, 1, TimeUnit.DAYS);
            }
        };
        var runs = new AtomicInteger();
        try (var poll = new TrainingDatasetRetentionPoll(scheduler, () -> switch (runs.incrementAndGet()) {
            case 1 -> true;
            case 2 -> false;
            default -> throw new IllegalStateException("Storage unavailable");
        })) {
            poll.start();
            poll.start();
            assertThat(delays).containsExactly(1L);
            for (long next : List.of(1L, 60L, 60L)) {
                assertThat(pending).hasSize(1);
                pending.remove(0).run();
                assertThat(delays.get(delays.size() - 1)).isEqualTo(next);
            }
        } finally {
            scheduler.shutdownNow();
        }
        assertThat(delays).containsExactly(1L, 1L, 60L, 60L);
        assertThat(runs).hasValue(3);
    }
}
