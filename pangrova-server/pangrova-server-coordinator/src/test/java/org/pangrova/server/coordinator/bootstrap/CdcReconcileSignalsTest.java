package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class CdcReconcileSignalsTest {
    @Test
    void coalescesCommittedDefinitionAndBatchHintsWithOneSuccessorWhileActive() {
        var queue = new ArrayDeque<Runnable>();
        var active = new AtomicBoolean(true);
        var calls = new AtomicInteger();
        var owner = new CdcReconcileSignals(queue::add, active::get, calls::incrementAndGet);
        for (int i = 0; i < 100; i++) owner.request();
        assertThat(queue).hasSize(1);
        queue.removeFirst().run();
        assertThat(calls).hasValue(1);
        owner.request();
        active.set(false);
        queue.removeFirst().run();
        assertThat(calls).hasValue(1);
        owner.request();
        assertThat(queue).isEmpty();
        active.set(true);
        owner.request();
        queue.removeFirst().run();
        assertThat(calls).hasValue(2);
    }
    @Test
    void hintsArrivingDuringARealPassQueueOnlyOneSuccessorAndRejectedExecutorDoesNotStick() {
        var queue = new ArrayDeque<Runnable>();
        var reject = new AtomicBoolean(true);
        var self = new java.util.concurrent.atomic.AtomicReference<CdcReconcileSignals>();
        var calls = new AtomicInteger();
        var owner = new CdcReconcileSignals(task -> {
            if (reject.getAndSet(false)) throw new java.util.concurrent.RejectedExecutionException();
            queue.add(task);
        }, () -> true, () -> {
            if (calls.incrementAndGet() == 1) {
                for (int i = 0; i < 100; i++) self.get().request();
            }
        });
        self.set(owner);
        owner.request();
        assertThat(queue).isEmpty();
        owner.request();
        assertThat(queue).hasSize(1);
        queue.removeFirst().run();
        assertThat(calls).hasValue(1);
        assertThat(queue).hasSize(1);
        queue.removeFirst().run();
        assertThat(calls).hasValue(2);
        assertThat(queue).isEmpty();
    }
}
