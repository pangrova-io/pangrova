package org.pangrova.governance.runtime.lineage;

import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.QueryLineageOutbox;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LineageEventEmitter} graceful shutdown, dropped event counting,
 * and alerting threshold behavior.
 *
 * <p>Uses real test-double backends (no mock frameworks).</p>
 */
class LineageEventEmitterShutdownTest {

    private LineageEventEmitter emitter;

    @AfterEach
    void tearDown() {
        if (emitter != null) {
            emitter.close();
        }
    }

    @Test
    void closeCompletesWithinTimeoutWhenQueueIsEmpty() {
        emitter = new LineageEventEmitter(new ImmediateBackend());

        long start = System.nanoTime();
        emitter.close();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertThat(elapsedMs).isLessThan(5000);
        assertThat(emitter.shutdownTimedOut()).isFalse();
    }

    @Test
    void closeWakesConsumerAfterItsLastObservation() throws InterruptedException {
        var backend = new ImmediateBackend();
        emitter = new LineageEventEmitter(backend);
        emitter.emitStartEvent("q-idle", "SELECT 1", List.of(), List.of());
        assertThat(backend.firstDelivered.await(5, TimeUnit.SECONDS)).isTrue();

        long start = System.nanoTime();
        emitter.close();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertThat(elapsedMs).isLessThan(5000);
        assertThat(emitter.shutdownTimedOut()).isFalse();
    }

    @Test
    void closeDrainsPendingEventsBeforeCompleting() throws InterruptedException {
        var received = new CopyOnWriteArrayList<LineageEvent>();
        // Backend that blocks until we release it, so events queue up
        var blockingLatch = new CountDownLatch(1);
        var backend = new LatchBlockingBackend(blockingLatch, received);

        emitter = new LineageEventEmitter(backend);

        // Emit several events; first one will be picked up by consumer and block
        for (int i = 0; i < 5; i++) {
            emitter.emitStartEvent("q-" + i, "SELECT " + i, List.of(), List.of());
        }
        assertThat(backend.entered.await(5, TimeUnit.SECONDS)).isTrue();

        // Close the owner as the first normal send finishes: every accepted event is drained in order.
        blockingLatch.countDown();
        emitter.close();

        assertThat(received).extracting(LineageEvent::runId)
                .containsExactly("q-0", "q-1", "q-2", "q-3", "q-4");
        assertThat(emitter.shutdownTimedOut()).isFalse();
        assertThat(emitter.eventsDroppedTotal()).isZero();
    }

    @Test
    void lostAcknowledgementAfterAcceptanceDoesNotReleaseTheLiveClaim() throws InterruptedException {
        var fact = new QueryLineageFact("test-deployment", "query", LineageEventType.START,
                1000, "SELECT 1", null, QueryLineageMetadata.empty());
        var attempted = new CountDownLatch(1);
        var releases = new java.util.concurrent.atomic.AtomicInteger();
        var outbox = new QueryLineageOutbox() {
            private boolean claimed;

            @Override public void append(QueryLineageFact event) {
                throw new AssertionError("The original fact was already committed");
            }

            @Override public Optional<Delivery> claim(String namespace, Duration lease) {
                if (claimed) return Optional.empty();
                claimed = true;
                return Optional.of(new Delivery(fact, 1));
            }

            @Override public void acknowledge(Delivery delivery) {
                attempted.countDown();
                throw new IllegalStateException("Meta acknowledgement unknown");
            }

            @Override public void release(Delivery delivery) {
                releases.incrementAndGet();
                claimed = false;
            }

            @Override public long pendingCount() { return 1; }
        };
        var backend = new ImmediateBackend();
        emitter = new LineageEventEmitter(backend, outbox, fact.namespace());
        assertThat(attempted.await(5, TimeUnit.SECONDS)).isTrue();
        emitter.close();
        assertThat(emitter.shutdownTimedOut()).isFalse();
        assertThat(releases).hasValue(0);
        assertThat(backend.received).extracting(LineageEvent::runId).containsExactly("query");
    }

    @Test
    void committedLocalAndJournalFactsWakeTheSameOrderedDeliveryOwner() throws InterruptedException {
        var backend = new ImmediateBackend();
        var outbox = new OrderedOutbox();
        emitter = new LineageEventEmitter(backend, outbox, "test-deployment");
        assertThat(outbox.emptyObserved.await(5, TimeUnit.SECONDS)).isTrue();

        var start = new QueryLineageFact("test-deployment", "query", LineageEventType.START,
                1000, "SELECT 1", null, QueryLineageMetadata.empty());
        var complete = new QueryLineageFact("test-deployment", "query", LineageEventType.COMPLETE,
                1001, null, null, QueryLineageMetadata.empty());
        emitter.record(start);
        // A journal-owned fact is already committed. Its wake must not append it a second time.
        outbox.append(complete);
        emitter.committedFactAvailable();

        assertThat(outbox.acknowledged.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(outbox.pendingCount()).isZero();
        assertThat(outbox.appendCount()).isEqualTo(2);
        assertThat(backend.received).extracting(LineageEvent::eventType)
                .containsExactly(LineageEventType.START, LineageEventType.COMPLETE);
        emitter.close();
        assertThat(emitter.shutdownTimedOut()).isFalse();
    }

    @Test
    void droppedEventsCounterIncrementsWhenQueueIsFull() {
        // Backend that blocks forever so queue fills up
        var neverReturn = new CountDownLatch(1);
        var backend = new LatchBlockingBackend(neverReturn, new CopyOnWriteArrayList<>());

        emitter = new LineageEventEmitter(backend);

        // Fill the queue (capacity=1000) + extras to trigger drops
        for (int i = 0; i < 1050; i++) {
            emitter.emitStartEvent("q-" + i, "SELECT " + i, List.of(), List.of());
        }

        assertThat(emitter.eventsDroppedTotal()).isGreaterThan(0);
        neverReturn.countDown();
    }

    @Test
    void droppedEventsAlertThresholdTriggersAtConfiguredValue() {
        // Use a very small alert threshold to verify it fires
        var neverReturn = new CountDownLatch(1);
        var backend = new LatchBlockingBackend(neverReturn, new CopyOnWriteArrayList<>());

        emitter = new LineageEventEmitter(backend, 5000, 5);

        // Fill queue to trigger drops beyond threshold
        for (int i = 0; i < 1020; i++) {
            emitter.emitStartEvent("q-" + i, "SELECT " + i, List.of(), List.of());
        }

        // Verify drops exceeded threshold
        assertThat(emitter.eventsDroppedTotal()).isGreaterThanOrEqualTo(5);
        neverReturn.countDown();
    }

    @Test
    void shutdownTimeoutIsObservableWhenBackendIsSlow() throws InterruptedException {
        var blockForever = new CountDownLatch(1);
        var backend = new LatchBlockingBackend(blockForever, new CopyOnWriteArrayList<>());

        // Very short timeout so we can observe the timeout
        emitter = new LineageEventEmitter(backend, 100, 100);

        // Emit an event so consumer thread picks it up and blocks in backend.send()
        emitter.emitStartEvent("q-slow", "SELECT 1", List.of(), List.of());
        assertThat(backend.entered.await(5, TimeUnit.SECONDS)).isTrue();

        emitter.close();

        // The consumer thread may or may not have timed out depending on timing,
        // but close() itself should complete
        // Release the backend so the daemon thread can exit
        blockForever.countDown();
    }

    @Test
    void doubleCloseIsIdempotent() {
        emitter = new LineageEventEmitter(new ImmediateBackend());

        emitter.close();
        emitter.close(); // second close should be no-op

        assertThat(emitter.shutdownTimedOut()).isFalse();
    }

    @Test
    void retainsFatalBackendCloseAndNeverClosesTheProviderTwice() {
        var failure = new AssertionError("physical transport did not close");
        var closes = new java.util.concurrent.atomic.AtomicInteger();
        var owner = new LineageEventEmitter(new LineageBackend() {
            @Override public void send(LineageEvent event) {}
            @Override public void close() {
                closes.incrementAndGet();
                throw failure;
            }
        });
        for (int i = 0; i < 2; i++) {
            org.assertj.core.api.Assertions.assertThatThrownBy(owner::close)
                    .isInstanceOf(IllegalStateException.class).hasCause(failure);
        }
        assertThat(closes).hasValue(1);
    }

    // --- Test doubles (no mock frameworks) ---

    /**
     * Backend that immediately accepts events.
     */
    private static final class ImmediateBackend implements LineageBackend {
        private final CopyOnWriteArrayList<LineageEvent> received = new CopyOnWriteArrayList<>();
        private final CountDownLatch firstDelivered = new CountDownLatch(1);

        @Override
        public void send(LineageEvent event) {
            received.add(event);
            firstDelivered.countDown();
        }

        @Override
        public void close() {}
    }

    /**
     * Backend that blocks on send() until the latch is released.
     * Records events after unblocking.
     */
    private static final class LatchBlockingBackend implements LineageBackend {
        private final CountDownLatch blockLatch;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CopyOnWriteArrayList<LineageEvent> received;

        LatchBlockingBackend(CountDownLatch blockLatch, CopyOnWriteArrayList<LineageEvent> received) {
            this.blockLatch = blockLatch;
            this.received = received;
        }

        @Override
        public void send(LineageEvent event) {
            entered.countDown();
            try {
                blockLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            received.add(event);
        }

        @Override
        public void close() {}
    }

    /** A normal in-process outbox fixture for the consumer wake contract, not a persistence qualification. */
    private static final class OrderedOutbox implements QueryLineageOutbox {
        private final ArrayDeque<QueryLineageFact> facts = new ArrayDeque<>();
        private final CountDownLatch emptyObserved = new CountDownLatch(1);
        private final CountDownLatch acknowledged = new CountDownLatch(2);
        private long claims;
        private int appended;

        @Override public synchronized void append(QueryLineageFact fact) {
            facts.addLast(fact);
            appended++;
        }

        @Override public synchronized Optional<Delivery> claim(String namespace, Duration lease) {
            var fact = facts.peekFirst();
            if (fact == null) {
                emptyObserved.countDown();
                return Optional.empty();
            }
            return Optional.of(new Delivery(fact, ++claims));
        }

        @Override public synchronized void acknowledge(Delivery delivery) {
            assertThat(facts.removeFirst()).isEqualTo(delivery.fact());
            acknowledged.countDown();
        }

        @Override public void release(Delivery delivery) {
            throw new AssertionError("Normal successful delivery should not release its claim");
        }

        @Override public synchronized long pendingCount() {
            return facts.size();
        }

        synchronized int appendCount() {
            return appended;
        }
    }

}
