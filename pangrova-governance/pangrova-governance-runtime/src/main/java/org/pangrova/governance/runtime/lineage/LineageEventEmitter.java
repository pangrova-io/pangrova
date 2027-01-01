package org.pangrova.governance.runtime.lineage;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.persistence.query.api.lineage.QueryLineageOutbox;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.governance.api.lineage.DatasetRef;
import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Non-blocking lineage event emitter with bounded queue, retry, and graceful shutdown.
 * Durable mode commits a frozen fact before returning; HTTP delivery remains asynchronous.
 *
 * <p>Concurrency strategy:
 * <ul>
 *   <li>{@code closed} — AtomicBoolean for idempotent shutdown signaling</li>
 *   <li>{@code running} — volatile flag for consumer loop termination</li>
 *   <li>{@code eventsDroppedTotal} — AtomicLong for lock-free dropped event counting</li>
 *   <li>{@code retryQueue} — ArrayBlockingQueue for thread-safe event handoff
 *       between producer (query threads) and consumer (emitter thread)</li>
 *   <li>{@code producerGate} — closes producer admission and coordinates a coalesced work hint;
 *       durable delivery still periodically rescans for commits made by other process owners</li>
 * </ul>
 * </p>
 */
@ThreadSafe
public final class LineageEventEmitter implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(LineageEventEmitter.class);
    private static final int QUEUE_CAPACITY = 1000;
    private static final long DEFAULT_SHUTDOWN_TIMEOUT_MS = 5000;
    private static final long DEFAULT_DROPPED_EVENTS_ALERT_THRESHOLD = 100;
    // A different Coordinator or recovery process may commit a fact without a local signal.
    private static final long DURABLE_IDLE_RESCAN_MS = 500;
    private static final long MAX_RETRY_BACKOFF_MS = 60_000;

    private final LineageBackend backend;
    private final QueryLineageOutbox outbox;
    private final String namespace;
    private final Object producerGate = new Object();
    @org.pangrova.common.concurrency.GuardedBy("producerGate")
    private int enteredProducers;
    @org.pangrova.common.concurrency.GuardedBy("producerGate")
    private boolean workAvailable;
    private static final long DURABLE_DELIVERY_LEASE_SECONDS = 30;
    private final BlockingQueue<LineageEvent> retryQueue;
    private final AtomicLong eventsDroppedTotal = new AtomicLong(0);
    private final ExecutorService executor;
    private final long shutdownTimeoutMs;
    private final long droppedEventsAlertThreshold;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile boolean running = true;
    private volatile boolean shutdownTimedOut = false;
    private volatile Thread consumerThread;
    private volatile Throwable backendCloseFailure;

    /**
     * Creates a new emitter with default shutdown timeout (5s) and alert threshold (100).
     *
     * @param backend destination for lineage events (must not be null)
     */
    public LineageEventEmitter(LineageBackend backend) {
        this(backend, DEFAULT_SHUTDOWN_TIMEOUT_MS, DEFAULT_DROPPED_EVENTS_ALERT_THRESHOLD);
    }

    /**
     * Creates a new emitter with configurable shutdown and alerting parameters.
     *
     * @param backend                     destination for lineage events (must not be null)
     * @param shutdownTimeoutMs           max time to wait for consumer thread termination
     * @param droppedEventsAlertThreshold threshold for dropped events WARN log
     */
    public LineageEventEmitter(LineageBackend backend,
                               long shutdownTimeoutMs,
                               long droppedEventsAlertThreshold) {
        this(backend, shutdownTimeoutMs, droppedEventsAlertThreshold, null, "pangrova");
    }

    /** Uses the same single HTTP owner with durable facts instead of an in-memory queue. */
    public LineageEventEmitter(LineageBackend backend, QueryLineageOutbox outbox, String namespace) {
        this(backend, DEFAULT_SHUTDOWN_TIMEOUT_MS, DEFAULT_DROPPED_EVENTS_ALERT_THRESHOLD,
                java.util.Objects.requireNonNull(outbox, "outbox"), namespace);
    }

    /** Configures a finite drain budget while retaining the same durable delivery owner. */
    public LineageEventEmitter(LineageBackend backend, QueryLineageOutbox outbox,
            String namespace, long shutdownTimeoutMs) {
        this(backend, shutdownTimeoutMs, DEFAULT_DROPPED_EVENTS_ALERT_THRESHOLD,
                java.util.Objects.requireNonNull(outbox, "outbox"), namespace);
    }

    private LineageEventEmitter(LineageBackend backend, long shutdownTimeoutMs,
            long droppedEventsAlertThreshold, QueryLineageOutbox outbox, String namespace) {
        if (backend == null) {
            throw new IllegalArgumentException("backend must not be null");
        }
        if (shutdownTimeoutMs <= 0) {
            throw new IllegalArgumentException("shutdownTimeoutMs must be positive");
        }
        if (droppedEventsAlertThreshold <= 0) {
            throw new IllegalArgumentException("droppedEventsAlertThreshold must be positive");
        }
        this.backend = backend;
        this.outbox = outbox;
        this.namespace = java.util.Objects.requireNonNull(namespace, "namespace");
        if (namespace.isBlank() || namespace.indexOf(0) >= 0) {
            throw new IllegalArgumentException("Lineage requires an unambiguous deployment namespace");
        }
        this.shutdownTimeoutMs = shutdownTimeoutMs;
        this.droppedEventsAlertThreshold = droppedEventsAlertThreshold;
        this.retryQueue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        this.executor = ManagedExecutorFactory.newSingleThreadExecutor("lineage-emitter");
        this.executor.submit(this::processRetryQueue);
    }

    public void emitStartEvent(String queryId, String sql,
                                List<DatasetRef> inputs, List<DatasetRef> outputs) {
        emit(buildEvent(LineageEventType.START, queryId, sql, inputs, outputs, Map.of()));
    }

    public void emitCompleteEvent(String queryId) {
        emit(buildEvent(LineageEventType.COMPLETE, queryId, null, List.of(), List.of(), Map.of()));
    }

    public void emitFailEvent(String queryId, String errorMessage) {
        emit(buildEvent(LineageEventType.FAIL, queryId, null,
            List.of(), List.of(), Map.of("error", errorMessage)));
    }

    /** Enqueues the terminal type with its actual logical dataset lineage and facets. */
    public void emitTerminalEvent(LineageEventType type, String queryId, String sql,
            List<DatasetRef> inputs, List<DatasetRef> outputs, Map<String, String> facets) {
        if (type == LineageEventType.START) {
            throw new IllegalArgumentException("Terminal lineage cannot emit START");
        }
        emit(buildEvent(type, queryId, sql, inputs, outputs, facets));
    }

    /**
     * Returns the total number of events dropped due to queue overflow.
     */
    public long eventsDroppedTotal() {
        return eventsDroppedTotal.get();
    }

    /**
     * Returns whether the last shutdown timed out waiting for the consumer thread.
     */
    public boolean shutdownTimedOut() {
        return shutdownTimedOut;
    }

    /**
     * Graceful shutdown: signals consumer loop to stop, lets the executor drain
     * remaining in-memory events within the timeout. Durable facts remain in the outbox.
     * Repeated close calls may wait again for an owner that previously exceeded the budget.
     *
     * <p>Never calls {@code backend.send()} on the caller's thread — all drain
     * work happens on the consumer thread within the executor's shutdown window.</p>
     *
     * <p>Idempotent: calling close() multiple times is safe.</p>
     */
    @Override
    public void close() {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(shutdownTimeoutMs);
        synchronized (producerGate) {
            closed.set(true);
            running = false;
            producerGate.notifyAll();
        }
        if (Thread.currentThread() == consumerThread) {
            executor.shutdown();
            shutdownTimedOut = true;
            return;
        }
        boolean producersExited = awaitProducers(deadline);
        long remaining = Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
        ResourceCloser.shutdownExecutor(executor, Duration.ofMillis(remaining));
        shutdownTimedOut = !producersExited || !executor.isTerminated();
        LOG.info("action=lineage_emitter_shutdown durableOutbox={} remainingInMemoryQueue={} timedOut={}",
                outbox != null, retryQueue.size(), shutdownTimedOut);
        if (!shutdownTimedOut && backendCloseFailure != null) {
            throw new IllegalStateException("Lineage backend failed to close", backendCloseFailure);
        }
    }

    /** A lifecycle owner may release its reference only after the backend thread has exited. */
    public void closeAndJoin() {
        close();
        if (shutdownTimedOut()) {
            throw new IllegalStateException("Governance lineage owner has not actually terminated");
        }
    }

    /** Commits an exact pre-frozen query fact; journal replay uses the same identity and payload. */
    public void record(QueryLineageFact fact) {
        java.util.Objects.requireNonNull(fact, "fact");
        if (!namespace.equals(fact.namespace())) throw new IllegalArgumentException("Lineage namespace changed");
        enterProducer();
        try {
            if (outbox == null) {
                enqueue(LineageFacts.event(fact));
            } else {
                outbox.append(fact);
                committedFactAvailable();
            }
        } finally {
            exitProducer();
        }
    }

    /**
     * Wakes delivery after a durable fact has committed through the journal or this emitter.
     * A wake is only a hint to rescan the authoritative outbox, not another append or claim.
     */
    public void committedFactAvailable() {
        if (outbox != null) signalWork();
    }

    /** Returns the frozen deployment namespace used in durable event identity. */
    public String namespace() { return namespace; }
    /** True only when emission first commits to the actual metadata outbox. */
    public boolean isDurable() { return outbox != null; }

    private void emit(LineageEvent event) {
        if (outbox != null) {
            record(LineageFacts.fact(namespace, event));
            return;
        }
        enterProducer();
        try {
            enqueue(event);
        } finally {
            exitProducer();
        }
    }

    private void enqueue(LineageEvent event) {
        // BUG-G01: Drop the incoming event on queue full instead of evicting the oldest.
        // Preserves FIFO ordering — a START event already in the queue won't be dropped
        // in favor of a later COMPLETE event.
        if (!retryQueue.offer(event)) {
            long dropped = eventsDroppedTotal.incrementAndGet();
            checkDroppedEventsThreshold(dropped);
        } else {
            signalWork();
        }
    }

    private void signalWork() {
        synchronized (producerGate) {
            if (running && !workAvailable) {
                workAvailable = true;
                producerGate.notifyAll();
            }
        }
    }

    /** Consume a coalesced local hint; durable owners also rescan for remote commits. */
    private void awaitWork(boolean durable) {
        long deadline = durable ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DURABLE_IDLE_RESCAN_MS) : 0;
        synchronized (producerGate) {
            try {
                while (running && !workAvailable) {
                    if (durable) {
                        long remaining = deadline - System.nanoTime();
                        if (remaining <= 0) break;
                        TimeUnit.NANOSECONDS.timedWait(producerGate, remaining);
                    } else {
                        producerGate.wait();
                    }
                }
                workAvailable = false;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void enterProducer() {
        synchronized (producerGate) {
            if (closed.get()) throw new IllegalStateException("Lineage producer admission is closed");
            enteredProducers++;
        }
    }

    private void exitProducer() {
        synchronized (producerGate) {
            enteredProducers--;
            producerGate.notifyAll();
        }
    }

    private boolean awaitProducers(long deadline) {
        synchronized (producerGate) {
            while (enteredProducers > 0) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) return false;
                try {
                    TimeUnit.NANOSECONDS.timedWait(producerGate, remaining);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }
    }

    private void checkDroppedEventsThreshold(long dropped) {
        if (dropped == droppedEventsAlertThreshold || dropped % droppedEventsAlertThreshold == 0) {
            LOG.warn("action=lineage_events_dropped_alert, droppedEventsTotal={}, threshold={}",
                dropped, droppedEventsAlertThreshold);
        }
    }

    private void processRetryQueue() {
        consumerThread = Thread.currentThread();
        try {
            if (outbox == null) processUntilShutdown();
            else processDurableUntilShutdown();
        } finally {
            try {
                backend.close();
            } catch (Exception | Error failure) {
                backendCloseFailure = failure;
                LOG.error("event=lineage_backend_close_failed error={}", failure.getMessage(), failure);
            }
        }
    }

    private void processDurableUntilShutdown() {
        long backoffMs = 1000;
        while (running && !Thread.currentThread().isInterrupted()) {
            QueryLineageOutbox.Delivery delivery = null;
            boolean accepted = false;
            try {
                var claimed = outbox.claim(namespace, Duration.ofSeconds(DURABLE_DELIVERY_LEASE_SECONDS));
                if (claimed.isEmpty()) {
                    awaitWork(true);
                    continue;
                }
                delivery = claimed.orElseThrow();
                backend.send(LineageFacts.event(delivery.fact()));
                accepted = true;
                outbox.acknowledge(delivery);
                backoffMs = 1000;
            } catch (RuntimeException failure) {
                LOG.warn("event=lineage_durable_delivery_pending admitted_fact_retained=true", failure);
                // A successful send may already have a committed ACK. Never make the
                // accepted event retryable while that exact claim could still be live.
                if (delivery != null && !accepted) {
                    try {
                        outbox.release(delivery);
                    } catch (RuntimeException release) {
                        failure.addSuppressed(release);
                    }
                }
                interruptibleSleep(backoffMs);
                backoffMs = Math.min(backoffMs * 2, MAX_RETRY_BACKOFF_MS);
            }
        }
        // Persisted unacknowledged rows remain available to a successor; no failed drain deletes them.
    }

    private void processUntilShutdown() {
        long backoffMs = 1000;
        while (running && !Thread.currentThread().isInterrupted()) {
            // BUG-G02: Peek-based head-of-line retry. The event stays at the head
            // until successfully sent, preserving FIFO order. Only poll() after
            // successful send.
            LineageEvent event = retryQueue.peek();
            if (event == null) {
                awaitWork(false);
                continue;
            }
            backoffMs = trySend(event, backoffMs);
        }
        // Admission is closed first. An already entered transient producer can still
        // enqueue; never retire its physical transport ahead of that producer.
        if (!running && awaitTransientProducers()) drainOnConsumerThread();
    }

    private boolean awaitTransientProducers() {
        synchronized (producerGate) {
            try {
                while (enteredProducers > 0) {
                    producerGate.wait();
                }
                return !Thread.currentThread().isInterrupted();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    private void drainOnConsumerThread() {
        LineageEvent event;
        while (!Thread.currentThread().isInterrupted() && (event = retryQueue.poll()) != null) {
            try {
                backend.send(event);
            } catch (Exception e) {
                LOG.debug("action=lineage_shutdown_drain_fail, runId={}, error={}",
                    event.runId(), e.getMessage());
            }
        }
    }

    private long trySend(LineageEvent event, long currentBackoff) {
        try {
            backend.send(event);
            retryQueue.poll(); // Safe: single consumer thread — no concurrent poll() possible
            return 1000;
        } catch (Exception e) {
            LOG.warn("action=lineage_emit_retry, runId={}, error={}",
                event.runId(), e.getMessage());
            // Event stays at head of queue — no re-enqueue needed
            interruptibleSleep(currentBackoff);
            return Math.min(currentBackoff * 2, MAX_RETRY_BACKOFF_MS);
        }
    }

    /** Local work hints do not reset retry backoff, but shutdown wakes it immediately. */
    private void interruptibleSleep(long ms) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
        synchronized (producerGate) {
            try {
                while (running) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) break;
                    TimeUnit.NANOSECONDS.timedWait(producerGate, remaining);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private LineageEvent buildEvent(LineageEventType type, String queryId,
                                    String sql, List<DatasetRef> inputs,
                                    List<DatasetRef> outputs, Map<String, String> facets) {
        return new LineageEvent(type, queryId, "pangrova-query", sql,
            inputs, outputs, facets, Instant.now());
    }
}
