package org.pangrova.server.coordinator.bootstrap;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.runtime.QueryManager;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Observe registration synchronously and pause only the asynchronous planning callback. */
final class AcceptedQueryBarrier extends UnsynchronizedAppenderBase<ILoggingEvent> implements AutoCloseable {
    private final Logger logger = (Logger) LoggerFactory.getLogger(QueryManager.class);
    private final QueryManager manager;
    private final CompletableFuture<String> planning = new CompletableFuture<>();
    private final CountDownLatch release = new CountDownLatch(1);
    private final CompletableFuture<Boolean> resumed = new CompletableFuture<>();

    AcceptedQueryBarrier(QueryManager manager) {
        this.manager = manager;
        start();
        logger.addAppender(this);
    }

    @Override
    protected void append(ILoggingEvent event) {
        // QueryManager registers the accepted state before this event and enqueues dispatch afterwards.
        // A different submission cannot satisfy the barrier for the actual HTTP receipt.
        if (!"event=query_submitted queryId={}".equals(event.getMessage())) return;
        String id = (String) event.getArgumentArray()[0];
        var state = manager.getStateMachine(id);
        if (state == null) return;
        state.addStateChangeListener((previous, current) -> {
            if (previous != QueryState.QUEUED || current != QueryState.PLANNING || !planning.complete(id)) return;
            try {
                resumed.complete(release.await(30, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                resumed.completeExceptionally(interrupted);
            }
        });
    }

    void requirePlanning(SubmitQueryResponse receipt) throws Exception {
        assertEquals(receipt.queryId(), planning.get(10, TimeUnit.SECONDS));
        var state = manager.getStateMachine(receipt.queryId());
        assertTrue(state.hasJournalOwnership());
        assertEquals(QueryState.PLANNING, state.getState());
        assertFalse(resumed.isDone(), "Planning barrier expired during observation");
    }

    @Override
    public void close() {
        release.countDown();
        logger.detachAppender(this);
        stop();
    }

    void requireResumed() throws Exception {
        assertTrue(resumed.get(10, TimeUnit.SECONDS), "Planning resumed before the test released it");
    }
}
