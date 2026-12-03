package org.pangrova.testing.integration.e2e.fixture;

import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;

import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;

/**
 * Owns blocking SQL callers in in-process E2E tests. The JDK HTTP client's
 * asynchronous response delivery also uses the common CompletableFuture
 * executor; blocking SQL callers must not occupy those control-plane threads.
 */
public final class BlockingSqlClients implements Executor, AutoCloseable {

    private final ExecutorService clients;

    public BlockingSqlClients(int concurrency) {
        clients = ManagedExecutorFactory.newFixedThreadPool("e2e-sql-client", concurrency);
    }

    @Override
    public void execute(Runnable command) {
        clients.execute(command);
    }

    @Override
    public void close() {
        // A test timeout does not establish physical caller exit. Wait for the
        // existing bounded SQL polling operation before the fixture can reset.
        ExecutorDrain.shutdownAndAwait(clients, Long.getLong("pangrova.e2e.poll.timeout.ms", 600_000L));
    }
}
