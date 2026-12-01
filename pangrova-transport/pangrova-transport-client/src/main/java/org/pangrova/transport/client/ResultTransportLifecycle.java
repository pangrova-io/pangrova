package org.pangrova.transport.client;

import org.pangrova.transport.client.exception.TransportConnectionException;

import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightStream;
import org.pangrova.common.concurrency.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** Owns admitted result operations, real reader jobs and shared client leases; monitors never perform I/O. */
@ThreadSafe
final class ResultTransportLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(ResultTransportLifecycle.class);
    private final Map<String, CompletableFuture<ClientOwner>> cached = new HashMap<>();
    private final Map<ResultTransportClientOwner, ClientOwner> clients = new IdentityHashMap<>();
    private final Map<FlightStream, StreamOwner> streams = new IdentityHashMap<>();
    private int operations;
    private int readers;
    private boolean sealed;
    private boolean closing;
    private boolean closed;

    synchronized Operation enter() {
        if (sealed) throw failure("Result transport admission is closed", null);
        operations = Math.incrementExact(operations);
        return new Operation();
    }

    synchronized void registerClient(ResultTransportClientOwner client) {
        clients.put(client, new ClientOwner(client));
    }

    ClientLease client(String key, Supplier<ResultTransportClientOwner> factory) {
        for (;;) {
            var proposal = new CompletableFuture<ClientOwner>();
            CompletableFuture<ClientOwner> selected;
            synchronized (this) {
                selected = cached.putIfAbsent(key, proposal);
                if (selected == null) selected = proposal;
            }
            if (selected == proposal) build(key, proposal, factory);
            ClientOwner owner = join(selected);
            synchronized (this) {
                if (owner.retired) continue;
                owner.leases = Math.incrementExact(owner.leases);
                return new ClientLease(key, owner);
            }
        }
    }

    private void build(String key, CompletableFuture<ClientOwner> result,
            Supplier<ResultTransportClientOwner> factory) {
        try {
            ResultTransportClientOwner client = factory.get();
            synchronized (this) {
                result.complete(java.util.Objects.requireNonNull(clients.get(client)));
            }
        } catch (RuntimeException | Error error) {
            synchronized (this) {
                cached.remove(key, result);
            }
            result.completeExceptionally(error);
            throw error;
        }
    }

    private static ClientOwner join(CompletableFuture<ClientOwner> selected) {
        try {
            return selected.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failure.getCause() instanceof Error error) throw error;
            throw failure;
        }
    }

    FutureTask<Boolean> read(ExecutorService executor, Callable<Boolean> action) {
        return read(executor, action, null);
    }

    FutureTask<Boolean> read(ExecutorService executor, FlightStream stream) {
        StreamOwner owner;
        synchronized (this) {
            owner = java.util.Objects.requireNonNull(streams.get(stream), "Unowned stream");
        }
        return read(executor, stream::next, owner);
    }

    private FutureTask<Boolean> read(ExecutorService executor, Callable<Boolean> action, StreamOwner owner) {
        var task = claimRead(action, owner);
        submit(executor, task);
        return task;
    }

    private ReadTask claimRead(Callable<Boolean> action, StreamOwner owner) {
        synchronized (this) {
            if (operations == 0) {
                throw failure("Result read has no admitted stream owner", null);
            }
            if (owner != null && (owner.closing || streams.get(owner.stream) != owner)) {
                throw failure("Result stream admission is closed", null);
            }
            var task = new ReadTask(action, new AtomicBoolean(), owner);
            int nextReaders = Math.incrementExact(readers);
            int nextOwnerReaders = owner == null ? 0 : Math.incrementExact(owner.readers);
            readers = nextReaders;
            if (owner != null) owner.readers = nextOwnerReaders;
            return task;
        }
    }

    private static void submit(ExecutorService executor, ReadTask task) {
        try {
            executor.execute(task);
        } catch (RuntimeException | Error failure) {
            task.cancel(false);
            throw failure;
        }
    }

    synchronized StreamOwner stream(ClientLease lease, FlightStream stream, ExecutorService executor) {
        var client = lease.owner;
        if (lease.released.get() || client.closing || clients.get(client.client) != client
                || streams.containsKey(stream)) {
            throw failure("Result stream has no live client lease", null);
        }
        int nextStreams = Math.incrementExact(client.streams);
        var owner = new StreamOwner(client, stream, executor);
        streams.put(stream, owner);
        client.streams = nextStreams;
        return owner;
    }

    void closeStreams() {
        ArrayList<StreamOwner> snapshot;
        synchronized (this) {
            snapshot = new ArrayList<>(streams.values());
        }
        TransportConnectionException failure = null;
        for (StreamOwner owner : snapshot) {
            try {
                owner.close();
            } catch (TransportConnectionException cleanupFailure) {
                if (failure == null) failure = cleanupFailure;
                else failure.addSuppressed(cleanupFailure);
            }
        }
        if (failure != null) throw failure;
    }

    final class StreamOwner implements AutoCloseable {
        private final ClientOwner client;
        private final FlightStream stream;
        private final ExecutorService executor;
        private ReadTask cleanup;
        private int readers;
        private boolean closing;
        private boolean cancelling;

        StreamOwner(ClientOwner client, FlightStream stream, ExecutorService executor) {
            this.client = client;
            this.stream = stream;
            this.executor = executor;
        }

        FlightStream stream() { return stream; }

        /**
         * Claims one cleanup job while the exact stream is still registered.
         * The registered closing stream itself authorizes cleanup after a
         * failed request's operation and client lease have been released.
         * Acquires the lifecycle monitor (reentrantly during reader handoff);
         * does not perform I/O.
         */
        private ReadTask prepareCleanup() {
            synchronized (ResultTransportLifecycle.this) {
                if (!closing || cancelling || readers != 0 || cleanup != null || streams.get(stream) != this) {
                    return null;
                }
                var task = new ReadTask(() -> {
                    stream.close();
                    synchronized (ResultTransportLifecycle.this) {
                        streams.remove(stream);
                        client.streams--;
                    }
                    closeClient(client, true);
                    return true;
                }, new AtomicBoolean(), null);
                ResultTransportLifecycle.this.readers = Math.incrementExact(ResultTransportLifecycle.this.readers);
                cleanup = task;
                return task;
            }
        }

        @Override public void close() {
            ReadTask selected;
            ReadTask launch;
            boolean cancel;
            synchronized (ResultTransportLifecycle.this) {
                if (streams.get(stream) != this) return;
                closing = true;
                launch = prepareCleanup();
                selected = cleanup;
                cancel = selected == null && !cancelling;
                if (cancel) {
                    // The SDK cancel call is owned transport work too. Do not
                    // let global shutdown slip in after the last reader exits
                    // but before this cancellation returns and yields cleanup.
                    ResultTransportLifecycle.this.readers = Math.incrementExact(ResultTransportLifecycle.this.readers);
                    cancelling = true;
                }
            }
            if (launch != null) launchCleanup(launch);
            if (cancel) requestCancellation();
            if (selected == null) {
                // Report the retained owner, not successful drain, even when
                // cancellation is expected to wake the current SDK reader.
                throw failure("Result stream reader is still owned; retry close after it exits", null);
            }
            awaitCleanup(selected);
        }

        private void requestCancellation() {
            try {
                stream.cancel("Result reader still owns the stream", null);
            } finally {
                ReadTask launch;
                synchronized (ResultTransportLifecycle.this) {
                    // Do not race SDK cancel with its close, even when the
                    // last actual reader returns during cancellation.
                    cancelling = false;
                    ResultTransportLifecycle.this.readers--;
                    launch = prepareCleanup();
                }
                if (launch != null) launchDeferredCleanup(launch);
            }
        }

        private void launchCleanup(ReadTask task) {
            try {
                submit(executor, task);
            } catch (RuntimeException | Error error) {
                resetFailedCleanup(task);
                throw error;
            }
        }

        private void launchDeferredCleanup(ReadTask task) {
            try {
                launchCleanup(task);
            } catch (RuntimeException failure) {
                // Keep the closing stream and client owner for explicit
                // retry; scheduling failure must not replace the read result.
                LOG.warn("Deferred result stream cleanup was not admitted; ownership retained", failure);
            }
        }

        private void awaitCleanup(ReadTask selected) {
            try {
                selected.get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw failure("Result stream close was interrupted; ownership is retained", interrupted);
            } catch (TimeoutException timeout) {
                throw failure("Result stream cleanup is still owned; retry close after it exits", timeout);
            } catch (ExecutionException error) {
                resetFailedCleanup(selected);
                throw failure("Result stream close failed; ownership is retained", error.getCause());
            } catch (java.util.concurrent.CancellationException cancelled) {
                resetFailedCleanup(selected);
                throw failure("Result stream cleanup was not admitted; ownership is retained", cancelled);
            }
        }

        private void resetFailedCleanup(ReadTask selected) {
            synchronized (ResultTransportLifecycle.this) {
                if (cleanup == selected) cleanup = null;
            }
        }
    }

    synchronized boolean beginClose() {
        sealed = true;
        if (closed) return false;
        if (closing || operations != 0 || readers != 0) {
            throw failure("Result operations or readers are still owned; retry close after they exit", null);
        }
        closing = true;
        return true;
    }

    void closeClients() {
        ArrayList<ClientOwner> snapshot;
        synchronized (this) {
            snapshot = new ArrayList<>(clients.values());
        }
        TransportConnectionException failure = null;
        for (ClientOwner owner : snapshot) {
            try {
                closeClient(owner, false);
            } catch (TransportConnectionException cleanupFailure) {
                if (failure == null) failure = cleanupFailure;
                else failure.addSuppressed(cleanupFailure);
            }
        }
        if (failure != null) throw failure;
    }

    synchronized void endClose(boolean succeeded) {
        closed = succeeded;
        closing = false;
        if (succeeded) cached.clear();
    }

    /**
     * Claims the exact owner before I/O. One retired channel must not wait for
     * an unrelated active stream or close another channel sharing its pool key.
     */
    private void closeClient(ClientOwner owner, boolean retiredOnly) {
        synchronized (this) {
            if (clients.get(owner.client) != owner || (retiredOnly && !owner.retired)) return;
            if (owner.closing || owner.leases != 0 || owner.streams != 0) {
                if (retiredOnly) return;
                throw failure("Result client still has owned leases or streams; retry close", null);
            }
            owner.closing = true;
        }
        boolean closedClient = false;
        try {
            owner.client.close();
            closedClient = true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure("Result client close was interrupted; ownership is retained", interrupted);
        } catch (RuntimeException error) {
            throw failure("Result client close failed; ownership is retained", error);
        } finally {
            synchronized (this) {
                if (closedClient) clients.remove(owner.client);
                owner.closing = false;
            }
        }
    }

    private static TransportConnectionException failure(String message, Throwable cause) {
        return new TransportConnectionException("TRANSPORT_LIFECYCLE_FAILED", message, cause);
    }

    final class Operation implements AutoCloseable {
        private final AtomicBoolean released = new AtomicBoolean();

        @Override public void close() {
            if (released.compareAndSet(false, true)) {
                synchronized (ResultTransportLifecycle.this) {
                    operations--;
                }
            }
        }
    }

    final class ClientLease implements AutoCloseable {
        private final String key;
        private final ClientOwner owner;
        private final AtomicBoolean released = new AtomicBoolean();

        ClientLease(String key, ClientOwner owner) {
            this.key = key;
            this.owner = owner;
        }

        FlightClient client() { return owner.client.client(); }

        void retire() {
            synchronized (ResultTransportLifecycle.this) {
                owner.retired = true;
                cached.computeIfPresent(key, (ignored, future) -> future.getNow(null) == owner ? null : future);
            }
        }
        @Override public void close() {
            if (!released.compareAndSet(false, true)) return;
            synchronized (ResultTransportLifecycle.this) {
                owner.leases--;
            }
            closeClient(owner, true);
        }
    }

    private static final class ClientOwner {
        private final ResultTransportClientOwner client;
        private int leases;
        private int streams;
        private boolean retired;
        private boolean closing;

        ClientOwner(ResultTransportClientOwner client) { this.client = client; }
    }

    private final class ReadTask extends FutureTask<Boolean> {
        private final AtomicInteger ownership = new AtomicInteger();
        private final AtomicBoolean returned;
        private final StreamOwner owner;

        ReadTask(Callable<Boolean> action, AtomicBoolean returned, StreamOwner owner) {
            super(() -> {
                try {
                    return action.call();
                } finally {
                    readExited(returned, owner);
                }
            });
            this.returned = returned;
            this.owner = owner;
        }
        @Override public void run() {
            if (!ownership.compareAndSet(0, 1)) return;
            try {
                super.run();
            } finally {
                ownership.set(2);
                readExited(returned, owner);
            }
        }
        @Override protected void done() {
            if (isCancelled() && ownership.compareAndSet(0, 2)) {
                readExited(returned, owner);
            }
        }
    }

    private void readExited(AtomicBoolean returned, StreamOwner owner) {
        if (returned.compareAndSet(false, true)) {
            ReadTask launch = null;
            synchronized (this) {
                readers--;
                if (owner != null) {
                    owner.readers--;
                    // Atomically hand the final real reader claim to the
                    // already-requested cleanup; global close cannot slip
                    // between these two ownership transitions.
                    launch = owner.prepareCleanup();
                }
            }
            if (launch != null) owner.launchDeferredCleanup(launch);
        }
    }
}
