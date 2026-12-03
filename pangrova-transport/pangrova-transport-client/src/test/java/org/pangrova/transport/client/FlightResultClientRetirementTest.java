package org.pangrova.transport.client;

import io.grpc.Attributes;
import io.grpc.ServerTransportFilter;
import io.grpc.netty.NettyServerBuilder;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.transport.client.exception.TransportConnectionException;
import org.pangrova.transport.client.security.ResultTransportSecurity;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Arrow Flight RPCs and channel termination, not a simulated transport owner. */
class FlightResultClientRetirementTest {
    @Test
    void failedEndpointRetiresItsActualChannelWhileIndependentResultRemainsOpen() throws Exception {
        try (var healthy = new ServerOwner(); var failed = new ServerOwner();
             var fetcher = new FlightResultFetcher();
             var cursor = fetcher.open(healthy.endpoint("healthy"), deadline())) {
            assertFirstRow(cursor);
            // Repeated independent failure must not retain each obsolete channel
            // until a long-running healthy cursor eventually closes.
            for (int attempt = 1; attempt <= 3; attempt++) {
                assertNotFound(fetcher, failed);
                failed.awaitTermination(attempt);
            }
            assertThat(failed.connected()).isEqualTo(3);
            assertThat(healthy.terminated()).isZero();
            healthy.release();
            assertSecondRowAndEnd(cursor);
        }
    }

    @Test
    void retiredChannelKeepsItsOwnLiveCursorButNotItsReplacement() throws Exception {
        try (var server = new ServerOwner(); var fetcher = new FlightResultFetcher();
             var original = fetcher.open(server.endpoint("healthy"), deadline())) {
            assertFirstRow(original);
            assertNotFound(fetcher, server);
            assertThat(server.connected()).isEqualTo(1);
            assertThat(server.terminated()).isZero();
            try (var replacement = fetcher.open(server.endpoint("healthy"), deadline())) {
                assertFirstRow(replacement);
                assertThat(server.connected()).isEqualTo(2);
                assertThat(server.terminated()).isZero();
                server.release();
                assertSecondRowAndEnd(original);
                original.close();
                server.awaitTermination(1);
                assertSecondRowAndEnd(replacement);
                assertThat(server.terminated()).isEqualTo(1);
            }
        }
    }

    @Test
    void exactRetiredSdkAllocatorIsReleasedBeforeIndependentStreamDrains() throws Exception {
        try (var healthy = new ServerOwner(); var failed = new ServerOwner();
             var allocator = new RootAllocator(16L * 1024 * 1024)) {
            var lifecycle = new ResultTransportLifecycle();
            var executor = ManagedExecutorFactory.newFixedThreadPool("retirement-owner-reader", 2);
            try {
                verifyExactRetirement(healthy, failed, allocator, lifecycle, executor);
                assertThat(lifecycle.beginClose()).isTrue();
                lifecycle.closeStreams();
                lifecycle.closeClients();
                lifecycle.endClose(true);
                assertThat(allocator.getChildAllocators()).isEmpty();
                assertThat(allocator.getAllocatedMemory()).isZero();
            } finally {
                executor.shutdown();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static void verifyExactRetirement(ServerOwner healthy, ServerOwner failed, RootAllocator allocator,
            ResultTransportLifecycle lifecycle, ExecutorService executor) throws Exception {
        try (var operation = lifecycle.enter()) {
            var healthyOwner = sdkOwner(healthy, lifecycle, allocator);
            try (var healthyLease = lifecycle.client("healthy", () -> healthyOwner);
                 var healthyStream = lifecycle.stream(healthyLease, healthyLease.client().getStream(
                         ticket("healthy")), executor)) {
                assertThat(lifecycle.read(executor, healthyStream.stream()).get(5, TimeUnit.SECONDS)).isTrue();
                retireFailedOwner(failed, allocator, lifecycle, executor);
                assertThat(allocator.getChildAllocators()).hasSize(1);
                assertThat(healthyOwner.channelTerminated()).isFalse();
                assertThat(healthyStream.stream().getRoot().getVector(0).getObject(0)).isEqualTo(42);
                healthy.release();
                assertThat(lifecycle.read(executor, healthyStream.stream()).get(5, TimeUnit.SECONDS)).isTrue();
                assertThat(healthyStream.stream().getRoot().getVector(0).getObject(0)).isEqualTo(43);
                assertThat(lifecycle.read(executor, healthyStream.stream()).get(5, TimeUnit.SECONDS)).isFalse();
            }
        }
    }

    private static void retireFailedOwner(ServerOwner failed, RootAllocator allocator,
            ResultTransportLifecycle lifecycle, ExecutorService executor) {
        var failedOwner = sdkOwner(failed, lifecycle, allocator);
        try (var failedLease = lifecycle.client("failed", () -> failedOwner);
             var failedStream = lifecycle.stream(failedLease, failedLease.client().getStream(
                     ticket("missing")), executor)) {
            assertThat(allocator.getChildAllocators()).hasSize(2);
            assertThatThrownBy(() -> lifecycle.read(executor, failedStream.stream())
                    .get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
            failedLease.retire();
            // A released lease is not a drain proof. The actual stream
            // remains registered until its SDK close has returned.
            failedLease.close();
            assertThat(failedOwner.channelTerminated()).isFalse();
            assertThat(allocator.getChildAllocators()).hasSize(2);
        }
        assertThat(failedOwner.channelTerminated()).isTrue();
    }

    @Test
    void closingActualBlockedReadRetiresItAfterTheLastSdkReaderReturns() throws Exception {
        verifyCancellationTail(CancellationMode.RUNNING);
    }

    @Test
    void cancellingAnUnstartedReaderTransfersItsClaimWithoutPrematureStreamClose() throws Exception {
        verifyCancellationTail(CancellationMode.QUEUED);
    }

    @Test
    void rejectedDeferredCleanupRetainsItsExactOwnerUntilExplicitRetry() throws Exception {
        verifyCancellationTail(CancellationMode.REJECTED);
    }

    private enum CancellationMode {
        RUNNING, QUEUED, REJECTED
    }

    private static void verifyCancellationTail(CancellationMode mode) throws Exception {
        try (var healthy = new ServerOwner(); var paused = new ServerOwner();
             var allocator = new RootAllocator(16L * 1024 * 1024)) {
            var lifecycle = new ResultTransportLifecycle();
            var executor = (ThreadPoolExecutor) ManagedExecutorFactory.newBoundedThreadPool(
                    "deferred-result-reader", 1, mode == CancellationMode.REJECTED ? 1 : 8);
            try {
                verifyIndependentStream(healthy, paused, allocator, lifecycle, executor, mode);
                assertThat(lifecycle.beginClose()).isTrue();
                lifecycle.closeStreams();
                lifecycle.closeClients();
                lifecycle.endClose(true);
                assertThat(allocator.getChildAllocators()).isEmpty();
                assertThat(allocator.getAllocatedMemory()).isZero();
            } finally {
                executor.shutdown();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static void verifyIndependentStream(ServerOwner healthy, ServerOwner paused, RootAllocator allocator,
            ResultTransportLifecycle lifecycle, ThreadPoolExecutor executor, CancellationMode mode) throws Exception {
        try (var operation = lifecycle.enter()) {
            var healthyOwner = sdkOwner(healthy, lifecycle, allocator);
            try (var healthyLease = lifecycle.client("healthy", () -> healthyOwner);
                 var healthyStream = lifecycle.stream(healthyLease, healthyLease.client().getStream(
                         ticket("healthy")), executor)) {
                assertThat(lifecycle.read(executor, healthyStream.stream()).get(5, TimeUnit.SECONDS)).isTrue();
                executor.submit(() -> { }).get(5, TimeUnit.SECONDS);
                verifyPausedOwner(paused, allocator, lifecycle, executor, mode);
                assertThat(healthyOwner.channelTerminated()).isFalse();
                assertThat(healthyStream.stream().getRoot().getVector(0).getObject(0)).isEqualTo(42);
                healthy.release();
                assertThat(lifecycle.read(executor, healthyStream.stream()).get(5, TimeUnit.SECONDS)).isTrue();
                assertThat(healthyStream.stream().getRoot().getVector(0).getObject(0)).isEqualTo(43);
                assertThat(lifecycle.read(executor, healthyStream.stream()).get(5, TimeUnit.SECONDS)).isFalse();
            }
        }
    }

    private static void verifyPausedOwner(ServerOwner paused, RootAllocator allocator,
            ResultTransportLifecycle lifecycle, ThreadPoolExecutor executor, CancellationMode mode) throws Exception {
        var pausedOwner = sdkOwner(paused, lifecycle, allocator);
        boolean queued = mode != CancellationMode.RUNNING;
        var rejections = new AtomicInteger();
        executor.setRejectedExecutionHandler((task, pool) -> {
            rejections.incrementAndGet();
            throw new RejectedExecutionException("Test deferred cleanup admission full");
        });
        try (var operation = lifecycle.enter(); var lease = lifecycle.client("paused", () -> pausedOwner)) {
            var stream = lifecycle.stream(lease, lease.client().getStream(ticket("paused")), executor);
            var queueEntered = new CountDownLatch(1);
            var queueRelease = new CountDownLatch(queued ? 1 : 0);
            try {
                assertThat(paused.pausedEntered.await(5, TimeUnit.SECONDS)).isTrue();
                if (queued) {
                    executor.execute(() -> {
                        queueEntered.countDown();
                        awaitQueueRelease(queueRelease);
                    });
                    assertThat(queueEntered.await(5, TimeUnit.SECONDS)).isTrue();
                }
                Future<Boolean> read = lifecycle.read(executor, stream.stream());
                if (!queued) awaitActiveReader(executor);
                assertThat(read.isDone()).isFalse();
                lease.retire();
                assertThatThrownBy(stream::close).isInstanceOf(TransportConnectionException.class)
                        .hasMessageContaining("reader is still owned");
                assertThat(paused.pausedCancelled.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(pausedOwner.channelTerminated()).isFalse();
                assertThat(allocator.getChildAllocators()).hasSize(2);
                lease.close();
                operation.close();
                if (queued) {
                    assertThat(pausedOwner.channelTerminated()).isFalse();
                    assertThat(read.cancel(false)).isTrue();
                    assertThat(pausedOwner.channelTerminated()).isFalse();
                    queueRelease.countDown();
                } else {
                    assertThatThrownBy(() -> read.get(5, TimeUnit.SECONDS))
                            .isInstanceOfSatisfying(ExecutionException.class, error ->
                                    assertThat(error.getCause()).isInstanceOfSatisfying(FlightRuntimeException.class,
                                            flight -> assertThat(flight.status().code()).isEqualTo(FlightStatusCode.CANCELLED)));
                }
                if (mode == CancellationMode.REJECTED) {
                    assertThat(rejections).hasValue(1);
                    awaitEmptyQueue(executor);
                    assertThat(pausedOwner.channelTerminated()).isFalse();
                    assertThat(allocator.getChildAllocators()).hasSize(2);
                    // Retry actual cleanup after the rejected, never-run job.
                    stream.close();
                } else {
                    assertThat(rejections).hasValue(0);
                }
                awaitReleasedOwner(pausedOwner, allocator);
                paused.awaitTermination(1);
            } finally {
                queueRelease.countDown();
                // A regression still cleans up the actual test RPC after
                // recording its failed deferred-release assertion.
                if (!pausedOwner.channelTerminated()) stream.close();
            }
        }
    }

    private static void awaitEmptyQueue(ThreadPoolExecutor executor) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((!executor.getQueue().isEmpty() || executor.getActiveCount() != 0) && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertThat(executor.getQueue()).isEmpty();
        assertThat(executor.getActiveCount()).isZero();
    }

    private static void awaitActiveReader(ThreadPoolExecutor executor) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (executor.getActiveCount() == 0 && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertThat(executor.getActiveCount()).isEqualTo(1);
    }

    private static void awaitQueueRelease(CountDownLatch release) {
        try {
            if (!release.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("Test reader was not released");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Test reader was interrupted", interrupted);
        }
    }

    private static void awaitReleasedOwner(ResultTransportClientOwner owner, RootAllocator allocator)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((!owner.channelTerminated() || allocator.getChildAllocators().size() != 1)
                && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertThat(owner.channelTerminated()).isTrue();
        assertThat(allocator.getChildAllocators()).hasSize(1);
    }

    private static ResultTransportClientOwner sdkOwner(ServerOwner server, ResultTransportLifecycle lifecycle,
            RootAllocator allocator) {
        return ResultTransportClientProvider.open(allocator,
                Location.forGrpcInsecure("127.0.0.1", server.endpoint("unused").port()),
                ResultTransportSecurity.systemTrust(false), lifecycle::registerClient);
    }

    private static Ticket ticket(String value) {
        return new Ticket(value.getBytes(StandardCharsets.UTF_8));
    }

    private static void assertNotFound(FlightResultFetcher fetcher, ServerOwner server) {
        assertThatThrownBy(() -> fetcher.open(server.endpoint("missing"), deadline()).close())
                .isInstanceOfSatisfying(TransportConnectionException.class, error ->
                        assertThat(error.transportErrorCode()).isEqualTo("TRANSPORT_NOT_FOUND"));
    }

    private static void assertFirstRow(ResultCursor cursor) {
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.value(0)).isEqualTo(42);
    }

    private static void assertSecondRowAndEnd(ResultCursor cursor) {
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.value(0)).isEqualTo(43);
        assertThat(cursor.next()).isFalse();
    }

    private static long deadline() {
        return System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    }

    private static final class ServerOwner implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator(16L * 1024 * 1024);
        private final ExecutorService writers = ManagedExecutorFactory.newFixedThreadPool("result-retirement-test", 2);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch pausedEntered = new CountDownLatch(1);
        private final CountDownLatch pausedCancelled = new CountDownLatch(1);
        private final AtomicInteger connected = new AtomicInteger();
        private final AtomicInteger terminated = new AtomicInteger();
        private final FlightServer server;

        ServerOwner() throws Exception {
            var producer = new NoOpFlightProducer() {
                @Override
                public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                    String request = new String(ticket.getBytes(), StandardCharsets.UTF_8);
                    if ("paused".equals(request)) {
                        // Real pending Flight RPC: there is no schema or data
                        // until the client's actual cancellation is delivered.
                        listener.setOnCancelHandler(pausedCancelled::countDown);
                        pausedEntered.countDown();
                        return;
                    }
                    if ("missing".equals(request)) {
                        listener.error(CallStatus.NOT_FOUND.withDescription("Missing result").toRuntimeException());
                        return;
                    }
                    writers.execute(() -> publish(listener));
                }
            };
            Consumer<NettyServerBuilder> configure = builder -> builder.addTransportFilter(new ServerTransportFilter() {
                @Override
                public Attributes transportReady(Attributes attributes) {
                    connected.incrementAndGet();
                    return attributes;
                }
                @Override
                public void transportTerminated(Attributes attributes) {
                    terminated.incrementAndGet();
                }
            });
            server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
                    .transportHint("grpc.builderConsumer", configure).build().start();
        }

        private void publish(org.apache.arrow.flight.FlightProducer.ServerStreamListener listener) {
            try (var root = VectorSchemaRoot.of(new IntVector("id", allocator))) {
                root.allocateNew();
                var ids = (IntVector) root.getVector("id");
                ids.setSafe(0, 42);
                root.setRowCount(1);
                listener.start(root);
                listener.putNext();
                if (!release.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Test reader did not release producer");
                }
                if (listener.isCancelled()) return;
                ids.setSafe(0, 43);
                root.setRowCount(1);
                listener.putNext();
                listener.completed();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                listener.error(interrupted);
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }

        ResultEndpoint endpoint(String ticket) {
            return new ResultEndpoint("127.0.0.1", server.getPort(), ticket, ResultProtocol.GRPC.value());
        }

        int connected() { return connected.get(); }
        int terminated() { return terminated.get(); }

        void awaitTermination(int count) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (terminated() < count && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertThat(terminated()).isEqualTo(count);
        }

        void release() { release.countDown(); }

        @Override
        public void close() throws Exception {
            release();
            writers.shutdown();
            try (allocator; server) {
                assertThat(writers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }
}
