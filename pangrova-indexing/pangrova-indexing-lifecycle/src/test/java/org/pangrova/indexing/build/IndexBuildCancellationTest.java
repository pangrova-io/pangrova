package org.pangrova.indexing.build;

import org.pangrova.indexing.enums.IndexBuildOutcome;
import org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.RepeatedTest;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.config.IndexingConfig;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class IndexBuildCancellationTest {
    @Test
    void cancellationDuringSnapshotPinCannotProducePublicationSuccess() throws Exception {
        try (var harness = new Harness()) {
            var result = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            harness.pin.awaitEntry();
            harness.builder.cancelBuild("index-1");
            harness.pin.release();
            assertThat(result.get(5, TimeUnit.SECONDS).isFullySuccessful()).isFalse();
        }
    }

    @Test
    void resubmittingSameIndexDoesNotResurrectItsCancelledBuild() throws Exception {
        try (var harness = new Harness()) {
            var old = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            harness.pin.awaitEntry();
            harness.builder.cancelBuild("index-1");
            var replacement = harness.builder.submitBuildTask(descriptor(""), List.of(), null, null);
            assertThat(replacement.get(5, TimeUnit.SECONDS).isFullySuccessful()).isTrue();
            harness.pin.release();
            assertThat(old.get(5, TimeUnit.SECONDS).isFullySuccessful()).isFalse();
        }
    }

    @Test
    void closeCancelsActiveBuildWithoutClosingBorrowedExecutor() throws Exception {
        try (var harness = new Harness()) {
            var result = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            harness.pin.awaitEntry();
            harness.builder.close();
            assertThat(harness.executor.submit(() -> "still shared").get(5, TimeUnit.SECONDS))
                    .isEqualTo("still shared");
            harness.pin.release();
            assertThat(result.get(5, TimeUnit.SECONDS).isFullySuccessful()).isFalse();
            assertThat(harness.builder.submitBuildTask(descriptor(""), List.of(), null, null)
                    .get(5, TimeUnit.SECONDS).isFullySuccessful()).isFalse();
        }
    }

    @Test
    void cancelledPausedRequestsNeverPinAndDoNotCancelLaterSubmissions() throws Exception {
        var provider = new SnapshotPinProvider() {
            @Override public void pinSnapshot(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) { throw new AssertionError("paused builds must not pin"); }
            @Override public void unpinSnapshot(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {}
            @Override public void validateSnapshotPin(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {}
            @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
                return List.of();
            }
            @Override public List<SnapshotPinReference> getSnapshotPinsForIndex(
                    String catalog, String schema, String table, String indexId) { return List.of(); }
        };
        var config = new IndexingConfig("test-index", false, null, null);
        try (var harness = new Harness(config, provider)) {
            harness.builder.pauseBuilds();
            var cancelled = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            harness.builder.cancelBuild("index-1");
            assertThat(cancelled.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.CANCELLED);
            harness.builder.resumePendingBuilds();
            var replacement = harness.builder.submitBuildTask(descriptor(""), List.of(), null, null);
            assertThat(replacement.get(5, TimeUnit.SECONDS).isFullySuccessful()).isTrue();
        }
    }

    @Test
    void futureCancellationRemovesPausedWorkBeforeResume() throws Exception {
        try (var harness = new Harness()) {
            harness.builder.pauseBuilds();
            var cancelled = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            assertThat(cancelled.cancel(false)).isTrue();
            harness.builder.resumePendingBuilds();
            assertThat(harness.builder.submitBuildTask(descriptor(""), List.of(), null, null)
                    .get(5, TimeUnit.SECONDS).isFullySuccessful()).isTrue();
            assertThat(harness.pin.calls.get()).isZero();
            assertThat(cancelled.isCancelled()).isTrue();
        }
    }

    @Test
    void interruptedDispatcherCannotAbandonAnotherQueuedBuild() throws Exception {
        try (var harness = new Harness()) {
            harness.builder.pauseBuilds();
            var queued = harness.builder.submitBuildTask(descriptor(""), List.of(), null, null);
            var dispatcher = new Thread(() -> {
                Thread.currentThread().interrupt();
                harness.builder.resumePendingBuilds();
            });
            dispatcher.start();
            dispatcher.join(5000);
            assertThat(dispatcher.isAlive()).isFalse();
            assertThat(queued.get(5, TimeUnit.SECONDS).isFullySuccessful()).isTrue();
        }
    }

    @RepeatedTest(20)
    void resumeRacingQueuedCancellationSettlesTheFutureAndReturnsCapacity() throws Exception {
        try (var harness = new Harness()) {
            harness.builder.pauseBuilds();
            var queued = harness.builder.submitBuildTask(descriptor(""), List.of(), null, null);
            var barrier = new CyclicBarrier(2);
            var resumed = harness.executor.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                harness.builder.resumePendingBuilds();
                return null;
            });
            barrier.await(5, TimeUnit.SECONDS);
            harness.builder.cancelBuild("index-1");
            resumed.get(5, TimeUnit.SECONDS);
            assertThat(queued.get(5, TimeUnit.SECONDS).outcome())
                    .isIn(IndexBuildOutcome.COMPLETED, IndexBuildOutcome.CANCELLED);
            assertThat(harness.builder.submitBuildTask(descriptor(""), List.of(), null, null)
                    .get(5, TimeUnit.SECONDS).isFullySuccessful()).isTrue();
        }
    }

    @RepeatedTest(20)
    void closeRacingSubmissionLeavesNoUnfinishedPausedFuture() throws Exception {
        try (var harness = new Harness()) {
            harness.builder.pauseBuilds();
            var barrier = new CyclicBarrier(2);
            var submitted = harness.executor.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            });
            barrier.await(5, TimeUnit.SECONDS);
            harness.builder.close();
            assertThat(submitted.get(5, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS).isFullySuccessful()).isFalse();
            assertThat(harness.pin.calls.get()).isZero();
        }
    }

    @Test
    void simultaneousCompletionCallbacksCanCancelEachOtherWithoutHoldingAttemptLocks() throws Exception {
        try (var harness = new Harness()) {
            var first = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            var second = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            var callbacks = new CyclicBarrier(2);
            var firstCallback = first.thenRun(() -> cancelFromCallback(harness.builder, callbacks));
            var secondCallback = second.thenRun(() -> cancelFromCallback(harness.builder, callbacks));
            harness.pin.release();
            CompletableFuture.allOf(firstCallback, secondCallback).get(5, TimeUnit.SECONDS);
            assertThat(first.get().isFullySuccessful()).isTrue();
            assertThat(second.get().isFullySuccessful()).isTrue();
        }
    }

    private static void cancelFromCallback(IndexBuildCoordinator builder, CyclicBarrier barrier) {
        try {
            barrier.await(5, TimeUnit.SECONDS);
            builder.cancelBuild("index-1");
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    @Test
    void activeCancellationReturnsOnlyAfterClaimRelease() throws Exception {
        var claims = new RecordingClaims();
        try (var harness = new Harness(claims)) {
            var result = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            harness.pin.awaitEntry();
            harness.builder.cancelBuild("index-1");
            assertThat(result.isDone()).isFalse();
            assertThat(claims.releases.get()).isZero();
            harness.pin.release();
            assertThat(result.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(IndexBuildOutcome.CANCELLED);
            assertThat(claims.releases.get()).isEqualTo(1);
        }
    }

    @Test
    void cancellingActiveFutureStillReleasesClaimWhenBorrowedOperationReturns() throws Exception {
        var claims = new RecordingClaims();
        try (var harness = new Harness(claims)) {
            var result = harness.builder.submitBuildTask(descriptor("42"), List.of(), null, null);
            harness.pin.awaitEntry();
            assertThat(result.cancel(false)).isTrue();
            assertThat(claims.releases.get()).isZero();
            harness.pin.release();
            assertThat(claims.released.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(claims.releases.get()).isEqualTo(1);
            assertThat(result.isCancelled()).isTrue();
        }
    }

    private static final class RecordingClaims implements IndexBuildClaimRepository {
        private final AtomicInteger releases = new AtomicInteger();
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public boolean tryClaim(String index, int generation, String owner, Instant now) {
            return true;
        }

        @Override
        public boolean release(String index, int generation, String owner) {
            releases.incrementAndGet();
            released.countDown();
            return true;
        }

        @Override
        public boolean heartbeat(String index, int generation, String owner, Instant now) { return true; }

    }

    @Test
    void perTenantCapacityQueuesWithoutBlockingAnotherTenant() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var provider = new SnapshotPinProvider() {
            @Override public void pinSnapshot(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {
                if (snapshot.isEmpty()) return;
                entered.countDown();
                try {
                    if (!release.await(15, TimeUnit.SECONDS)) throw new AssertionError("pin barrier timed out");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
            @Override public void unpinSnapshot(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {}
            @Override public void validateSnapshotPin(String catalog, String schema, String table, String snapshot,
                    SnapshotPinOwner owner) {}
            @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
                return List.of();
            }
            @Override public List<SnapshotPinReference> getSnapshotPinsForIndex(
                    String catalog, String schema, String table, String indexId) { return List.of(); }
        };
        var config = new IndexingConfig("test-index", false,
                new org.pangrova.indexing.config.RuntimeConfig(
                        new org.pangrova.indexing.config.BuildConfig(2, 2, 500, 1, 64), null, null),
                null);
        try (var harness = new Harness(config, provider)) {
            var first = harness.builder.submitBuildTask(descriptor("42", "tenant-a"), List.of(), null, null);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var queued = harness.builder.submitBuildTask(descriptor("42", "tenant-a"), List.of(), null, null);
            var otherTenant = harness.builder.submitBuildTask(descriptor("", "tenant-b"), List.of(), null, null);
            assertThat(otherTenant.get(5, TimeUnit.SECONDS).isFullySuccessful()).isTrue();
            assertThat(queued.isDone()).isFalse();
            release.countDown();
            CompletableFuture.allOf(first, queued).get(5, TimeUnit.SECONDS);
            assertThat(first.join().isFullySuccessful()).isTrue();
            assertThat(queued.join().isFullySuccessful()).isTrue();
        }
    }

    private static IndexDescriptor descriptor(String snapshot) {
        return descriptor(snapshot, "tenant-a");
    }

    private static IndexDescriptor descriptor(String snapshot, String tenant) {
        Instant now = Instant.now();
        return new IndexDescriptor("index-1", "idx", "cat", "sch", "tbl", List.of("col"),
                IndexType.BLOOM_FILTER, Map.of(), IndexState.BUILDING, null, 0,
                snapshot, snapshot, now, now, tenant);
    }

    private static final class Harness implements AutoCloseable {
        private final ExecutorService executor = Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "index-cancellation-test");
            thread.setDaemon(true);
            return thread;
        });
        private final PinBarrier pin = new PinBarrier();
        private final IndexBuildCoordinator builder;

        private Harness() {
            this((IndexBuildClaimRepository) null);
        }

        private Harness(IndexBuildClaimRepository claims) {
            this(null, claims, null);
        }

        private Harness(IndexingConfig config) {
            this(config, null);
        }

        private Harness(IndexingConfig config, SnapshotPinProvider provider) {
            this(config, null, provider);
        }

        private Harness(IndexingConfig config, IndexBuildClaimRepository claims, SnapshotPinProvider provider) {
            builder = new IndexBuildCoordinator(new IndexBuildContext(
                    config == null ? new IndexingConfig("test-index", false, null, null) : config,
                    null, null, null, claims, null, provider == null ? pin : provider, executor), null);
        }

        @Override
        public void close() throws InterruptedException {
            pin.release();
            builder.close();
            executor.shutdown();
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static final class PinBarrier implements SnapshotPinProvider {
        private final AtomicInteger calls = new AtomicInteger();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void awaitEntry() throws InterruptedException {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        }

        void release() {
            released.countDown();
        }

        @Override
        public void pinSnapshot(String catalog, String schema, String table, String snapshot,
                                SnapshotPinOwner owner) {
            calls.incrementAndGet();
            entered.countDown();
            try {
                if (!released.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("Snapshot pin barrier timed out");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        }

        @Override
        public void unpinSnapshot(String catalog, String schema, String table, String snapshot,
                                  SnapshotPinOwner owner) {}

        @Override
        public void validateSnapshotPin(String catalog, String schema, String table, String snapshot,
                                        SnapshotPinOwner owner) {}

        @Override
        public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
            return List.of();
        }

        @Override
        public List<SnapshotPinReference> getSnapshotPinsForIndex(
                String catalog, String schema, String table, String indexId) {
            return List.of();
        }
    }
}
