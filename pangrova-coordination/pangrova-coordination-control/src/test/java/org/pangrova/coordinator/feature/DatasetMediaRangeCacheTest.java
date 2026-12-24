package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.file.access.FileSpaceAccessService.StageHeadScope;
import org.pangrova.file.api.access.StageObjectRetention.Challenge;
import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetMediaRangeCacheTest {
    private static final StageHeadScope STAGE = new StageHeadScope(UUID.randomUUID(), Instant.EPOCH, "test",
            UUID.randomUUID().toString(), 1);
    private static final StorageProfile PROFILE =
            new StorageProfile("test", StorageType.S3, "bucket", "", "http://localhost:9000", "us-east-1",
                    Map.of(), Map.of());

    @Test
    void tenantAndTotalBudgetsAreStrictAcrossCacheEviction() {
        var ticks = new AtomicLong();
        // Each one-byte payload costs 1 KiB in entry accounting plus the byte itself.
        var cache = new DatasetMediaRangeCache(ticks::get, 2050, 1025);
        var first = key("a", "1", "v1");
        var successor = key("a", "2", "v1");
        var independent = key("b", "3", "v1");
        cache.put(first, proof(first));
        cache.put(independent, proof(independent));
        assertThat(cache.get(first)).isNotNull();
        cache.put(successor, proof(successor));
        assertThat(cache.get(first)).isNull();
        assertThat(cache.get(independent)).isNotNull();
        assertThat(cache.get(successor)).isNotNull();
        var thirdTenant = key("c", "4", "v1");
        cache.put(thirdTenant, proof(thirdTenant));
        assertThat(cache.get(independent)).isNull();
        assertThat(cache.get(successor)).isNotNull();
    }

    @Test
    void oldRevisionDifferentPrincipalAndExpiredBytesAreMisses() {
        var ticks = new AtomicLong();
        var cache = new DatasetMediaRangeCache(ticks::get, 4096, 4096);
        var first = key("a", "1", "v1");
        var newer = key("a", "1", "v2");
        cache.put(first, proof(first));
        var differentPrincipal = new DatasetMediaRangeCache.Key(
                new DatasetMediaRangeCache.Identity("a", "other", "manifest", "root"),
                STAGE, "member", first.object(), first.interval());
        assertThat(cache.get(differentPrincipal)).isNull();
        assertThat(cache.get(newer)).isNull();
        assertThatThrownBy(() -> cache.put(newer, proof(first))).isInstanceOf(IllegalArgumentException.class);
        ticks.set(Duration.ofSeconds(30).toNanos() - 1);
        assertThat(cache.get(first)).isNotNull();
        ticks.incrementAndGet();
        assertThat(cache.get(first)).isNull();
    }

    @Test
    void backingReadThatCrossesExpiryCannotReturnCachedBytes() {
        var ticks = new AtomicLong();
        var discards = new java.util.concurrent.atomic.AtomicInteger();
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var cache = new DatasetMediaRangeCache(ticks::get, 2050, 1025, exact ->
                new DatasetMediaRangeCache.Stored() {
                    @Override public JoinedWindow read() {
                        if (reads.incrementAndGet() == 2) ticks.set(Duration.ofSeconds(30).toNanos());
                        return exact;
                    }
                    @Override public void discard() { discards.incrementAndGet(); }
                });
        var key = key("a", "1", "v1");
        cache.put(key, proof(key));
        assertThat(cache.get(key)).isNotNull();
        assertThat(discards).hasValue(0);
        assertThat(cache.get(key)).isNull();
        assertThat(discards).hasValue(1);
        assertThat(cache.get(key)).isNull();
        assertThat(reads).hasValue(2);
        assertThat(discards).hasValue(1);
    }

    @Test
    void memoryBackingDoesNotRepeatTheAlreadyCurrentOriginalAuthorization() {
        var cache = new DatasetMediaRangeCache(System::nanoTime, 2050, 1025);
        var key = key("a", "1", "v1");
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        cache.put(key, proof(key), checks::incrementAndGet, () -> {
            throw new AssertionError("Default immutable in-memory store must not perform additional authority I/O");
        });
        assertThat(checks.get()).isEqualTo(2);
        assertThat(cache.get(key)).isNotNull();
    }

    @Test
    void localReferenceBackingRemainsBoundedAndRejectsPollutionOrCrossTenantReuse(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path parent) throws Exception {
        var ticks = new AtomicLong();
        var original = key("a", "1", "v1");
        var wrongTenant = key("b", "1", "v1");
        try (var backend = new LocalReferenceMediaRangeBackend(parent)) {
            var cache = new DatasetMediaRangeCache(ticks::get, 2050, 1025, backend);
            var bytes = proof(original);
            cache.put(original, bytes);
            assertThat(cache.get(original).bytes()).containsExactly((byte) 1);
            assertThat(cache.get(wrongTenant)).isNull();
            var wrongStage = new StageHeadScope(STAGE.stageId(), STAGE.stageRevision(), STAGE.profileName(),
                    STAGE.profileIncarnationId(), STAGE.profileRevision() + 1);
            var differentScope = new DatasetMediaRangeCache.Key(original.identity(), wrongStage,
                    original.memberId(), original.object(), original.interval());
            var differentRange = new DatasetMediaRangeCache.Key(original.identity(), original.stage(),
                    original.memberId(), original.object(), new Window(1, 1));
            assertThat(cache.get(differentScope)).isNull();
            assertThat(cache.get(differentRange)).isNull();
            java.nio.file.Path path;
            try (var files = java.nio.file.Files.walk(parent)) {
                path = files.filter(item -> item.getFileName().toString().endsWith(".bytes")).findFirst().orElseThrow();
            }
            // Same length and maliciously changed payload cannot replace the original in-memory digest.
            java.nio.file.Files.write(path, new byte[] {42});
            assertThat(cache.get(original)).isNull();
            assertThat(java.nio.file.Files.exists(path)).isFalse();
            cache.put(original, bytes);
            var successor = key("a", "2", "v1");
            cache.put(successor, proof(successor));
            assertThat(cache.get(original)).isNull();
            assertThat(cache.get(successor)).isNotNull();
            ticks.set(Duration.ofSeconds(30).toNanos());
            assertThat(cache.get(successor)).isNull();
        }
        try (var children = java.nio.file.Files.list(parent)) {
            assertThat(children.count()).isZero();
        }
        // A new process/owner gets a fresh private directory and no persisted eligibility index.
        try (var restarted = new LocalReferenceMediaRangeBackend(parent)) {
            var cold = new DatasetMediaRangeCache(ticks::get, 2050, 1025, restarted);
            assertThat(cold.get(original)).isNull();
        }
    }

    @Test
    void failedReplicaEvictionDisablesFurtherReferenceWrites(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path parent) throws Exception {
        try (var backend = new LocalReferenceMediaRangeBackend(parent)) {
            var cache = new DatasetMediaRangeCache(System::nanoTime, 2050, 1025, backend);
            var first = key("a", "1", "v1");
            cache.put(first, proof(first));
            java.nio.file.Path path;
            try (var files = java.nio.file.Files.walk(parent)) {
                path = files.filter(item -> item.getFileName().toString().endsWith(".bytes")).findFirst().orElseThrow();
            }
            var original = java.nio.file.Files.move(path, path.resolveSibling("original-fixture"));
            java.nio.file.Files.createDirectory(path);
            var blocker = java.nio.file.Files.write(path.resolve("fixture"), new byte[] {1});
            try {
                assertThat(cache.get(first)).isNull();
                var second = key("b", "2", "v1");
                cache.put(second, proof(second));
                assertThat(cache.get(second)).isNull();
                try (var files = java.nio.file.Files.walk(parent)) {
                    assertThat(files.filter(item -> item.getFileName().toString().endsWith(".bytes")).count())
                            .isOne();
                }
            } finally {
                java.nio.file.Files.delete(blocker);
                java.nio.file.Files.delete(path);
                // Restore the exact owned inode for the fixture's final successful close.
                // A missing original is independently tested as an uncertain physical outcome.
                java.nio.file.Files.move(original, path);
            }
        }
    }

    @Test
    void concurrentReadersAreRetiredButChargedUntilTheLastReaderAndDiscardDrain() throws Exception {
        var ticks = new AtomicLong();
        var first = key("a", "1", "v1");
        var independent = key("b", "2", "v1");
        var successor = key("a", "3", "v1");
        var reads = new CountDownLatch(2);
        var releaseFirst = new CountDownLatch(1);
        var releaseSecond = new CountDownLatch(1);
        var discardStarted = new CountDownLatch(1);
        var releaseDiscard = new CountDownLatch(1);
        var readNumber = new AtomicInteger();
        var stores = new AtomicInteger();
        var discards = new AtomicInteger();
        DatasetMediaRangeCache.Backend backing = exact -> {
            int store = stores.incrementAndGet();
            return new DatasetMediaRangeCache.Stored() {
                @Override
                public JoinedWindow read() throws IOException {
                    if (store == 1) {
                        int sequence = readNumber.incrementAndGet();
                        reads.countDown();
                        await(sequence == 1 ? releaseFirst : releaseSecond);
                    }
                    return exact;
                }

                @Override
                public void discard() throws IOException {
                    if (store == 1) {
                        discards.incrementAndGet();
                        discardStarted.countDown();
                        await(releaseDiscard);
                    }
                }
            };
        };
        var cache = new DatasetMediaRangeCache(ticks::get, 2050, 1025, backing);
        cache.put(first, proof(first));
        cache.put(independent, proof(independent));
        var executor = Executors.newFixedThreadPool(3);
        try {
            var completion = new ExecutorCompletionService<JoinedWindow>(executor);
            completion.submit(() -> cache.get(first));
            completion.submit(() -> cache.get(first));
            assertThat(reads.await(3, TimeUnit.SECONDS)).isTrue();
            var other = executor.submit(() -> cache.get(independent));
            assertThat(other.get(3, TimeUnit.SECONDS)).isNotNull();

            // Same-tenant eviction invalidates eligibility but must not discard active reads or
            // overcommit the physical budget, even when no indexed victim remains for that tenant.
            cache.put(successor, proof(successor));
            assertThat(cache.get(first)).isNull();
            assertThat(cache.get(successor)).isNull();
            assertThat(stores.get()).isEqualTo(2);
            assertThat(discards.get()).isZero();
            releaseFirst.countDown();
            var completedFirst = completion.poll(3, TimeUnit.SECONDS);
            assertThat(completedFirst).isNotNull();
            assertThat(completedFirst.get()).isNull();
            assertThat(discards.get()).isZero();
            releaseSecond.countDown();
            assertThat(discardStarted.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(discards.get()).isOne();
            cache.put(successor, proof(successor));
            assertThat(stores.get()).isEqualTo(2);
            assertThat(cache.get(independent)).isNotNull();
            releaseDiscard.countDown();
            var completedSecond = completion.poll(3, TimeUnit.SECONDS);
            assertThat(completedSecond).isNotNull();
            assertThat(completedSecond.get()).isNull();
            cache.put(successor, proof(successor));
            assertThat(stores.get()).isEqualTo(3);
            assertThat(cache.get(successor)).isNotNull();
            assertThat(cache.get(first)).isNull();
        } finally {
            releaseFirst.countDown();
            releaseSecond.countDown();
            releaseDiscard.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void backingFailureAndFailedDisposalDoNotReleaseUnknownPhysicalCapacity() {
        var key = key("a", "1", "v1");
        var successor = key("b", "2", "v1");
        var stores = new AtomicInteger();
        var cache = new DatasetMediaRangeCache(System::nanoTime, 1025, 1025, exact -> {
            stores.incrementAndGet();
            return new DatasetMediaRangeCache.Stored() {
                @Override
                public JoinedWindow read() throws IOException {
                    throw new IOException("original backing read failed");
                }

                @Override
                public void discard() throws IOException {
                    throw new IOException("unknown backing disposal");
                }
            };
        });
        cache.put(key, proof(key));
        assertThat(cache.get(key)).isNull();
        assertThat(cache.get(key)).isNull();
        cache.put(successor, proof(successor));
        assertThat(stores.get()).isOne();
        assertThat(cache.get(successor)).isNull();
    }

    @Test
    void blockedStoreDoesNotBlockIndependentHitOrDuplicateReservation() throws Exception {
        var cacheKey = key("a", "1", "v1");
        var independent = key("b", "2", "v1");
        var sameTenant = key("a", "3", "v1");
        var storeStarted = new CountDownLatch(1);
        var releaseStore = new CountDownLatch(1);
        var stores = new AtomicInteger();
        var cache = new DatasetMediaRangeCache(System::nanoTime, 2050, 1025, exact -> {
            if (stores.incrementAndGet() == 2) {
                storeStarted.countDown();
                await(releaseStore);
            }
            return new DatasetMediaRangeCache.Stored() {
                @Override public JoinedWindow read() { return exact; }
                @Override public void discard() {}
            };
        });
        cache.put(independent, proof(independent));
        var executor = Executors.newFixedThreadPool(3);
        try {
            var writer = executor.submit(() -> cache.put(cacheKey, proof(cacheKey)));
            assertThat(storeStarted.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(executor.submit(() -> cache.get(independent)).get(3, TimeUnit.SECONDS)).isNotNull();
            var duplicate = executor.submit(() -> cache.put(cacheKey, proof(cacheKey)));
            duplicate.get(3, TimeUnit.SECONDS);
            var successor = executor.submit(() -> cache.put(sameTenant, proof(sameTenant)));
            successor.get(3, TimeUnit.SECONDS);
            assertThat(cache.get(cacheKey)).isNull();
            assertThat(cache.get(sameTenant)).isNull();
            assertThat(stores.get()).isEqualTo(2);
            releaseStore.countDown();
            writer.get(3, TimeUnit.SECONDS);
            assertThat(cache.get(cacheKey)).isNotNull();
            assertThat(cache.get(independent)).isNotNull();
            // An already completed competing reservation also needs no duplicate write.
            cache.put(cacheKey, proof(cacheKey));
            assertThat(stores.get()).isEqualTo(2);
        } finally {
            releaseStore.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void pendingStoresAcrossTenantsCannotOvercommitTheTotalBudget() throws Exception {
        var left = key("a", "1", "v1");
        var right = key("b", "2", "v1");
        var overflow = key("c", "3", "v1");
        var started = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var stores = new AtomicInteger();
        var cache = new DatasetMediaRangeCache(System::nanoTime, 2050, 1025, exact -> {
            stores.incrementAndGet();
            started.countDown();
            await(release);
            return new DatasetMediaRangeCache.Stored() {
                @Override public JoinedWindow read() { return exact; }
                @Override public void discard() {}
            };
        });
        var executor = Executors.newFixedThreadPool(3);
        try {
            var first = executor.submit(() -> cache.put(left, proof(left)));
            var second = executor.submit(() -> cache.put(right, proof(right)));
            assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
            executor.submit(() -> cache.put(overflow, proof(overflow))).get(3, TimeUnit.SECONDS);
            assertThat(cache.get(overflow)).isNull();
            assertThat(stores.get()).isEqualTo(2);
            release.countDown();
            first.get(3, TimeUnit.SECONDS);
            second.get(3, TimeUnit.SECONDS);
            assertThat(cache.get(left)).isNotNull();
            assertThat(cache.get(right)).isNotNull();
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void evictionDisposalDoesNotBlockAnIndependentHitAndRetainsItsCapacity() throws Exception {
        var original = key("a", "1", "v1");
        var independent = key("b", "2", "v1");
        var replacement = key("a", "3", "v1");
        var overflow = key("a", "4", "v1");
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var stores = new AtomicInteger();
        var cache = new DatasetMediaRangeCache(System::nanoTime, 2050, 1025, exact -> {
            int sequence = stores.incrementAndGet();
            return new DatasetMediaRangeCache.Stored() {
                @Override public JoinedWindow read() { return exact; }

                @Override
                public void discard() throws IOException {
                    if (sequence == 1) {
                        started.countDown();
                        await(release);
                    }
                }
            };
        });
        cache.put(original, proof(original));
        cache.put(independent, proof(independent));
        var executor = Executors.newFixedThreadPool(3);
        try {
            var writer = executor.submit(() -> cache.put(replacement, proof(replacement)));
            assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(executor.submit(() -> cache.get(independent)).get(3, TimeUnit.SECONDS)).isNotNull();
            executor.submit(() -> cache.put(overflow, proof(overflow))).get(3, TimeUnit.SECONDS);
            assertThat(cache.get(original)).isNull();
            assertThat(cache.get(overflow)).isNull();
            assertThat(stores.get()).isEqualTo(2);
            release.countDown();
            writer.get(3, TimeUnit.SECONDS);
            assertThat(cache.get(replacement)).isNotNull();
            assertThat(cache.get(independent)).isNotNull();
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void storeThatOutlivesTtlIsDiscardedAndCanBeReplacedUnderFreshAuthority() {
        var ticks = new AtomicLong();
        var stores = new AtomicInteger();
        var discards = new AtomicInteger();
        var checks = new AtomicInteger();
        var key = key("a", "1", "v1");
        var cache = new DatasetMediaRangeCache(ticks::get, 1025, 1025, exact -> {
            if (stores.incrementAndGet() == 1) {
                ticks.addAndGet(Duration.ofSeconds(30).toNanos());
            }
            return new DatasetMediaRangeCache.Stored() {
                @Override public JoinedWindow read() { return exact; }
                @Override public void discard() { discards.incrementAndGet(); }
            };
        });
        cache.put(key, proof(key), () -> {}, checks::incrementAndGet);
        assertThat(cache.get(key)).isNull();
        assertThat(discards.get()).isOne();
        assertThat(checks.get()).isEqualTo(2);
        cache.put(key, proof(key), () -> {}, checks::incrementAndGet);
        assertThat(cache.get(key)).isNotNull();
        assertThat(stores.get()).isEqualTo(2);
        assertThat(checks.get()).isEqualTo(3);
    }

    @Test
    void unknownStoreOutcomeAndFailedUnauthorizedCleanupRetainCapacity() {
        var first = key("a", "1", "v1");
        var second = key("b", "2", "v1");
        var third = key("c", "3", "v1");
        var stores = new AtomicInteger();
        var cache = new DatasetMediaRangeCache(System::nanoTime, 2050, 1025, exact -> {
            if (stores.incrementAndGet() == 1) {
                throw new IOException("unknown outcome");
            }
            return new DatasetMediaRangeCache.Stored() {
                @Override public JoinedWindow read() { return exact; }
                @Override public void discard() throws IOException { throw new IOException("unknown cleanup"); }
            };
        });
        cache.put(first, proof(first));
        assertThat(cache.get(first)).isNull();
        assertThatThrownBy(() -> cache.put(second, proof(second), () -> {}, () -> {
            throw new IllegalStateException("authority denied");
        })).hasMessageContaining("authority denied").satisfies(failure ->
                assertThat(failure.getSuppressed()).hasSize(1));
        assertThat(cache.get(second)).isNull();
        cache.put(third, proof(third));
        assertThat(cache.get(third)).isNull();
        assertThat(stores.get()).isEqualTo(2);
    }

    @Test
    void definiteEmptyStoreReleasesOnlyItsOwnReservation() {
        var first = key("a", "1", "v1");
        var second = key("b", "2", "v1");
        var stores = new AtomicInteger();
        var cache = new DatasetMediaRangeCache(System::nanoTime, 1025, 1025, exact -> {
            if (stores.incrementAndGet() == 1) {
                return null;
            }
            return new DatasetMediaRangeCache.Stored() {
                @Override public JoinedWindow read() { return exact; }
                @Override public void discard() {}
            };
        });
        cache.put(first, proof(first));
        assertThat(cache.get(first)).isNull();
        cache.put(second, proof(second));
        assertThat(cache.get(second)).isNotNull();
        assertThat(stores.get()).isEqualTo(2);
    }

    @Test
    void lookupDistinguishesColdAndMemoryMissesFromActualExternalBackingIo() {
        var key = key("a", "1", "v1");
        var ticks = new AtomicLong();
        var memory = new DatasetMediaRangeCache(ticks::get, 1025, 1025);
        assertThat(memory.lookup(key).externalIo()).isFalse();
        memory.put(key, proof(key));
        assertThat(memory.lookup(key).externalIo()).isFalse();
        ticks.addAndGet(Duration.ofSeconds(30).toNanos());
        assertThat(memory.lookup(key).externalIo()).isFalse();

        var external = new DatasetMediaRangeCache(ticks::get, 1025, 1025, exact ->
                new DatasetMediaRangeCache.Stored() {
                    @Override public JoinedWindow read() { return exact; }
                    @Override public void discard() {}
                });
        assertThat(external.lookup(key).externalIo()).isFalse();
        external.put(key, proof(key));
        var hit = external.lookup(key);
        assertThat(hit.bytes()).isNotNull();
        assertThat(hit.externalIo()).isTrue();
        ticks.addAndGet(Duration.ofSeconds(30).toNanos());
        var expired = external.lookup(key);
        assertThat(expired.bytes()).isNull();
        assertThat(expired.externalIo()).isTrue();
        assertThat(external.lookup(key).externalIo()).isFalse();
    }

    private static void await(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IOException("timed out waiting for fixture");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("fixture interrupted", interrupted);
        }
    }

    private static DatasetMediaRangeCache.Key key(String tenant, String root, String version) {
        var object = new ObjectLocation(PROFILE, "stage").exactRevision("object", version, 3);
        return new DatasetMediaRangeCache.Key(new DatasetMediaRangeCache.Identity(tenant, "tester", "manifest", root),
                STAGE, "member", new Challenge(object, "e".repeat(64), 1_000_000L), new Window(2, 1));
    }

    private static JoinedWindow proof(DatasetMediaRangeCache.Key key) {
        byte[] payload = {1};
        return new JoinedWindow(key.object(), key.interval(), payload, Sha256Digests.sha256Hex(payload));
    }
}
