package org.pangrova.cache.memory;

import org.junit.jupiter.api.Test;
import org.pangrova.cache.api.CacheKey;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MemoryCacheStoreTest {
    private static final Duration TTL = Duration.ofMinutes(1);

    @Test void payloadBudgetBoundsRetainedValuesWithoutAllocatingEncodedBytes() {
        try (var cache = new MemoryCacheStoreFactory().open(Map.of("max-entries", "10",
                "max-payload-bytes", "64"))) {
            var keys = List.of(key("a"), key("b"), key("c"));
            String payload = "文".repeat(20);
            for (var key : keys) {
                assertThat(cache.putIfCurrent(cache.read(key), payload, TTL)).isTrue();
            }
            assertThat(keys.stream().filter(key -> cache.read(key).value().isPresent()).count()).isEqualTo(1);
        }
    }

    @Test void smallPayloadsStillRespectTheEntryCap() {
        try (var cache = new MemoryCacheStoreFactory().open(Map.of("max-entries", "2",
                "max-payload-bytes", "64"))) {
            var keys = List.of(key("a"), key("b"), key("c"));
            for (var key : keys) {
                assertThat(cache.putIfCurrent(cache.read(key), "", TTL)).isTrue();
            }
            assertThat(keys.stream().filter(key -> cache.read(key).value().isPresent()).count()).isEqualTo(2);
        }
    }

    @Test void oversizedCurrentFillRemovesAnEarlierValueButDoesNotCreateAResidentValue() {
        try (var cache = new MemoryCacheStoreFactory().open(Map.of("max-payload-bytes", "64"))) {
            var key = key("a");
            assertThat(cache.putIfCurrent(cache.read(key), "small", TTL)).isTrue();
            assertThat(cache.read(key).value()).contains("small");
            var before = cache.read(key);
            assertThat(cache.putIfCurrent(before, "x".repeat(33), TTL)).isTrue();
            assertThat(cache.read(key).value()).isEmpty();
            cache.invalidate(key.group(), key.entry());
            assertThat(cache.putIfCurrent(cache.read(key), "new", TTL)).isTrue();
            assertThat(cache.putIfCurrent(before, "x".repeat(33), TTL)).isFalse();
            assertThat(cache.read(key).value()).contains("new");
        }
    }

    @Test void concurrentFillsCannotReviveInvalidatedEntriesOrGroups() throws Exception {
        var workers = Executors.newFixedThreadPool(2);
        try (var store = new MemoryCacheStoreFactory().open(Map.of())) {
            var key = new CacheKey("Aa", "entry", "");
            var sibling = new CacheKey("BB", "entry", "");
            assertThat(store.putIfCurrent(store.read(sibling), "independent", TTL)).isTrue();
            for (int round = 0; round < 40; round++) {
                var observed = store.read(key);
                var start = new CyclicBarrier(2);
                var staleFill = workers.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    return store.putIfCurrent(observed, "obsolete", TTL);
                });
                boolean group = round % 2 == 0;
                var replacement = workers.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    if (group) store.invalidateGroup(key.group());
                    else store.invalidate(key.group(), key.entry());
                    return store.putIfCurrent(store.read(key), "current", TTL);
                });
                staleFill.get(5, TimeUnit.SECONDS);
                assertThat(replacement.get(5, TimeUnit.SECONDS)).isTrue();
                assertThat(store.read(key).value()).contains("current");
                assertThat(store.putIfCurrent(observed, "late", TTL)).isFalse();
            }
            assertThat(store.read(sibling).value()).contains("independent");
        } finally {
            workers.shutdownNow();
            assertThat(workers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test void rejectsNonpositivePayloadBudget() {
        assertThatThrownBy(() -> new MemoryCacheStoreFactory().open(Map.of("max-payload-bytes", "0")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static CacheKey key(String variant) {
        return new CacheKey("catalog", "table", variant);
    }
}
