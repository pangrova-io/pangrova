package org.pangrova.cache.memory;

import org.junit.jupiter.api.Test;
import org.pangrova.cache.api.CacheKey;

import java.time.Duration;
import java.util.List;
import java.util.Map;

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

    @Test void rejectsNonpositivePayloadBudget() {
        assertThatThrownBy(() -> new MemoryCacheStoreFactory().open(Map.of("max-payload-bytes", "0")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static CacheKey key(String variant) {
        return new CacheKey("catalog", "table", variant);
    }
}
