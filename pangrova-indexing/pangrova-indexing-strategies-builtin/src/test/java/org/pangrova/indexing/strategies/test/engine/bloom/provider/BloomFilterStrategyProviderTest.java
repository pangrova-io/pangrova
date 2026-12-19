package org.pangrova.indexing.strategies.test.engine.bloom.provider;

import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;

import org.pangrova.common.bloom.SplitBlockBloomFilter;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.data.BloomFilterIndexData;
import org.pangrova.indexing.api.data.hash.HashIndexData;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.InList;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link BloomFilterStrategyProvider} evaluation.
 */
class BloomFilterStrategyProviderTest {

    private final BloomFilterStrategyProvider provider = new BloomFilterStrategyProvider();

    @Test
    void evaluateWithUncachedBloomFilterStillWorks() {
        SplitBlockBloomFilter filter = buildFilter("alpha", "beta");
        byte[] serialized = filter.toByteArray();
        BloomFilterIndexData uncached = new BloomFilterIndexData(serialized, 8, filter.numBlocks() * 256L);

        assertThat(provider.evaluate(uncached, new EqualTo("col", "alpha")))
                .isEqualTo(IndexEvalResult.KEEP);
        assertThat(provider.evaluate(uncached, new EqualTo("col", "missing")))
                .isEqualTo(IndexEvalResult.SKIP);
    }

    @Test
    void evaluateInListWithBloomFilter() {
        SplitBlockBloomFilter filter = buildFilter("a", "b", "c");
        BloomFilterIndexData data = new BloomFilterIndexData(
                filter.toByteArray(), 8, filter.numBlocks() * 256L);

        assertThat(provider.evaluate(data, new InList("col", List.of("b", "x"))))
                .isEqualTo(IndexEvalResult.KEEP);
        assertThat(provider.evaluate(data, new InList("col", List.of("x", "y"))))
                .isEqualTo(IndexEvalResult.SKIP);
    }

    @Test
    void evaluateReturnsUnknownForNonBloomData() {
        HashIndexData hash = new HashIndexData(new byte[]{1}, 0, 1);

        assertThat(provider.evaluate(hash, new EqualTo("col", "x")))
                .isEqualTo(IndexEvalResult.UNKNOWN);
    }

    @Test
    void supportedTypeIsBloomFilter() {
        assertThat(provider.supportedType()).isEqualTo(IndexType.BLOOM_FILTER);
    }

    private static SplitBlockBloomFilter buildFilter(String... values) {
        SplitBlockBloomFilter.Builder builder = SplitBlockBloomFilter.builder(100, 0.01);
        for (String v : values) {
            builder.put(v);
        }
        return builder.build();
    }
}
