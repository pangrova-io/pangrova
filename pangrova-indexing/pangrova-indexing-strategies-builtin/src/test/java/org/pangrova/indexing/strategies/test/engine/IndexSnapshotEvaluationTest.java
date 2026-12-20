package org.pangrova.indexing.strategies.test.engine;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.LikePattern;
import org.pangrova.indexing.api.data.BloomFilterIndexData;
import org.pangrova.indexing.api.data.bitmap.BitmapIndexData;
import org.pangrova.indexing.api.data.text.NGramBloomIndexData;
import org.pangrova.indexing.strategies.bitmap.provider.BitmapStrategyProvider;
import org.pangrova.indexing.strategies.bitmap.serializer.BitmapSerializer;
import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;
import org.pangrova.indexing.strategies.bloom.serializer.BloomFilterSerializer;
import org.pangrova.indexing.strategies.ngram.provider.NGramBloomStrategyProvider;
import org.pangrova.indexing.strategies.ngram.serializer.NGramBloomSerializer;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IndexSnapshotEvaluationTest {

    @Test
    void ngramExclusionRequiresAWholeCaseStableLiteral() {
        var provider = new NGramBloomStrategyProvider();
        var values = List.<List<Comparable<?>>>of(List.of("ΟΣΑ"));
        org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
                .isThrownBy(() -> provider.build(values.iterator(), Map.of("ngram.size", "0")));
        var data = provider.build(values.iterator(), Map.of("ngram.size", "2"));
        // Lowercasing the literal gives final sigma. The same substring in the row has medial sigma.
        assertThat(provider.evaluate(data, new LikePattern("key", "ΟΣ%"))).isEqualTo(IndexEvalResult.UNKNOWN);
    }

    @Test
    void ngramSnapshotMutationCannotIntroduceFalseNegatives() {
        var provider = new NGramBloomStrategyProvider();
        var codec = new NGramBloomSerializer();
        var data = (NGramBloomIndexData) provider.build(
                List.<List<Comparable<?>>>of(List.of("haystack needle haystack")).iterator(), Map.of());
        byte[] before = codec.serialize(data);
        Arrays.fill(data.filterData(), (byte) 0);
        var predicate = new LikePattern("key", "%needle%");
        assertThat(provider.evaluate(data, predicate)).isEqualTo(IndexEvalResult.KEEP);
        assertThat(provider.evaluate(codec.deserialize(before), predicate)).isEqualTo(IndexEvalResult.KEEP);
        assertThat(codec.serialize(data)).containsExactly(before);
    }

    @Test
    void bitmapMembershipAndPartialCoverageSurviveSnapshotMutation() {
        var provider = new BitmapStrategyProvider();
        var codec = new BitmapSerializer();
        var data = (BitmapIndexData) provider.build(
                List.<List<Comparable<?>>>of(List.of("present"), List.of("unrecorded")).iterator(),
                Map.of("bitmap.max_cardinality", "1"));
        byte[] before = codec.serialize(data);
        Arrays.fill(data.bitmaps().get("present"), (byte) 0);
        assertThat(provider.evaluate(data, new EqualTo("key", "present"))).isEqualTo(IndexEvalResult.KEEP);
        assertThat(provider.evaluate(data, new EqualTo("key", "unrecorded"))).isEqualTo(IndexEvalResult.UNKNOWN);
        assertThat(codec.serialize(data)).containsExactly(before);
        var restored = codec.deserialize(before);
        assertThat(provider.evaluate(restored, new EqualTo("key", "present"))).isEqualTo(IndexEvalResult.KEEP);
        assertThat(provider.evaluate(restored, new EqualTo("key", "unrecorded"))).isEqualTo(IndexEvalResult.UNKNOWN);
    }
}
