package org.pangrova.indexing.strategies.test.crosslang;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.indexing.api.data.sparse.SparseEntry;
import org.pangrova.indexing.api.data.sparse.SparseIndexData;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;

import java.io.ByteArrayOutputStream;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;

/** Sparse scalar sampling owns its data contract independently of spatial geometry. */
class SparseDataOwnershipTest {
    // V1 bytes from the existing production SPI and codec, including header and CRC.
    private static final byte[] DENSE_SAMPLE_V1 = HexFormat.of().parseHex(
            "4145544800010008000000000000004c0000000100000004"
                    + "03000000000000000a00000000000000010300000000000000140000000000000003"
                    + "03000000000000001e00000000000000020300000000000000280000000000000000"
                    + "0cdbc043");

    @Test
    void existingSpiBuildPreparedArtifactAndReopenKeepTheExactV1Contract() throws Exception {
        var strategies = ServiceLoader.load(IndexStrategyProvider.class).stream()
                .map(ServiceLoader.Provider::get).toList();
        var sparseProviders = strategies.stream().filter(strategy -> strategy.supportedType() == IndexType.SPARSE)
                .toList();
        assertThat(sparseProviders).hasSize(1);
        var provider = sparseProviders.get(0);
        List<List<Comparable<?>>> rows = List.of(List.of(40L), List.of(10L), List.of(30L), List.of(20L));
        var data = (SparseIndexData) provider.build(rows.iterator(), Map.of("sparse.stride", "1"));
        assertThat(data.entries()).containsExactly(new SparseEntry(10L, 1L), new SparseEntry(20L, 3L),
                new SparseEntry(30L, 2L), new SparseEntry(40L, 0L));
        var codec = new IndexSerializer(TypeSerializerRegistry.fromStrategies(strategies), true);
        assertThat(codec.serialize(data)).containsExactly(DENSE_SAMPLE_V1);
        var prepared = codec.prepare(data);
        assertThat(prepared.sizeBytes()).isEqualTo(DENSE_SAMPLE_V1.length);
        var output = new ByteArrayOutputStream();
        prepared.writeTo(output);
        assertThat(output.toByteArray()).containsExactly(DENSE_SAMPLE_V1);
        var reopened = codec.deserialize(DENSE_SAMPLE_V1).orElseThrow();
        assertThat(reopened).isEqualTo(data);
        assertThat(provider.evaluate(reopened, new RangeQuery("reading", 20L, 30L, true, true)))
                .isEqualTo(IndexEvalResult.KEEP);
    }
}
