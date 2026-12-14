package org.pangrova.indexing.strategies.test.crosslang;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.indexing.api.data.CompositeIndexKey;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.data.btree.BTreePage;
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

/** BTree owns ordered page data and retains the existing cross-language V1 contract. */
class BTreeDataOwnershipTest {
    // Complete V1 artifacts captured from the production SPI before the package move.
    private static final byte[] SCALAR_KEYS_V1 = HexFormat.of().parseHex(
            "4145544800010001000000000000005500000000020000000203000000000000000a030000000000"
                    + "00001403000000000000000a0300000000000000140000000203000000000000001e030000000000"
                    + "00002803000000000000001e03000000000000002805baf716");
    private static final byte[] SCALAR_POSITIONS_V1 = HexFormat.of().parseHex(
            "4145544800010001000000000000007501000000020000000203000000000000000a030000000000"
                    + "00001403000000000000000a03000000000000001400000001000000010000000100000003000000"
                    + "0203000000000000001e03000000000000002803000000000000001e030000000000000028000000"
                    + "01000000020000000100000000b93b0426");
    private static final byte[] COMPOSITE_KEYS_V1 = HexFormat.of().parseHex(
            "4145544800010001000000000000008b0000000002000000020b0000000203000000000000000101"
                    + "0001610b00000002030000000000000002010001610b00000002030000000000000001010001610b"
                    + "0000000203000000000000000201000161000000010b00000002030000000000000002010001620b"
                    + "00000002030000000000000002010001620b00000002030000000000000002010001627c367530");
    private static final byte[] COMPOSITE_POSITIONS_V1 = HexFormat.of().parseHex(
            "414554480001000100000000000000a30100000002000000020b0000000203000000000000000101"
                    + "0001610b00000002030000000000000002010001610b00000002030000000000000001010001610b"
                    + "000000020300000000000000020100016100000001000000010000000100000002000000010b0000"
                    + "0002030000000000000002010001620b00000002030000000000000002010001620b000000020300"
                    + "000000000000020100016200000001000000007640748c");

    @Test
    void scalarKeyPagesRetainOriginalWireAndOptionalRowPositions() throws Exception {
        List<List<Comparable<?>>> rows = List.of(List.of(40L), List.of(10L), List.of(30L), List.of(20L));
        var predicate = new RangeQuery("reading", 20L, 30L, true, true);
        var keys = verify(rows, false, predicate, SCALAR_KEYS_V1);
        assertThat(keys.leafPages()).containsExactly(
                new BTreePage(List.of(10L, 20L), null, 10L, 20L),
                new BTreePage(List.of(30L, 40L), null, 30L, 40L));
        var positions = verify(rows, true, predicate, SCALAR_POSITIONS_V1);
        assertThat(positions.leafPages()).containsExactly(
                new BTreePage(List.of(10L, 20L), List.of(List.of(1), List.of(3)), 10L, 20L),
                new BTreePage(List.of(30L, 40L), List.of(List.of(2), List.of(0)), 30L, 40L));
    }

    @Test
    void compositePagesRetainSharedKeyContractAndOriginalWire() throws Exception {
        List<List<Comparable<?>>> rows = List.of(List.of(2L, "b"), List.of(1L, "a"), List.of(2L, "a"));
        var key1 = new CompositeIndexKey(List.of(1L, "a"));
        var key2 = new CompositeIndexKey(List.of(2L, "a"));
        var key3 = new CompositeIndexKey(List.of(2L, "b"));
        var predicate = new EqualTo("bound-key", key2);
        var keys = verify(rows, false, predicate, COMPOSITE_KEYS_V1);
        assertThat(keys.leafPages()).containsExactly(
                new BTreePage(List.of(key1, key2), null, key1, key2),
                new BTreePage(List.of(key3), null, key3, key3));
        var positions = verify(rows, true, predicate, COMPOSITE_POSITIONS_V1);
        assertThat(positions.leafPages()).containsExactly(
                new BTreePage(List.of(key1, key2), List.of(List.of(1), List.of(2)), key1, key2),
                new BTreePage(List.of(key3), List.of(List.of(0)), key3, key3));
    }

    private static BTreeIndexData verify(List<List<Comparable<?>>> rows, boolean positions,
            IndexPredicate predicate, byte[] expectedWire) throws Exception {
        var strategies = ServiceLoader.load(IndexStrategyProvider.class).stream()
                .map(ServiceLoader.Provider::get).toList();
        var providers = strategies.stream().filter(strategy -> strategy.supportedType() == IndexType.BTREE).toList();
        assertThat(providers).hasSize(1);
        var provider = providers.get(0);
        var data = (BTreeIndexData) provider.build(rows.iterator(), Map.of("btree.page_size", "2",
                "btree.store_positions", Boolean.toString(positions)));
        var codec = new IndexSerializer(TypeSerializerRegistry.fromStrategies(strategies), true);
        assertThat(codec.serialize(data)).containsExactly(expectedWire);
        var prepared = codec.prepare(data);
        assertThat(prepared.sizeBytes()).isEqualTo(expectedWire.length);
        var output = new ByteArrayOutputStream();
        prepared.writeTo(output);
        assertThat(output.toByteArray()).containsExactly(expectedWire);
        var reopened = codec.deserialize(expectedWire).orElseThrow();
        assertThat(reopened).isEqualTo(data);
        assertThat(provider.evaluate(reopened, predicate)).isEqualTo(IndexEvalResult.KEEP);
        return data;
    }
}
