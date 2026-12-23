package org.pangrova.indexing.strategies.test.crosslang;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.codec.TypeSerializer;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.data.btree.BTreePage;
import org.pangrova.indexing.api.data.IndexData;
import org.pangrova.indexing.api.data.bitmap.BitmapIndexData;
import org.pangrova.indexing.api.data.spatial.BoundingBox;
import org.pangrova.indexing.api.data.spatial.RTreeIndexData;
import org.pangrova.indexing.api.data.spatial.RTreeNode;
import org.pangrova.indexing.api.data.sparse.SparseEntry;
import org.pangrova.indexing.api.data.sparse.SparseIndexData;
import org.pangrova.indexing.api.data.text.GinIndexData;
import org.pangrova.indexing.api.data.text.PrefixEntry;
import org.pangrova.indexing.api.data.text.PrefixIndexData;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.SerdeCodec;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.strategies.bitmap.serializer.BitmapSerializer;
import org.pangrova.indexing.strategies.bitmap.serializer.RoaringBitmapCodec;
import org.pangrova.indexing.strategies.btree.serializer.BTreeSerializer;
import org.pangrova.indexing.strategies.gin.serializer.GinSerializer;
import org.pangrova.indexing.strategies.prefix.serializer.PrefixSerializer;
import org.pangrova.indexing.strategies.rtree.serializer.RTreeSerializer;
import org.pangrova.indexing.strategies.sparse.serializer.SparseSerializer;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.stream.IntStream;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent V1 byte fixtures for the variable-size measured streaming codecs. */
class VariablePayloadStreamingTest {

    @Test
    void btreePreservesPageKeysAndPositions() throws Exception {
        var keys = IntStream.range(0, 10000).<Comparable<?>>mapToObj(value -> Long.valueOf(value)).toList();
        var positions = IntStream.range(0, 10000).mapToObj(List::of).toList();
        var page = new BTreePage(keys, positions, 0L, 9999L);
        var data = new BTreeIndexData(List.of(page), true);
        byte[] expected = SerdeCodec.toBytes(out -> {
            out.writeBoolean(true);
            out.writeInt(1);
            out.writeInt(keys.size());
            for (var key : keys) SerdeCodec.writeComparable(out, key);
            SerdeCodec.writeComparable(out, 0L);
            SerdeCodec.writeComparable(out, 9999L);
            for (var value : positions) SerdeCodec.writeIntList(out, value);
        });
        verifyWire(new BTreeSerializer(), data, expected);
    }

    @Test
    void ginPreservesTermPostings() throws Exception {
        var terms = new LinkedHashMap<String, List<Integer>>();
        for (int term = 0; term < 5000; term++) terms.put("term-" + term, List.of(term, term + 1));
        var data = new GinIndexData(terms, true);
        byte[] expected = SerdeCodec.toBytes(out -> {
            out.writeBoolean(true);
            SerdeCodec.writeStringPostings(out, data.elementPostings(), true);
        });
        verifyWire(new GinSerializer(), data, expected);
    }

    @Test
    void prefixPreservesUtfAndOffsets() throws Exception {
        var entries = IntStream.range(0, 5000).mapToObj(value -> new PrefixEntry("prefix-" + value, value)).toList();
        var data = new PrefixIndexData(entries, 10);
        byte[] expected = SerdeCodec.toBytes(out -> {
            out.writeInt(10);
            out.writeInt(entries.size());
            for (var entry : entries) {
                out.writeUTF(entry.prefix());
                out.writeLong(entry.rowOffset());
            }
        });
        verifyWire(new PrefixSerializer(), data, expected);
    }

    @Test
    void sparsePreservesComparableKeysAndOffsets() throws Exception {
        var entries = IntStream.range(0, 5000).mapToObj(value -> new SparseEntry((long) value, value * 8L)).toList();
        var data = new SparseIndexData(entries, 8);
        byte[] expected = SerdeCodec.toBytes(out -> {
            out.writeInt(8);
            out.writeInt(entries.size());
            for (var entry : entries) {
                SerdeCodec.writeComparable(out, entry.key());
                out.writeLong(entry.rowOffset());
            }
        });
        verifyWire(new SparseSerializer(), data, expected);
    }

    @Test
    void rtreePreservesCoordinatesAndChildIndices() throws Exception {
        var nodes = new ArrayList<RTreeNode>();
        nodes.add(new RTreeNode(new BoundingBox(new double[] {0, 1}, new double[] {2001, 2002}),
                IntStream.rangeClosed(1, 2000).boxed().toList(), false));
        nodes.addAll(IntStream.range(0, 2000).mapToObj(value -> new RTreeNode(
                new BoundingBox(new double[] {value, value + 1}, new double[] {value + 2, value + 3}),
                List.of(), true)).toList());
        var data = new RTreeIndexData(nodes, 2000);
        byte[] expected = SerdeCodec.toBytes(out -> {
            out.writeInt(data.leafCount());
            out.writeInt(nodes.size());
            for (var node : nodes) {
                var box = node.boundingBox();
                out.writeBoolean(node.leaf());
                out.writeInt(2);
                for (double minimum : box.minValues()) out.writeDouble(minimum);
                for (double maximum : box.maxValues()) out.writeDouble(maximum);
                SerdeCodec.writeIntList(out, node.childIndices());
            }
        });
        verifyWire(new RTreeSerializer(), data, expected);
    }

    @Test
    void bitmapPreservesOriginalRoaringBytesAndMapOrder() throws Exception {
        var source = new LinkedHashMap<Comparable<?>, byte[]>();
        // Two colliding keys also exercise the existing immutable map iteration contract.
        for (int group = 0; group < 16; group++) {
            var positions = new BitSet();
            for (int row = group; row < 131072; row += 32) positions.set(row);
            source.put(group == 0 ? "Aa" : group == 1 ? "BB" : "group-" + group,
                    RoaringBitmapCodec.serialize(positions));
        }
        var data = new BitmapIndexData(source, false);
        byte[] expected = SerdeCodec.toBytes(out -> {
            out.writeBoolean(false);
            var bitmaps = data.bitmaps();
            out.writeInt(bitmaps.size());
            for (var entry : bitmaps.entrySet()) {
                SerdeCodec.writeComparable(out, entry.getKey());
                SerdeCodec.writeByteArray(out, entry.getValue());
            }
        });
        assertThat(data.bitmapViews().values()).allMatch(ByteBuffer::isReadOnly);
        var first = data.bitmapViews().get("Aa");
        first.get();
        assertThat(data.bitmapViews().get("Aa").position()).isZero();
        verifyWire(new BitmapSerializer(), data, expected);
    }

    private static <T extends IndexData> void verifyWire(TypeSerializer<T> codec, T data, byte[] expectedPayload)
            throws Exception {
        assertThat(expectedPayload.length).isGreaterThan(64 * 1024);
        var payload = codec.prepare(data);
        assertThat(payload.sizeBytes()).isEqualTo(expectedPayload.length);
        assertThat(codec.serialize(data)).containsExactly(expectedPayload);
        var serializer = new IndexSerializer(TypeSerializerRegistry.builder()
                .register(data.indexType(), codec).build(), true);
        var expected = ByteBuffer.allocate(16 + expectedPayload.length + 4)
                .putInt(0x41455448).putShort((short) 1).putShort((short) data.indexType().getStableId())
                .putInt(0).putInt(expectedPayload.length).put(expectedPayload);
        var crc = new CRC32();
        crc.update(expected.array(), 0, expected.position());
        expected.putInt((int) crc.getValue());
        var prepared = serializer.prepare(data);
        assertThat(prepared.sizeBytes()).isEqualTo(expected.capacity());
        for (int attempt = 0; attempt < 2; attempt++) {
            var sink = new ByteArrayOutputStream() {
                @Override
                public synchronized void write(byte[] bytes, int offset, int length) {
                    assertThat(length).isLessThanOrEqualTo(64 * 1024);
                    super.write(bytes, offset, length);
                }
            };
            prepared.writeTo(sink);
            assertThat(sink.toByteArray()).containsExactly(expected.array());
        }
        assertThat(serializer.deserialize(expected.array())).isPresent();
    }
}
