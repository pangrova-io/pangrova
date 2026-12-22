package org.pangrova.indexing.strategies.test.crosslang;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.codec.TypeSerializer;
import org.pangrova.indexing.api.data.BloomFilterIndexData;
import org.pangrova.indexing.api.data.hash.HashIndexData;
import org.pangrova.indexing.api.data.IndexData;
import org.pangrova.indexing.api.data.text.NGramBloomIndexData;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.strategies.bloom.serializer.BloomFilterSerializer;
import org.pangrova.indexing.strategies.hash.serializer.HashSerializer;
import org.pangrova.indexing.strategies.hash.provider.HashStrategyProvider;
import org.pangrova.indexing.strategies.ngram.serializer.NGramBloomSerializer;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;

/** Streaming fixed-length type payloads must preserve their existing byte-level V1 contract. */
class FixedPayloadStreamingTest {
    private static final int CHUNK_BYTES = 64 * 1024;

    @Test
    void hashUsesAnImmutableIndependentTableView() throws Exception {
        var rows = LongStream.range(0, 20_000).mapToObj(value -> List.<Comparable<?>>of(value)).iterator();
        var built = (HashIndexData) new HashStrategyProvider().build(rows, Map.of());
        byte[] table = built.table();
        var data = new HashIndexData(table, built.entryCount(), built.capacity());
        assertThat(table.length).isGreaterThan(CHUNK_BYTES);
        byte[] expected = ByteBuffer.allocate(12 + table.length)
                .putInt(data.entryCount()).putInt(data.capacity()).putInt(table.length).put(table).array();

        table[0] = 39;
        data.table()[0] = 41;
        assertThat(data.tableView().isReadOnly()).isTrue();
        data.tableView().get();
        assertThat(data.tableView().position()).isZero();
        verifyWire(new HashSerializer(), data, expected);
    }

    @Test
    void bloomStreamsTheOriginalLengthPrefixedFilter() throws Exception {
        byte[] filter = exampleBytes();
        long bits = ((long) filter.length) * Byte.SIZE;
        var data = new BloomFilterIndexData(filter, 3, bits);
        byte[] expected = ByteBuffer.allocate(16 + filter.length)
                .putInt(3).putLong(bits).putInt(filter.length).put(filter).array();
        verifyWire(new BloomFilterSerializer(), data, expected);
    }

    @Test
    void ngramBloomStreamsTheOriginalLengthPrefixedFilter() throws Exception {
        byte[] filter = exampleBytes();
        long bits = ((long) filter.length) * Byte.SIZE;
        var data = new NGramBloomIndexData(filter, 5, bits, 4);
        byte[] expected = ByteBuffer.allocate(20 + filter.length)
                .putInt(5).putLong(bits).putInt(4).putInt(filter.length).put(filter).array();
        verifyWire(new NGramBloomSerializer(), data, expected);
    }

    private static byte[] exampleBytes() {
        byte[] data = new byte[3 * CHUNK_BYTES + 32];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i % 127);
        }
        return data;
    }

    private static <T extends IndexData> void verifyWire(TypeSerializer<T> codec, T data, byte[] expectedPayload)
            throws Exception {
        var preparedPayload = codec.prepare(data);
        var payloadOutput = new ChunkOutput();
        preparedPayload.writeTo(payloadOutput);
        assertThat(preparedPayload.sizeBytes()).isEqualTo(expectedPayload.length);
        assertThat(payloadOutput.toByteArray()).containsExactly(expectedPayload);
        assertThat(codec.serialize(data)).containsExactly(expectedPayload);

        var registry = TypeSerializerRegistry.builder().register(data.indexType(), codec).build();
        for (boolean checksum : new boolean[] {true, false}) {
            var serializer = new IndexSerializer(registry, checksum);
            var expected = ByteBuffer.allocate(16 + expectedPayload.length + (checksum ? 4 : 0));
            expected.putInt(0x41455448).putShort((short) 1).putShort((short) data.indexType().getStableId())
                    .putInt(0).putInt(expectedPayload.length).put(expectedPayload);
            if (checksum) {
                var crc = new CRC32();
                crc.update(expected.array(), 0, expected.position());
                expected.putInt((int) crc.getValue());
            }
            var prepared = serializer.prepare(data);
            assertThat(prepared.sizeBytes()).isEqualTo(expected.capacity());
            // Prepared artifacts have repeatable immutable input and no retained cursor state.
            for (int i = 0; i < 2; i++) {
                var output = new ChunkOutput();
                prepared.writeTo(output);
                assertThat(output.toByteArray()).containsExactly(expected.array());
            }
            assertThat(serializer.serialize(data)).containsExactly(expected.array());
            assertThat(serializer.deserialize(expected.array())).isPresent();
        }
    }

    private static final class ChunkOutput extends ByteArrayOutputStream {
        @Override
        public synchronized void write(byte[] bytes, int offset, int length) {
            assertThat(length).isLessThanOrEqualTo(CHUNK_BYTES);
            super.write(bytes, offset, length);
        }
    }
}
