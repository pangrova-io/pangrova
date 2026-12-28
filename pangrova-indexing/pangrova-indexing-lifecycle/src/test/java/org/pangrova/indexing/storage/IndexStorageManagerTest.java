package org.pangrova.indexing.storage;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.indexing.api.data.hash.HashIndexData;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.strategies.hash.provider.HashStrategyProvider;
import org.pangrova.indexing.strategies.hash.serializer.HashSerializer;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.LongStream;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;

class IndexStorageManagerTest {
    @TempDir Path directory;


    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void preparedEnvelopePreservesWireBytesAndWritesBoundedChunks(boolean checksum) throws Exception {
        var codec = new HashSerializer();
        var serializer = new IndexSerializer(TypeSerializerRegistry.builder()
                .register(IndexType.HASH, codec).build(), checksum);
        var rows = LongStream.range(0, 6_000).mapToObj(value -> List.<Comparable<?>>of(value)).iterator();
        var data = (HashIndexData) new HashStrategyProvider().build(rows, Map.of());
        byte[] payload = codec.serialize(data);
        assertThat(payload.length).isGreaterThan(64 * 1024);

        // Independently assemble the existing V1 wire layout.
        var expected = ByteBuffer.allocate(16 + payload.length + (checksum ? 4 : 0));
        expected.putInt(0x41455448).putShort((short) 1).putShort((short) IndexType.HASH.getStableId())
                .putInt(0).putInt(payload.length).put(payload);
        if (checksum) {
            var crc = new CRC32();
            crc.update(expected.array(), 0, expected.position());
            expected.putInt((int) crc.getValue());
        }

        var prepared = serializer.prepare(data);
        var output = new ByteArrayOutputStream() {
            @Override
            public synchronized void write(byte[] bytes, int offset, int length) {
                assertThat(length).isLessThanOrEqualTo(64 * 1024);
                super.write(bytes, offset, length);
            }
        };
        prepared.writeTo(output);
        assertThat(prepared.sizeBytes()).isEqualTo(expected.capacity());
        assertThat(output.toByteArray()).containsExactly(expected.array());
        assertThat(serializer.serialize(data)).containsExactly(expected.array());
        assertThat(serializer.deserialize(output.toByteArray())).isPresent();
    }

    @Test
    void actualHashArtifactRoundTripsThroughBorrowedIcebergFileIo() throws Exception {
        var strategy = new HashStrategyProvider();
        var serializer = new IndexSerializer(TypeSerializerRegistry.builder()
                .register(IndexType.HASH, new HashSerializer()).build(), true);
        var storage = new IndexStorageManager();
        var data = strategy.build(
                List.<List<Comparable<?>>>of(List.of(17L), List.of(23L)).iterator(), Map.of());
        byte[] expected = serializer.serialize(data);
        var prepared = serializer.prepare(data);
        Path artifacts = Files.createDirectory(directory.resolve("index"));
        String path = artifacts.resolve("index.bin").toString();
        Files.createDirectory(artifacts.resolve("nested"));

        var configuration = new Configuration();
        var io = new HadoopFileIO(configuration);
        var connector = new IcebergConnector("index",
                new HadoopCatalog(configuration, directory.resolve("warehouse").toString()), io, Set.of());
        try {
            var scoped = new IndexStorageSession();
            var support = connector.getMetadata(scoped).getScopedIndexSupport(scoped).orElseThrow();
            try (var writer = support.getFileSystemAccessor().orElseThrow()) {
                var receipt = storage.writeIndex(writer, path, prepared);
                assertThat(receipt.sizeBytes()).isEqualTo(expected.length);
                assertThat(receipt.checksum()).isEqualTo(Sha256Digests.sha256Hex(expected));
            }
            try (var reader = support.getFileSystemAccessor().orElseThrow()) {
                assertThat(reader.exists(path)).isTrue();
                assertThat(reader.fileSize(path)).isEqualTo(expected.length);
                assertThat(reader.listFiles(artifacts.toString())).singleElement()
                        .asString().endsWith("/index.bin");
                var read = storage.readIndexResult(reader, path);
                assertThat(read.isPresent()).isTrue();
                assertThat(read.bytes()).containsExactly(expected);
                var exactBudget = new IndexStorageManager(expected.length);
                assertThat(exactBudget.readIndexResult(reader, path).bytes()).containsExactly(expected);
                assertThat(new IndexStorageManager(expected.length - 1).readIndexResult(reader, path).isError())
                        .isTrue();
                var restored = serializer.deserialize(read.bytes()).orElseThrow();
                assertThat(strategy.evaluate(restored, new EqualTo("id", 17L))).isEqualTo(IndexEvalResult.KEEP);
                assertThat(strategy.evaluate(restored, new EqualTo("id", 19L))).isEqualTo(IndexEvalResult.SKIP);
                assertThat(storage.readIndexResult(reader, artifacts.resolve("absent.bin").toString()).isMissing())
                        .isTrue();
            }
            try (var input = io.newInputFile(path).newStream()) {
                assertThat(input.readAllBytes()).containsExactly(expected);
            }
        } finally {
            connector.shutdown();
        }
    }

    private static final class IndexStorageSession implements ConnectorSession {
        @Override
        public String getUser() {
            return "index-test";
        }

        @Override
        public Optional<String> getCatalog() {
            return Optional.of("index");
        }

        @Override
        public Optional<String> getSchema() {
            return Optional.of("db");
        }

        @Override
        public Map<String, String> getProperties() {
            return Map.of("tenant_id", "test-tenant", "timezone", "UTC", "locale", "en");
        }

        @Override
        public Optional<ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    }
}
