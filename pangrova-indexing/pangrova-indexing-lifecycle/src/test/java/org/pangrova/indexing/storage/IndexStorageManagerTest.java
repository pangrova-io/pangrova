package org.pangrova.indexing.storage;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.strategies.hash.provider.HashStrategyProvider;
import org.pangrova.indexing.strategies.hash.serializer.HashSerializer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class IndexStorageManagerTest {
    @TempDir Path directory;

    @Test
    void actualHashArtifactRoundTripsThroughBorrowedIcebergFileIo() throws Exception {
        var strategy = new HashStrategyProvider();
        var serializer = new IndexSerializer(TypeSerializerRegistry.builder()
                .register(IndexType.HASH, new HashSerializer()).build());
        var storage = new IndexStorageManager();
        byte[] expected = serializer.serialize(strategy.build(
                List.<List<Comparable<?>>>of(List.of(17L), List.of(23L)).iterator(), Map.of()));
        Path artifacts = Files.createDirectory(directory.resolve("index"));
        String path = artifacts.resolve("index.bin").toString();
        Files.createDirectory(artifacts.resolve("nested"));

        var configuration = new Configuration();
        var io = new HadoopFileIO(configuration);
        var connector = new IcebergConnector("index",
                new HadoopCatalog(configuration, directory.resolve("warehouse").toString()), io, Set.of());
        try {
            var support = connector.getMetadata(null).getIndexSupport().orElseThrow();
            try (var writer = support.getFileSystemAccessor().orElseThrow()) {
                storage.writeIndex(writer, path, expected);
            }
            try (var reader = support.getFileSystemAccessor().orElseThrow()) {
                assertThat(reader.exists(path)).isTrue();
                assertThat(reader.fileSize(path)).isEqualTo(expected.length);
                assertThat(reader.listFiles(artifacts.toString())).singleElement()
                        .asString().endsWith("/index.bin");
                var read = storage.readIndexResult(reader, path);
                assertThat(read.isPresent()).isTrue();
                assertThat(read.bytes()).containsExactly(expected);
                var data = serializer.deserialize(read.bytes()).orElseThrow();
                assertThat(strategy.evaluate(data, new EqualTo("id", 17L))).isEqualTo(IndexEvalResult.KEEP);
                assertThat(strategy.evaluate(data, new EqualTo("id", 19L))).isEqualTo(IndexEvalResult.SKIP);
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
}
