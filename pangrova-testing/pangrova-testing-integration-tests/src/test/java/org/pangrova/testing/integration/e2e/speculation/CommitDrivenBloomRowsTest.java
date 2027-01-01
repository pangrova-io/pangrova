package org.pangrova.testing.integration.e2e.speculation;

import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CommitDrivenBloomRowsTest {
    @Test
    void comparesEverySourceRowToItsOwnPublishedBloom(@TempDir Path directory) throws Exception {
        var path = directory.resolve("original.parquet");
        var schema = MessageTypeParser.parseMessageType("message docs { required int64 user_id; required binary name (STRING); }");
        var factory = new SimpleGroupFactory(schema);
        try (var output = ExampleParquetWriter.builder(new LocalOutputFile(path)).withType(schema).build()) {
            output.write(factory.newGroup().append("user_id", 1L).append("name", "Alice"));
            output.write(factory.newGroup().append("user_id", 2L).append("name", "Bob"));
        }
        var bloom = new BloomFilterStrategyProvider();
        var codec = new IndexSerializer(TypeSerializerRegistry.fromStrategies(List.of(bloom)), true);
        var both = List.<List<Comparable<?>>>of(List.of(1L), List.of(2L));
        var complete = codec.serialize(bloom.build(both.iterator(), Map.of()));
        var wrong = codec.serialize(bloom.build(List.<List<Comparable<?>>>of(List.of(11L)).iterator(), Map.of()));
        assertThat(CommitDrivenBloomRows.verify(path, complete, 2)).containsExactly(1L, 2L);
        assertThatThrownBy(() -> CommitDrivenBloomRows.verify(path, complete, 1)).isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> CommitDrivenBloomRows.verify(path, wrong, 2))
                .isInstanceOf(AssertionError.class).hasMessageContaining("original Parquet user_id");
    }
}
