package org.pangrova.testing.integration.e2e.speculation;

import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.schema.MessageType;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent comparison of one published Bloom file with the rows in its original Parquet version. */
final class CommitDrivenBloomRows {
    private CommitDrivenBloomRows() {}

    static List<Long> verify(Path parquet, byte[] artifact, long publishedRowCount) throws IOException {
        var strategy = new BloomFilterStrategyProvider();
        var serde = new IndexSerializer(TypeSerializerRegistry.fromStrategies(List.of(strategy)), true);
        var filter = serde.deserialize(artifact).orElseThrow();
        var ids = new ArrayList<Long>();
        try (var reader = ParquetFileReader.open(new LocalInputFile(parquet))) {
            var full = reader.getFileMetaData().getSchema();
            var key = new MessageType(full.getName(), full.getType("user_id"));
            reader.setRequestedSchema(key);
            var columns = new ColumnIOFactory().getColumnIO(key, full);
            for (;;) {
                try (var pages = reader.readNextRowGroup()) {
                    if (pages == null) break;
                    var records = columns.getRecordReader(pages, new GroupRecordConverter(key));
                    for (long i = 0; i < pages.getRowCount(); i++) {
                        long id = records.read().getLong("user_id", 0);
                        assertThat(strategy.evaluate(filter, new EqualTo("user_id", id)))
                                .as("original Parquet user_id=%s must survive this file's Bloom", id)
                                .isEqualTo(IndexEvalResult.KEEP);
                        ids.add(id);
                    }
                }
            }
        }
        assertThat((long) ids.size()).isEqualTo(publishedRowCount);
        return List.copyOf(ids);
    }
}
