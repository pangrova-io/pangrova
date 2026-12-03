package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Real historical manifest reads must use every retained partition spec, not the current spec alone. */
class IcebergManifestSpecEvolutionTest {
    @TempDir
    Path directory;

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "region", Types.StringType.get()),
            Types.NestedField.optional(2, "score", Types.LongType.get()));

    @Test
    void exactHistoricalStatisticsAndIndexInventoriesSurviveSpecEvolution() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), directory.toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var first = append(table, "old", "north", Arrays.asList(5L, null, -3L));
            var historical = table.currentSnapshot();
            table.updateSpec().addField("region").commit();
            var second = append(table, "new", "south", List.of(20L, 2L));
            var current = table.currentSnapshot();

            assertThat(table.specs()).containsKeys(first.specId(), second.specId());
            assertThat(first.specId()).isNotEqualTo(second.specId());
            var oldStats = IcebergStatisticsCollector.collectColumnStatistics(historical, table).get("score");
            assertThat(oldStats.min()).isEqualTo(-3L);
            assertThat(oldStats.max()).isEqualTo(5L);
            assertThat(oldStats.nullCount()).isEqualTo(1L);
            var currentStats = IcebergStatisticsCollector.collectColumnStatistics(current, table).get("score");
            assertThat(currentStats.min()).isEqualTo(-3L);
            assertThat(currentStats.max()).isEqualTo(20L);
            assertThat(currentStats.nullCount()).isEqualTo(1L);

            String oldId = Long.toString(historical.snapshotId());
            String currentId = Long.toString(current.snapshotId());
            var metadata = new IcebergSnapshotAwareMetadata(catalog, "db", "items");
            var oldFile = fact(first);
            var newFile = fact(second);
            assertThat(metadata.listFilesAtSnapshot(oldId)).containsExactly(oldFile);
            assertThat(metadata.listFilesAtSnapshot(currentId)).containsExactlyInAnyOrder(oldFile, newFile);
            assertThat(IcebergSnapshotAwareMetadata.selectedFiles(table, currentId, List.of(oldFile)))
                    .containsOnlyKeys(oldFile.path()).containsEntry(oldFile.path(), oldFile);
            var advance = metadata.observeAdvance(oldId, currentId);
            assertThat(advance.relation()).isEqualTo(SnapshotRelation.LEFT_ANCESTOR);
            assertThat(advance.targetFiles()).containsExactlyInAnyOrder(oldFile, newFile);
            assertThat(advance.delta().added()).containsExactly(newFile);
            assertThat(advance.delta().removed()).isEmpty();
        }
    }

    private static DataFile append(Table table, String name, String region, List<Long> scores) throws Exception {
        var partition = new PartitionKey(table.spec(), SCHEMA);
        var row = GenericRecord.create(SCHEMA);
        row.setField("region", region);
        partition.partition(row);
        var writer = Parquet.<Record>writeData(table.io().newOutputFile(table.location() + "/data/" + name + ".parquet"))
                .schema(SCHEMA).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            for (Long score : scores) {
                var value = GenericRecord.create(SCHEMA);
                value.setField("region", region);
                value.setField("score", score);
                writer.write(value);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        table.refresh();
        return file;
    }

    private static SnapshotDataFile fact(DataFile file) {
        return new SnapshotDataFile(file.location(), file.recordCount(), file.fileSizeInBytes(), "parquet");
    }
}
