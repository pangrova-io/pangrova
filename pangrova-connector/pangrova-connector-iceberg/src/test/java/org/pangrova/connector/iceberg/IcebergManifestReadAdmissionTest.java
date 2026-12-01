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
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;

import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The actual selected manifest spec controls statistics and inventory admission. */
class IcebergManifestReadAdmissionTest {
    @TempDir
    Path directory;

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "fixed_value", Types.FixedType.ofLength(3)),
            Types.NestedField.required(2, "score", Types.IntegerType.get()));

    @Test
    void historicalSupportedMembersRemainReadableButSelectedFixedManifestCannotGrantCoverage() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), directory.toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var supported = appendWithExternalSdk(table, "ordinary", 12);
            var historical = table.currentSnapshot();
            String historicalId = Long.toString(historical.snapshotId());
            var metadata = new IcebergSnapshotAwareMetadata(catalog, "db", "items");
            assertThat(metadata.listFilesAtSnapshot(historicalId)).containsExactly(fact(supported));
            assertThat(IcebergStatisticsCollector.collectColumnStatistics(historical, table).get("score").min())
                    .isEqualTo(12);

            // A current FIXED spec with no selected manifest must not reject
            // an ordinary historical member or a FIXED data column.
            table.updateSpec().addField("fixed_value").commit();
            assertThat(metadata.currentSnapshotFiles().orElseThrow().files()).containsExactly(fact(supported));
            assertThat(IcebergStatisticsCollector.collectColumnStatistics(historical, table).get("score").max())
                    .isEqualTo(12);

            // Simulate a legitimate existing table written outside Pangrova by
            // the official SDK; Pangrova write admission already rejects this.
            appendWithExternalSdk(table, "fixed-partition", 30);
            var affected = table.currentSnapshot();
            String affectedId = Long.toString(affected.snapshotId());
            assertThat(metadata.listFilesAtSnapshot(historicalId)).containsExactly(fact(supported));
            assertThatThrownBy(() -> metadata.listFilesAtSnapshot(affectedId))
                    .isInstanceOf(ConnectorException.class)
                    .hasMessageContaining("FIXED partition manifest");
            assertThatThrownBy(() -> metadata.observeAdvance(historicalId, affectedId))
                    .isInstanceOf(ConnectorException.class)
                    .hasMessageContaining("FIXED partition manifest");
            assertThat(IcebergStatisticsCollector.collectColumnStatistics(affected, table).get("score"))
                    .isEqualTo(TableStatistics.ColumnStatistics.UNKNOWN);
            assertThat(IcebergStatisticsCollector.collectColumnStatistics(historical, table).get("score").min())
                    .isEqualTo(12);
        }
    }

    private static DataFile appendWithExternalSdk(Table table, String name, int score) throws Exception {
        var row = GenericRecord.create(SCHEMA);
        row.setField("fixed_value", new byte[] {(byte) -128, 0, 1});
        row.setField("score", score);
        var partition = new PartitionKey(table.spec(), SCHEMA);
        partition.partition(new InternalRecordWrapper(SCHEMA.asStruct()).wrap(row));
        var writer = Parquet.<Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/" + name + ".parquet"))
                .schema(SCHEMA).createWriterFunc(GenericParquetWriter::create).withSpec(table.spec())
                .withPartition(partition).build();
        try (writer) {
            writer.write(row);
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
