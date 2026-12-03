package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor.CompactionSummary;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergCompactionStatisticsTest {
    @Test
    void accountsForReplacedAndInheritedDataFiles() {
        var unchanged = data("retained", 500);
        var statistics = new IcebergCompactionStatistics();
        statistics.original(data("first", 200));
        statistics.original(unchanged);
        statistics.original(data("second", 300));
        statistics.candidate(data("combined", 450));
        statistics.candidate(unchanged);
        assertThat(statistics.summary()).isEqualTo(new CompactionSummary(2, 1, 500, 50, 0));
    }

    @Test
    void countsRemovedPositionDeleteFilesWithoutIncludingTheirBytesInDataRewrite() {
        var statistics = new IcebergCompactionStatistics();
        statistics.original(data("original", 200));
        statistics.original(positionDelete("positions", 60));
        statistics.candidate(data("replacement", 240));
        assertThat(statistics.summary()).isEqualTo(new CompactionSummary(1, 1, 200, -40, 1));
    }

    @Test
    void accountsForADataFileWithNoSurvivingRows() {
        var statistics = new IcebergCompactionStatistics();
        statistics.original(data("original", 200));
        statistics.original(positionDelete("positions", 60));
        assertThat(statistics.summary()).isEqualTo(new CompactionSummary(1, 0, 200, 200, 1));
    }

    private static DataFile data(String name, long bytes) {
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("s3://bucket/data/" + name + ".parquet")
                .withFormat(FileFormat.PARQUET).withRecordCount(10).withFileSizeInBytes(bytes).build();
    }

    private static DeleteFile positionDelete(String name, long bytes) {
        return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned()).ofPositionDeletes()
                .withPath("s3://bucket/data/" + name + ".parquet").withFormat(FileFormat.PARQUET)
                .withRecordCount(10).withFileSizeInBytes(bytes).build();
    }
}
