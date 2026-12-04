package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;

import java.util.function.Consumer;

/** Exact whole-file logical rows over the existing position-delete materialization. */
public final class IcebergLogicalParquetReader {

    private IcebergLogicalParquetReader() {}

    /** The caller admits bounded data and delete file sizes before invoking this method. */
    public static void forEachWholeFile(Table table, FileScanTask task, Consumer<Record> consumer) {
        var file = task.file();
        if (task.start() != 0 || task.length() != file.fileSizeInBytes() || file.format() != FileFormat.PARQUET
                || task.deletes().stream().anyMatch(delete -> delete.content() != FileContent.POSITION_DELETES
                        || delete.format() != FileFormat.PARQUET)) {
            throw new IllegalArgumentException(
                    "Logical row proof requires complete Parquet files and position deletes");
        }
        var deleted = IcebergCompactionExecutor.collectExactPositionDeletes(table, task);
        if (deleted.size() > file.recordCount()
                || deleted.stream().anyMatch(position -> position < 0 || position >= file.recordCount())) {
            throw new IllegalStateException("Logical row proof position delete exceeds file rows");
        }
        long[] count = {0};
        long actual = IcebergCompactionExecutor.scanSurvivingRows(table, table.schema(), task, deleted::contains,
                (record, position) -> {
                    if (++count[0] > file.recordCount() - deleted.size()) {
                        throw new IllegalStateException("Logical row proof exceeded complete file row count");
                    }
                    consumer.accept(record);
                }, true);
        if (actual != file.recordCount() || count[0] != file.recordCount() - deleted.size()) {
            throw new IllegalStateException("Logical row proof differs from complete file row count");
        }
    }
}
