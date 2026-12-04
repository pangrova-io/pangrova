package org.pangrova.connector.iceberg.read;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.deletes.PositionDeleteIndex;

/** File-scoped SDK bitmap shared by ordinary row reads, rewrites and file statistics. */
public final class IcebergPositionDeletes {
    private IcebergPositionDeletes() {}

    /** Reads position deletes for this file only, including its byte range in a shared Puffin object. */
    public static PositionDeleteIndex load(Table table, FileScanTask task) {
        if (task.deletes().isEmpty()) {
            return PositionDeleteIndex.empty();
        }
        return new BaseDeleteLoader(table.io()::newInputFile)
                .loadPositionDeletes(task.deletes(), task.file().location());
    }
}
