package org.pangrova.connector.iceberg.fs;

import org.apache.iceberg.Schema;
import org.apache.iceberg.io.FileIO;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotDataFile;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Reads only the physical files of one validated Iceberg source snapshot. */
public final class IcebergSnapshotColumnValueReader implements ColumnValueReader {

    private final FileIO fileIO;
    private final Schema schema;
    private final Map<String, SnapshotDataFile> files;

    public IcebergSnapshotColumnValueReader(FileIO fileIO, Schema schema, Map<String, SnapshotDataFile> files) {
        this.fileIO = Objects.requireNonNull(fileIO, "fileIO");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.files = Map.copyOf(files);
    }

    @Override
    public Iterator<List<Comparable<?>>> readColumns(String dataFilePath, List<String> columnNames)
            throws IOException {
        var file = files.get(dataFilePath);
        if (file == null || !"parquet".equals(file.format())) {
            throw new IOException("File is not a selected Iceberg Parquet source: " + dataFilePath);
        }
        return IcebergColumnProjection.read(fileIO, schema, dataFilePath, columnNames);
    }

    @Override
    public void close() {
        // The selected SDK table owns its FileIO.
    }
}
