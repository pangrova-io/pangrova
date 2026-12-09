package org.pangrova.connector.iceberg.read;

import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.apache.iceberg.Schema;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import java.util.List;

/**
 * Opens Iceberg Parquet files with column projection via the Iceberg SDK reader.
 * Acts as anti-corruption layer: Parquet reader internals stay within this class.
 */
public final class IcebergParquetReader {

    private IcebergParquetReader() {}

    /**
     * Opens a Parquet file and returns a closeable iterable of records
     * with only the projected columns.
     */
    public static CloseableIterable<Record> open(
            InputFile inputFile,
            Schema selectedSchema,
            List<IcebergColumnHandle> projectedColumns,
            long offset,
            long length,
            boolean positionDeletes) {
        var schema = buildProjectedSchema(selectedSchema, projectedColumns);
        if (positionDeletes) {
            var fields = new java.util.ArrayList<>(schema.columns());
            fields.add(MetadataColumns.ROW_POSITION);
            schema = new Schema(fields);
        }
        return openParquetFile(inputFile, schema, offset, length);
    }

    static Schema buildProjectedSchema(
            Schema selectedSchema,
            List<IcebergColumnHandle> projectedColumns) {
        List<Types.NestedField> fields = projectedColumns.stream()
                .map(col -> {
                    var field = selectedSchema.findField(col.fieldId());
                    if (field == null) {
                        throw new IllegalArgumentException("Selected Iceberg schema has no field ID " + col.fieldId());
                    }
                    return field;
                })
                .toList();
        return new Schema(fields);
    }

    private static CloseableIterable<Record> openParquetFile(
            InputFile inputFile,
            Schema projectedSchema,
            long offset,
            long length) {
        return Parquet.read(inputFile)
                .split(offset, length)
                .project(projectedSchema)
                .createReaderFunc(
                        fileSchema -> GenericParquetReaders.buildReader(
                                projectedSchema, fileSchema))
                .build();
    }
}
