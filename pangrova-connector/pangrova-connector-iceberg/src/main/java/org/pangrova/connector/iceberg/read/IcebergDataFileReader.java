package org.pangrova.connector.iceberg.read;

import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.apache.iceberg.Schema;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.data.orc.GenericOrcReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.orc.ORC;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.apache.iceberg.types.Types;
import java.util.List;

/**
 * Opens selected Iceberg data files through the official SDK's format-specific readers.
 * Both readers consume one shared immutable field-ID projection and physical interval.
 */
public final class IcebergDataFileReader {

    private IcebergDataFileReader() {}

    /**
     * Opens a supported file interval with the selected schema and optional SDK row positions.
     */
    public static CloseableIterable<Record> open(
            InputFile inputFile,
            FileFormat format,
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
        return openProjected(inputFile, format, schema, offset, length);
    }

    /** Supported official JVM physical readers; does not advertise a serving or maintenance capability. */
    public static boolean supports(FileFormat format) {
        return format == FileFormat.PARQUET || format == FileFormat.ORC;
    }

    /** Opens the caller's already selected field-ID schema and exact physical interval. */
    public static CloseableIterable<Record> openProjected(InputFile inputFile, FileFormat format,
            Schema schema, long offset, long length) {
        return switch (format) {
            case PARQUET -> openParquetFile(inputFile, schema, offset, length);
            case ORC -> openOrcFile(inputFile, schema, offset, length);
            default -> throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Iceberg JVM data reader is not qualified for format " + format);
        };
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

    private static CloseableIterable<Record> openOrcFile(
            InputFile inputFile,
            Schema projectedSchema,
            long offset,
            long length) {
        return ORC.read(inputFile)
                .split(offset, length)
                .project(projectedSchema)
                .createReaderFunc(fileSchema -> GenericOrcReader.buildReader(projectedSchema, fileSchema))
                .build();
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
