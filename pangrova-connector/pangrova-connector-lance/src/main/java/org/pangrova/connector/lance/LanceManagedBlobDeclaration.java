package org.pangrova.connector.lance;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.write.OriginalArrowInputAllocationCodec;
import org.pangrova.types.RowType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Format-owned media declaration in the existing durable table properties. The
 * initial private producer is restricted to one whole-object logical Blob field.
 * Ordinary ROW columns never imply the official Lance extension or policy.
 */
final class LanceManagedBlobDeclaration {
    static final String MANAGED = "lance.blob.managed";
    static final String COLUMN = "lance.blob.column";

    private static final String EXTENSION = "ARROW:extension:name";
    private static final String BLOB_V2 = "lance.blob.v2";

    private LanceManagedBlobDeclaration() {}

    static boolean declared(Map<String, String> properties) {
        return properties.keySet().stream().anyMatch(key -> key.startsWith("lance.blob."));
    }

    static String column(LanceTableHandle table) {
        var options = table.properties();
        if (!"true".equals(options.get(MANAGED)) || options.keySet().stream()
                .anyMatch(key -> key.startsWith("lance.blob.") && !Set.of(MANAGED, COLUMN).contains(key))) {
            throw new IllegalArgumentException("Private managed Blob requires its exact table storage declaration");
        }
        var name = options.get(COLUMN);
        var selected = table.columns().stream().filter(field -> field.name().equals(name)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Managed Blob declaration requires its exact column"));
        if (!(selected.metadata().parameterizedType() instanceof RowType row)
                || row.fields().size() != 2 || !"data".equals(row.fields().get(0).name())
                || !"uri".equals(row.fields().get(1).name())
                || PangrovaTypeConverter.toPangrovaType(row.fields().get(0).type()) != PangrovaType.VARBINARY
                || PangrovaTypeConverter.toPangrovaType(row.fields().get(1).type()) != PangrovaType.VARCHAR) {
            throw new IllegalArgumentException("Managed Blob requires ROW(data VARBINARY, uri VARCHAR)");
        }
        return name;
    }

    /** Canonical original input accompanies the exact v0 connector allocation, not a caller-selected field. */
    static void requireInput(LanceTableHandle table, NativeWriteAllocation output,
            NativeOriginalArrowInputAllocation input) {
        var allocation = input.output();
        if (table.version() != 0 || !allocation.datasetUri().equals(output.datasetUri())
                || allocation.operation() != output.operation() || allocation.readVersion() != output.readVersion()
                || !allocation.writeId().equals(output.writeId())
                || !allocation.generation().equals(output.generation())
                || !allocation.stagingPrefix().equals(output.stagingPrefix())
                || !allocation.writeColumnNames().equals(output.writeColumnNames())
                || !MessageDigest.isEqual(allocation.schemaFenceSha256(), output.schemaFenceSha256())) {
            throw new IllegalArgumentException("Managed Blob original input belongs to another connector allocation");
        }
        var selected = column(table);
        var schema = OriginalArrowInputAllocationCodec.openSchema(input.logicalSchemaIpc());
        if (!"true".equals(schema.getCustomMetadata().get(MANAGED))
                || !schema.getFields().stream().map(Field::getName).toList().equals(output.writeColumnNames())) {
            throw new IllegalArgumentException("Managed Blob original input differs from the declared table shape");
        }
        for (var field : schema.getFields()) {
            if (field.getName().equals(selected)) {
                if (!logicalBlob(field).equals(field)) {
                    throw new IllegalArgumentException("Managed Blob original logical field was not frozen");
                }
            } else if (BLOB_V2.equals(field.getMetadata().get(EXTENSION))) {
                throw new IllegalArgumentException("Managed Blob original input has an undeclared logical media field");
            }
        }
    }

    /**
     * Use the existing Native schema observation for every ordinary column.
     * Only the declared whole-object Blob field receives the official metadata
     * and LargeBinary representation at this format-owned boundary.
     */
    static NativeOriginalArrowInputAllocation allocate(LanceOutputHandle output,
            NativeDatasetInputSchema observed, long rows, long objectBytes, long totalBytes, int objects) {
        if (!MessageDigest.isEqual(output.table().schemaFence(), observed.physicalSchemaSha256())) {
            throw new IllegalArgumentException("Managed Blob Native input differs from its durable table fence");
        }
        var selected = column(output.table());
        var physical = OriginalArrowInputAllocationCodec.openSchema(observed.arrowSchemaIpc());
        if (!physical.getFields().stream().map(Field::getName).toList()
                .equals(output.allocation().writeColumnNames())) {
            throw new IllegalArgumentException("Managed Blob column order differs from its durable table");
        }
        var columns = physical.getFields().stream().map(field ->
                field.getName().equals(selected) ? logicalBlob(field) : field).toList();
        var metadata = new LinkedHashMap<>(physical.getCustomMetadata());
        putMetadata(metadata, MANAGED, "true");
        return OriginalArrowInputAllocationCodec.freeze(output.allocation(), new Schema(columns, metadata),
                rows, objectBytes, totalBytes, objects);
    }

    private static Field logicalBlob(Field field) {
        if (!(field.getType() instanceof ArrowType.Struct) || field.getDictionary() != null
                || field.getChildren().size() != 2) {
            throw new IllegalArgumentException("Native managed Blob field does not have its declared layout");
        }
        var data = field.getChildren().get(0);
        var uri = field.getChildren().get(1);
        if (!"data".equals(data.getName()) || !"uri".equals(uri.getName())
                || !(data.getType() instanceof ArrowType.Binary || data.getType() instanceof ArrowType.LargeBinary)
                || !(uri.getType() instanceof ArrowType.Utf8) || data.getDictionary() != null
                || uri.getDictionary() != null || !data.isNullable() || !uri.isNullable()) {
            throw new IllegalArgumentException("Native managed Blob children differ from the official logical layout");
        }
        var logicalData = new Field(data.getName(),
                new FieldType(true, new ArrowType.LargeBinary(), null, data.getMetadata()), List.of());
        var metadata = new LinkedHashMap<>(field.getMetadata());
        putMetadata(metadata, EXTENSION, BLOB_V2);
        return new Field(field.getName(), new FieldType(field.isNullable(), field.getType(), null, metadata),
                List.of(logicalData, uri));
    }

    private static void putMetadata(Map<String, String> metadata, String key, String value) {
        var original = metadata.putIfAbsent(key, value);
        if (original != null && !original.equals(value)) {
            throw new IllegalArgumentException("Native managed Blob has conflicting format metadata");
        }
    }
}
