package org.pangrova.connector.lance;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.types.RowType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.security.MessageDigest;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Format-owned media declaration in the existing durable table properties. The
 * initial private producer is restricted to one whole-object logical Blob field.
 * Ordinary ROW columns never imply the official Lance extension or policy.
 */
final class LanceManagedBlobDeclaration {
    static final String MANAGED = "lance.blob.managed";
    static final String COLUMN_PREFIX = "lance.blob.column.";

    private static final long MIB = 1024L * 1024;
    private static final String EXTENSION = "ARROW:extension:name";
    private static final String BLOB_V2 = "lance.blob.v2";

    private LanceManagedBlobDeclaration() {}

    /** SQL admission is capped by the remaining sealed parent budget and the Native batch limit. */
    static org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits sqlLimits(long acceptedRows) {
        long remaining = org.pangrova.protocol.catalog.LanceBlobAppendParent.MAX_ROWS - acceptedRows;
        if (remaining <= 0) throw new IllegalArgumentException("Managed Blob table reached its row budget");
        return new org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits(
                remaining, 8 * MIB, 16 * MIB, 16);
    }

    /** Only a separately qualified original typed owner may use a bounded delta, never a larger batch. */
    static org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits extentSqlLimits(long acceptedRows) {
        long remaining = Math.min(org.pangrova.protocol.catalog.LanceBlobAppendParent.MAX_ROWS,
                (1L << 32) - acceptedRows);
        if (acceptedRows <= 0 || remaining <= 0) {
            throw new IllegalArgumentException("Managed Blob extent reached its original total row budget");
        }
        return new org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits(
                remaining, 8 * MIB, 16 * MIB, 16);
    }

    static boolean declared(Map<String, String> properties) {
        return properties.keySet().stream().anyMatch(key -> key.startsWith("lance.blob."));
    }

    /** Declarations are explicit per column; iteration order is always the immutable schema order. */
    static List<String> columns(Map<String, String> properties, List<LanceColumn> columns) {
        if (!"true".equals(properties.get(MANAGED))) {
            throw new IllegalArgumentException("Managed Blob requires explicit managed storage");
        }
        var pending = new HashSet<String>();
        for (var entry : properties.entrySet()) {
            var key = entry.getKey();
            if (!key.startsWith("lance.blob.") || key.equals(MANAGED)) continue;
            if (!key.startsWith(COLUMN_PREFIX) || key.length() == COLUMN_PREFIX.length()
                    || !"true".equals(entry.getValue())) {
                throw new IllegalArgumentException("Invalid managed Blob column declaration");
            }
            pending.add(key.substring(COLUMN_PREFIX.length()));
        }
        var declared = columns.stream().filter(column -> pending.contains(column.name())).toList();
        var names = declared.stream().map(LanceColumn::name).toList();
        if (names.isEmpty() || names.size() != pending.size() || !new HashSet<>(names).equals(pending)) {
            throw new IllegalArgumentException("Managed Blob requires distinct, present columns");
        }
        declared.forEach(LanceManagedBlobDeclaration::requireColumn);
        return names;
    }

    /** The original writer and its sealed publication receipt still qualify exactly one media field. */
    static List<String> qualifiedWriteColumns(Map<String, String> properties, List<LanceColumn> columns) {
        var names = columns(properties, columns);
        if (names.size() != 1) {
            throw new UnsupportedOperationException("Managed Blob publication requires one qualified media field");
        }
        return names;
    }

    private static void requireColumn(LanceColumn selected) {
        if (!(selected.metadata().parameterizedType() instanceof RowType row)
                || row.fields().size() != 2 || !"data".equals(row.fields().get(0).name())
                || !"uri".equals(row.fields().get(1).name())
                || PangrovaTypeConverter.toPangrovaType(row.fields().get(0).type()) != PangrovaType.VARBINARY
                || PangrovaTypeConverter.toPangrovaType(row.fields().get(1).type()) != PangrovaType.VARCHAR) {
            throw new IllegalArgumentException("Managed Blob requires ROW(data VARBINARY, uri VARCHAR)");
        }
    }

    /** Canonical original input accompanies its exact connector allocation, not a caller-selected field. */
    static void requireInput(LanceTableHandle table, NativeWriteAllocation output,
            NativeOriginalArrowInputAllocation input) {
        var allocation = input.output();
        if (table.version() != output.readVersion() || !allocation.datasetUri().equals(output.datasetUri())
                || allocation.operation() != output.operation() || allocation.readVersion() != output.readVersion()
                || !allocation.writeId().equals(output.writeId())
                || !allocation.generation().equals(output.generation())
                || !allocation.stagingPrefix().equals(output.stagingPrefix())
                || !allocation.writeColumnNames().equals(output.writeColumnNames())
                || !MessageDigest.isEqual(allocation.schemaFenceSha256(), output.schemaFenceSha256())) {
            throw new IllegalArgumentException("Managed Blob original input belongs to another connector allocation");
        }
        requireLogicalSchema(table, input.logicalSchemaIpc(), output.writeColumnNames());
    }

    static void requireLogicalSchema(LanceTableHandle table, byte[] arrowSchemaIpc, List<String> writeColumnNames) {
        var selected = qualifiedWriteColumns(table.properties(), table.columns()).get(0);
        var schema = OriginalArrowInputAllocationCodec.openSchema(arrowSchemaIpc);
        if (!"true".equals(schema.getCustomMetadata().get(MANAGED))
                || !schema.getFields().stream().map(Field::getName).toList().equals(writeColumnNames)) {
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

    /** Freeze only the explicit Native official SDK Blob input and target manifest observation.
     * A normal Native SQL ROW fingerprint is not the target physical fence. */
    static NativeOriginalArrowInputAllocation allocate(LanceOutputHandle output,
            NativeDatasetInputSchema observed, long rows, long objectBytes, long totalBytes, int objects) {
        if (!MessageDigest.isEqual(output.table().schemaFence(), observed.physicalSchemaSha256())) {
            throw new IllegalArgumentException("Managed Blob target schema differs from its durable table fence");
        }
        var logical = OriginalArrowInputAllocationCodec.openSchema(observed.arrowSchemaIpc());
        var allocated = OriginalArrowInputAllocationCodec.freeze(
                output.allocation(), logical, rows, objectBytes, totalBytes, objects);
        requireInput(output.table(), output.allocation(), allocated);
        return allocated;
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
