package org.pangrova.connector.iceberg.schema;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.ArrayType;
import org.pangrova.types.MapType;
import org.pangrova.types.RowType;
import org.pangrova.types.VectorType;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortField;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * Extracts partition spec, sort order, and table property handling from IcebergMetadata.
 * Stateless helper — all methods are static.
 */
public final class IcebergSchemaBuilder {

    private IcebergSchemaBuilder() {}

    /**
     * Builds an Iceberg {@link PartitionSpec} from the {@code partition-by}
     * table property. Uses identity transforms for each partition column.
     * Returns {@link PartitionSpec#unpartitioned()} when no partition columns
     * are specified.
     */
    public static PartitionSpec buildPartitionSpec(Schema schema, Map<String, String> properties) {
        String partitionBy = properties.get("partition-by");
        if (partitionBy == null || partitionBy.isBlank()) {
            return PartitionSpec.unpartitioned();
        }
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        for (String col : partitionBy.split(",")) {
            builder.identity(col.trim());
        }
        return builder.build();
    }

    /**
     * Builds an Iceberg {@link SortOrder} from the {@code sorted-by} table property.
     * Format: {@code "col1:asc,col2:desc"} where direction defaults to ASC if omitted.
     * Returns {@link SortOrder#unsorted()} when no sort columns are specified.
     */
    public static SortOrder buildSortOrder(Schema schema, Map<String, String> properties) {
        String sortedBy = properties.get("sorted-by");
        if (sortedBy == null || sortedBy.isBlank()) {
            return SortOrder.unsorted();
        }
        SortOrder.Builder builder = SortOrder.builderFor(schema);
        for (String entry : sortedBy.split(",")) {
            String trimmed = entry.trim();
            String columnName;
            boolean ascending;
            if (trimmed.contains(":")) {
                String[] parts = trimmed.split(":", 2);
                columnName = parts[0].trim();
                ascending = !"desc".equalsIgnoreCase(parts[1].trim());
            } else {
                columnName = trimmed;
                ascending = true;
            }
            if (ascending) {
                builder.asc(columnName, NullOrder.NULLS_LAST);
            } else {
                builder.desc(columnName, NullOrder.NULLS_LAST);
            }
        }
        return builder.build();
    }

    /**
     * Extracts Iceberg-native table properties from DDL properties map,
     * filtering out Pangrova-specific keys (partition-by, primary-key, sorted-by, sort-method).
     */
    public static Map<String, String> extractIcebergTableProperties(Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            return Map.of();
        }
        Map<String, String> icebergProps = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            if ("partition-by".equals(key) || "primary-key".equals(key)
                    || "sorted-by".equals(key) || "sort-method".equals(key)) {
                continue;
            }
            icebergProps.put(key, entry.getValue());
        }
        return icebergProps;
    }

    /**
     * Builds an Iceberg {@link Schema} from typed column metadata, mapping each
     * Pangrova column type (including complex types) to its Iceberg counterpart.
     */
    public static Schema buildIcebergSchema(
            List<ConnectorTableMetadata.Column> columns, Map<String, String> properties) {
        FileColumnDeclaration.resolveColumns(columns, properties);
        Set<String> identifierNames = declaredIdentifierNames(columns, properties);
        List<Types.NestedField> fields = new ArrayList<>();
        Set<Integer> identifierIds = new LinkedHashSet<>();
        int highestTopLevelId = 0;
        for (int i = 0; i < columns.size(); i++) {
            highestTopLevelId = Math.max(highestTopLevelId, columns.get(i).fieldId().orElse(i + 1));
        }
        var nested = new AtomicInteger(highestTopLevelId);
        IntSupplier nextNestedId = () -> nested.updateAndGet(Math::incrementExact);
        for (int i = 0; i < columns.size(); i++) {
            ConnectorTableMetadata.Column col = columns.get(i);
            int fieldId = col.fieldId().orElse(i + 1);
            boolean identifier = identifierNames.contains(col.name());
            if (identifier) identifierIds.add(fieldId);
            Type icebergType = resolveColumnType(col, properties, nextNestedId);
            fields.add(declaredField(col, fieldId, icebergType, identifier));
        }
        return identifierIds.isEmpty() ? new Schema(fields) : new Schema(fields, identifierIds);
    }

    private static Set<String> declaredIdentifierNames(
            List<ConnectorTableMetadata.Column> columns, Map<String, String> properties) {
        String declared = properties.get("primary-key");
        if (declared == null || declared.isBlank()) return Set.of();
        Set<String> names = new LinkedHashSet<>();
        for (String entry : declared.split(",", -1)) {
            String name = entry.trim();
            if (name.isEmpty() || !names.add(name)) {
                throw new IllegalArgumentException("Invalid primary-key declaration: " + declared);
            }
            if (columns.stream().noneMatch(column -> column.name().equals(name))) {
                throw new IllegalArgumentException("Primary-key column is not declared: " + name);
            }
        }
        return Set.copyOf(names);
    }

    private static Types.NestedField declaredField(ConnectorTableMetadata.Column column, int fieldId,
            Type type, boolean required) {
        if (required) {
            if (column.writeDefault().isPresent()) {
                throw new IllegalArgumentException(
                        "Primary-key column cannot declare a default: " + column.name());
            }
            return Types.NestedField.required(fieldId, column.name(), type);
        }
        var field = Types.NestedField.optional(column.name()).withId(fieldId).ofType(type);
        column.writeDefault().ifPresent(value -> {
            var literal = IcebergDefaultLiterals.convert(ColumnValue.toRaw(value), type);
            field.withInitialDefault(literal).withWriteDefault(literal);
        });
        return field.build();
    }

    /**
     * The same exact declared-type conversion for an ordinary ADD COLUMN.
     * The Iceberg UpdateSchema operation allocates the actual immutable field IDs.
     *
     * @param column the new column declaration
     * @param properties the column's structural declaration
     * @return the SDK type
     */
    public static Type declaredColumnType(ConnectorTableMetadata.Column column, Map<String, String> properties) {
        var nested = new AtomicInteger();
        return resolveColumnType(column, properties, () -> nested.updateAndGet(Math::incrementExact));
    }

    private static Type resolveColumnType(ConnectorTableMetadata.Column col,
            Map<String, String> properties, IntSupplier nextNestedId) {
        if (col.type() == PangrovaType.VECTOR) {
            return IcebergTypeMapper.toIcebergVectorType(requireDeclaredVector(col, properties),
                    nextNestedId.getAsInt());
        }
        Type parameterized = resolveParameterizedType(col, nextNestedId);
        if (parameterized != null) return parameterized;
        if (col.type() == PangrovaType.ARRAY) {
            String elementName = properties.getOrDefault(
                    IcebergTypeMapper.ARRAY_ELEMENT_KEY_PREFIX + col.name(), "VARCHAR");
            Type elementType = IcebergTypeMapper.toIcebergType(PangrovaType.fromSqlTypeName(elementName));
            return Types.ListType.ofOptional(nextNestedId.getAsInt(), elementType);
        }
        return IcebergTypeMapper.toIcebergType(col.type());
    }

    /** Preserves the declared vector dimension alongside the exact SDK coordinate type. */
    public static Map<String, String> declaredTableProperties(
            List<ConnectorTableMetadata.Column> columns, Map<String, String> properties) {
        Map<String, String> declared = new LinkedHashMap<>(properties);
        for (ConnectorTableMetadata.Column column : columns) {
            if (column.type() == PangrovaType.VECTOR) {
                VectorType vector = requireDeclaredVector(column, properties);
                declared.put(IcebergTypeMapper.vectorDimensionKey(column.name()), Integer.toString(vector.dimension()));
            }
        }
        return Map.copyOf(declared);
    }

    private static VectorType requireDeclaredVector(ConnectorTableMetadata.Column column,
                                                      Map<String, String> properties) {
        if (!(column.parameterizedType() instanceof VectorType vector)) {
            throw new IllegalArgumentException("VECTOR requires its concrete storage declaration: " + column.name());
        }
        String dimension = properties.get(IcebergTypeMapper.vectorDimensionKey(column.name()));
        if (dimension != null && !Integer.toString(vector.dimension()).equals(dimension)) {
            throw new IllegalArgumentException("Vector dimension property disagrees with column " + column.name());
        }
        return vector;
    }

    private static Type resolveParameterizedType(ConnectorTableMetadata.Column col, IntSupplier nextNestedId) {
        var type = col.parameterizedType();
        if ((col.type() == PangrovaType.STRUCT && type instanceof RowType)
                || (col.type() == PangrovaType.MAP && type instanceof MapType)
                || (col.type() == PangrovaType.ARRAY && type instanceof ArrayType)
                || (col.type() == PangrovaType.DECIMAL && type instanceof DecimalType)) {
            return IcebergTypeMapper.toIcebergTypeFromParameterizedType(type, nextNestedId);
        }
        return null;
    }

    /**
     * Applies the given sort order to the table via a {@code replaceSortOrder}
     * commit; a no-op when the sort order is unsorted.
     */
    public static void applySortOrder(Table table, Schema schema, SortOrder sortOrder) {
        if (sortOrder.isUnsorted()) {
            return;
        }
        var replaceSortOrder = table.replaceSortOrder();
        for (SortField field : sortOrder.fields()) {
            String colName = schema.findColumnName(field.sourceId());
            if (colName == null) {
                continue;
            }
            if (field.direction() == SortDirection.ASC) {
                replaceSortOrder.asc(colName, field.nullOrder());
            } else {
                replaceSortOrder.desc(colName, field.nullOrder());
            }
        }
        replaceSortOrder.commit();
    }
}
