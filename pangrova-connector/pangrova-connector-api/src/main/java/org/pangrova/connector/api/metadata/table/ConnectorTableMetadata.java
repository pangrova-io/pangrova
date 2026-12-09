package org.pangrova.connector.api.metadata.table;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Immutable metadata describing a connector table, including its name,
 * column definitions, and optional properties.
 *
 * @param table        the schema-qualified table name
 * @param columns      the ordered list of column names
 * @param typedColumns the ordered list of typed column descriptors (empty if unavailable)
 * @param properties   additional table properties
 * @param identity     the format-level identity this connector publishes, or empty when it
 *                     cannot prove one; callers must never substitute an invented identity
 */
@Experimental
public record ConnectorTableMetadata(
        SchemaTableName table,
        List<String> columns,
        List<Column> typedColumns,
        Map<String, String> properties,
        Optional<TableIdentity> identity) {

    /**
     * Creates table metadata with validation.
     *
     * @param table        the schema-qualified table name
     * @param columns      the ordered list of column names
     * @param typedColumns the ordered list of typed column descriptors
     * @param properties   additional table properties
     * @param identity     the connector-published format identity, or empty when unprovable
     * @throws NullPointerException if any argument is null
     */
    public ConnectorTableMetadata {
        checkNotNull(table, "table must not be null");
        columns = List.copyOf(checkNotNull(columns, "columns must not be null"));
        typedColumns = List.copyOf(checkNotNull(typedColumns, "typedColumns must not be null"));
        properties = Map.copyOf(checkNotNull(properties, "properties must not be null"));
        identity = checkNotNull(identity, "identity must not be null");
    }

    /** Creates a declaration for a connector that publishes no format identity. */
    public ConnectorTableMetadata(SchemaTableName table, List<String> columns,
            List<Column> typedColumns, Map<String, String> properties) {
        this(table, columns, typedColumns, properties, Optional.empty());
    }

    /** Resolves the semantic FILE markers of the supplied exact declaration; no media/retention claim. */
    public List<FileColumnDeclaration> fileColumns() {
        return FileColumnDeclaration.resolve(this);
    }

    /** Backward-compatible constructor without typed columns. */
    public ConnectorTableMetadata(SchemaTableName table, List<String> columns, Map<String, String> properties) {
        this(table, columns, List.of(), properties);
    }

    /**
     * Typed column descriptor carrying name, PangrovaType, and optional
     * source field ID for schema evolution (e.g. Iceberg field IDs).
     *
     * @param name              column name
     * @param type              Pangrova canonical type
     * @param fieldId           source-specific field identifier (empty if not applicable)
     * @param parameterizedType full parameterized type with element/key/value info (nullable)
     * @param writeDefault      format-declared scalar literal for omitted writes (not a historical read default)
     */
    public record Column(String name, PangrovaType type, OptionalInt fieldId,
                         org.pangrova.types.Type parameterizedType,
                         Optional<ColumnValue> writeDefault) {

        public Column {
            checkNotNull(name, "name must not be null");
            checkNotNull(type, "type must not be null");
            checkNotNull(fieldId, "fieldId must not be null");
            checkNotNull(writeDefault, "writeDefault must not be null");
        }

        /** Declares a typed column without a non-null write default. */
        public Column(String name, PangrovaType type, OptionalInt fieldId,
                org.pangrova.types.Type parameterizedType) {
            this(name, type, fieldId, parameterizedType, Optional.empty());
        }

        /** Convenience constructor without field ID or parameterized type. */
        public Column(String name, PangrovaType type) {
            this(name, type, OptionalInt.empty(), null);
        }

        /** Convenience constructor with field ID but no parameterized type. */
        public Column(String name, PangrovaType type, OptionalInt fieldId) {
            this(name, type, fieldId, null);
        }
    }
}
