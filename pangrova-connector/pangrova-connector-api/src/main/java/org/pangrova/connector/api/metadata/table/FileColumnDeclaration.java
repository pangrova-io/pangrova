package org.pangrova.connector.api.metadata.table;

import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.types.TypeSignature;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Semantic FILE declaration over the canonical named row type, independent of the storage provider and format. */
@Experimental
public record FileColumnDeclaration(String columnName, FileColumnStorageMode storage) {
    public static final String COLUMN_PREFIX = "pangrova.file.column.";
    public static final String STORAGE_PREFIX = "pangrova.file.storage.";
    private static final TypeSignature FILE_SIGNATURE =
            PangrovaTypeConverter.fromSqlTypeName("FILE").getTypeSignature();


    public FileColumnDeclaration {
        if (columnName == null || columnName.isBlank()) throw new IllegalArgumentException("FILE column name required");
        Objects.requireNonNull(storage);
    }

    /** Formats that retain exact signatures directly need not decode unrelated column types to validate a marker. */
    public record ColumnShape(String name, PangrovaType logicalType, TypeSignature signature) {
        public ColumnShape {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("FILE declaration column name required");
            }
            Objects.requireNonNull(logicalType);
        }

        static ColumnShape from(ConnectorTableMetadata.Column column) {
            return new ColumnShape(column.name(), column.type(), column.parameterizedType() == null
                    ? null : column.parameterizedType().getTypeSignature());
        }
    }

    /** Interprets the supplied declaration, not the availability of any historical metadata or managed bytes. */
    public static List<FileColumnDeclaration> resolve(ConnectorTableMetadata metadata) {
        return resolveColumns(metadata.typedColumns(), metadata.properties());
    }

    public static List<FileColumnDeclaration> resolveColumns(List<ConnectorTableMetadata.Column> columns,
            Map<String, String> properties) {
        return resolveShapes(columns.stream().map(ColumnShape::from).toList(), properties);
    }

    /** A same-shaped STRUCT without the semantic marker is never inferred to be FILE. */
    public static List<FileColumnDeclaration> resolveShapes(List<ColumnShape> columns, Map<String, String> properties) {
        var byName = indexedColumns(columns);
        for (var property : properties.entrySet()) {
            String key = property.getKey();
            if (key.startsWith(COLUMN_PREFIX)) {
                String name = key.substring(COLUMN_PREFIX.length());
                if (!"true".equalsIgnoreCase(property.getValue())) throw invalid(name);
                requireFile(byName, name);
            } else if (key.startsWith(STORAGE_PREFIX)) {
                String name = key.substring(STORAGE_PREFIX.length());
                if (!"true".equalsIgnoreCase(properties.get(COLUMN_PREFIX + name))) throw invalid(name);
                explicitStorage(name, property.getValue());
                requireFile(byName, name);
            }
        }
        return columns.stream().filter(column -> properties.containsKey(COLUMN_PREFIX + column.name()))
                .map(column -> new FileColumnDeclaration(column.name(), storage(column.name(), properties)))
                .toList();
    }

    /**
     * Indexes already proven declarations against the exact selected schema, not against another
     * property lookup. A connector cannot project FILE semantics onto a missing or incompatible column.
     */
    public static Map<String, FileColumnStorageMode> selectedStorage(List<ConnectorTableMetadata.Column> columns,
            List<FileColumnDeclaration> declarations) {
        var byName = indexedColumns(columns.stream().map(ColumnShape::from).toList());
        var storage = new HashMap<String, FileColumnStorageMode>();
        for (var declaration : declarations) {
            requireFile(byName, declaration.columnName());
            if (storage.putIfAbsent(declaration.columnName(), declaration.storage()) != null) {
                throw new IllegalArgumentException("Duplicate FILE declaration in selected metadata");
            }
        }
        return Map.copyOf(storage);
    }

    private static Map<String, ColumnShape> indexedColumns(List<ColumnShape> columns) {
        var byName = new HashMap<String, ColumnShape>();
        for (var column : columns) {
            if (byName.putIfAbsent(column.name(), column) != null) {
                throw new IllegalArgumentException("Duplicate column names in FILE declaration");
            }
        }
        return byName;
    }

    private static FileColumnStorageMode storage(String name, Map<String, String> properties) {
        // Original SQL FILE and FILE EXTERNAL store only the marker.
        if (!properties.containsKey(STORAGE_PREFIX + name)) return FileColumnStorageMode.EXTERNAL;
        return explicitStorage(name, properties.get(STORAGE_PREFIX + name));
    }

    private static FileColumnStorageMode explicitStorage(String name, String value) {
        if ("EXTERNAL".equalsIgnoreCase(value)) return FileColumnStorageMode.EXTERNAL;
        if ("MANAGED".equalsIgnoreCase(value)) return FileColumnStorageMode.MANAGED;
        throw invalid(name);
    }

    private static void requireFile(Map<String, ColumnShape> columns, String name) {
        var column = columns.get(name);
        if (column == null || column.logicalType() != PangrovaType.STRUCT
                || !FILE_SIGNATURE.equals(column.signature())) throw invalid(name);
    }

    private static IllegalArgumentException invalid(String name) {
        return new IllegalArgumentException("FILE property requires a canonical FILE declaration for column " + name);
    }
}
