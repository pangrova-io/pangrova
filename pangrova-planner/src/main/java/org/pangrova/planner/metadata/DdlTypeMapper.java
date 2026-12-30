package org.pangrova.planner.metadata;

import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.parser.api.enums.FileStorageMode;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.enums.BaseType;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.types.ArrayType;
import org.pangrova.types.MapType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.Type;
import org.pangrova.types.primitive.VarcharType;

import java.util.List;
import java.util.Map;

/** Maps DDL type declarations to connector types and structural properties. */
public final class DdlTypeMapper {

    private static final Type FILE_STRUCT_TYPE = PangrovaTypeConverter.fromSqlTypeName("FILE");

    private DdlTypeMapper() {}

    static void injectStructuralProperties(
            List<CreateTableStatement.ColumnDefinition> columns,
            Map<String, String> properties) {
        for (CreateTableStatement.ColumnDefinition column : columns) {
            properties.putAll(columnStructuralProperties(column.name(), column.type()));
        }
    }

    /** Preserves exact ALTER declarations just as CREATE retains structural type parameters. */
    public static org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column typedColumn(
            String name, DataTypeSpec spec) {
        return new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(
                name, map(spec), java.util.OptionalInt.empty(), parameterizedType(spec));
    }

    /** Format-independent SQL structural attributes of exactly one declared column. */
    public static Map<String, String> columnStructuralProperties(String name, DataTypeSpec type) {
        Map<String, String> properties = new java.util.HashMap<>();
        if (type instanceof DataTypeSpec.VectorType vector) {
            properties.put("pangrova.vector.dimension." + name, String.valueOf(vector.dimension()));
        }
        if (type instanceof DataTypeSpec.ArrayType array) {
            properties.put("pangrova.array.element." + name, array.elementType().toCanonicalString());
        }
        if (type instanceof DataTypeSpec.FileType file) {
            properties.put(FileColumnDeclaration.COLUMN_PREFIX + name, "true");
            if (file.storage() == FileStorageMode.MANAGED) {
                properties.put(FileColumnDeclaration.STORAGE_PREFIX + name,
                        FileColumnStorageMode.MANAGED.name());
            }
        }
        return Map.copyOf(properties);
    }

    /** Maps a parsed DDL type to the engine logical type. */
    public static PangrovaType map(DataTypeSpec spec) {
        if (spec instanceof DataTypeSpec.PrimitiveType primitive) {
            return mapBaseType(primitive.baseType());
        }
        if (spec instanceof DataTypeSpec.DecimalType) {
            return PangrovaType.DECIMAL;
        }
        if (spec instanceof DataTypeSpec.ArrayType) {
            return PangrovaType.ARRAY;
        }
        if (spec instanceof DataTypeSpec.MapType) {
            return PangrovaType.MAP;
        }
        if (spec instanceof DataTypeSpec.StructType) {
            return PangrovaType.STRUCT;
        }
        if (spec instanceof DataTypeSpec.VectorType) {
            return PangrovaType.VECTOR;
        }
        if (spec instanceof DataTypeSpec.FileType) {
            return PangrovaType.STRUCT;
        }
        throw new IllegalArgumentException("Unknown DataTypeSpec variant: " + spec.getClass());
    }

    static Type parameterizedType(DataTypeSpec spec) {
        if (spec instanceof DataTypeSpec.PrimitiveType primitive && primitive.declaredLength().isPresent()
                && (primitive.baseType() == BaseType.VARCHAR || primitive.baseType() == BaseType.CHAR)) {
            // CHAR is the SQL VARCHAR alias, not a fixed-width padded value.
            return new VarcharType(primitive.declaredLength().getAsInt());
        }
        if (spec instanceof DataTypeSpec.StructType struct) {
            List<RowField> fields = struct.fields().stream()
                    .map(field -> new RowField(
                            field.name(), parameterizedType(field.type())))
                    .toList();
            return new RowType(fields);
        }
        if (spec instanceof DataTypeSpec.ArrayType array) {
            return new ArrayType(parameterizedType(array.elementType()));
        }
        if (spec instanceof DataTypeSpec.MapType map) {
            return new MapType(
                    parameterizedType(map.keyType()), parameterizedType(map.valueType()));
        }
        if (spec instanceof DataTypeSpec.FileType) {
            return FILE_STRUCT_TYPE;
        }
        if (spec instanceof DataTypeSpec.DecimalType decimal) {
            return new org.pangrova.types.primitive.DecimalType(
                    decimal.precision(), decimal.scale());
        }
        if (spec instanceof DataTypeSpec.VectorType vector) {
            return new org.pangrova.types.VectorType(vector.dimension(), vector.elementType());
        }
        return PangrovaTypeConverter.toType(map(spec));
    }

    private static PangrovaType mapBaseType(BaseType baseType) {
        return switch (baseType) {
            case BOOLEAN -> PangrovaType.BOOLEAN;
            case TINYINT -> PangrovaType.TINYINT;
            case SMALLINT -> PangrovaType.SMALLINT;
            case INTEGER -> PangrovaType.INTEGER;
            case BIGINT -> PangrovaType.BIGINT;
            case REAL, FLOAT -> PangrovaType.FLOAT;
            case DOUBLE -> PangrovaType.DOUBLE;
            case VARCHAR, CHAR, STRING -> PangrovaType.VARCHAR;
            case VARBINARY, BLOB -> PangrovaType.VARBINARY;
            case DATE -> PangrovaType.DATE;
            case TIME -> PangrovaType.TIME;
            case TIMESTAMP -> PangrovaType.TIMESTAMP;
            case TIMESTAMP_NS -> PangrovaType.TIMESTAMP_NS;
            case INTERVAL -> PangrovaType.BIGINT;
            case UUID -> PangrovaType.UUID;
            case VARIANT -> PangrovaType.VARIANT;
            case GEOMETRY -> PangrovaType.GEOMETRY;
            case GEOGRAPHY -> PangrovaType.GEOGRAPHY;
        };
    }
}
