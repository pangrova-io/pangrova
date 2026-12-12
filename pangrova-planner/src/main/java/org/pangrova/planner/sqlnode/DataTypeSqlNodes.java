package org.pangrova.planner.sqlnode;

import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.parser.api.ast.type.DataTypeSpec;

/**
 * Turns a declared SQL type into the type specification an expression consumes. CAST targets and column
 * declarations share {@link DataTypeSpec}, so a declared type meets the plan layer through this one mapping
 * instead of a second grammar that the two sites would have to keep in step by hand.
 */
final class DataTypeSqlNodes {
    private static final SqlParserPos POS = SqlParserPos.ZERO;

    /** {@code TIMESTAMP_NS} is the precision-9 spelling of TIMESTAMP. */
    private static final int NANO_PRECISION = 9;

    private DataTypeSqlNodes() {}

    /** Builds the specification for a type the parser accepted as a cast target. */
    static SqlDataTypeSpec castSpec(DataTypeSpec type) {
        if (type instanceof DataTypeSpec.ArrayType array) {
            return new SqlDataTypeSpec(new org.apache.calcite.sql.SqlCollectionTypeNameSpec(
                    castSpec(array.elementType()).getTypeNameSpec(), SqlTypeName.ARRAY, POS), POS);
        }
        if (type instanceof DataTypeSpec.DecimalType decimal) {
            return new SqlDataTypeSpec(new SqlBasicTypeNameSpec(
                    SqlTypeName.DECIMAL, decimal.precision(), decimal.scale(), POS), POS);
        }
        if (type instanceof DataTypeSpec.PrimitiveType primitive) {
            return primitiveSpec(primitive);
        }
        throw new IllegalArgumentException("Unsupported CAST type: " + type.toCanonicalString());
    }

    private static SqlDataTypeSpec primitiveSpec(DataTypeSpec.PrimitiveType primitive) {
        Integer length = primitive.declaredLength().isPresent()
                ? primitive.declaredLength().getAsInt() : null;
        return switch (primitive.baseType()) {
            case BOOLEAN -> plain(SqlTypeName.BOOLEAN);
            case TINYINT -> plain(SqlTypeName.TINYINT);
            case SMALLINT -> plain(SqlTypeName.SMALLINT);
            case INTEGER -> plain(SqlTypeName.INTEGER);
            case BIGINT -> plain(SqlTypeName.BIGINT);
            case REAL -> plain(SqlTypeName.REAL);
            case FLOAT -> plain(SqlTypeName.FLOAT);
            case DOUBLE -> plain(SqlTypeName.DOUBLE);
            case DATE -> plain(SqlTypeName.DATE);
            case TIME -> plain(SqlTypeName.TIME);
            case TIMESTAMP -> plain(SqlTypeName.TIMESTAMP);
            case TIMESTAMP_NS -> sized(SqlTypeName.TIMESTAMP, NANO_PRECISION);
            case UUID -> plain(SqlTypeName.UUID);
            // CHAR and STRING are spellings the engine normalizes onto VARCHAR (see DdlTypeMapper), so a cast
            // lowers to the same variable-length type a declared column becomes; no fixed-width padding exists.
            case CHAR -> sized(SqlTypeName.VARCHAR, length);
            case VARCHAR, STRING -> sized(SqlTypeName.VARCHAR, length);
            // VARBINARY has no declared byte width in this engine, so BLOB lowers to the same unbounded type.
            case VARBINARY, BLOB -> plain(SqlTypeName.VARBINARY);
            case INTERVAL, VARIANT, GEOMETRY, GEOGRAPHY -> throw new IllegalArgumentException(
                    "Unsupported CAST type: " + primitive.baseType());
        };
    }

    private static SqlDataTypeSpec plain(SqlTypeName type) {
        return new SqlDataTypeSpec(new SqlBasicTypeNameSpec(type, POS), POS);
    }

    private static SqlDataTypeSpec sized(SqlTypeName type, Integer precision) {
        return new SqlDataTypeSpec(precision == null
                ? new SqlBasicTypeNameSpec(type, POS)
                : new SqlBasicTypeNameSpec(type, precision, POS), POS);
    }
}
