package org.pangrova.planner.sqlnode;

import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.planner.type.PlannerTypeSystem;

import java.math.BigDecimal;

/** Converts exact Decimal AST literals without inventing an extra integral digit. */
final class DecimalLiteralSqlNodes {

    private DecimalLiteralSqlNodes() {}

    static SqlNumericLiteral exact(BigDecimal value) {
        int maximum = PlannerTypeSystem.INSTANCE.getMaxPrecision(SqlTypeName.DECIMAL);
        long scale = Math.max(0L, value.scale());
        long integerDigits = value.signum() == 0 ? 0 : Math.max(0L, (long) value.precision() - value.scale());
        long precision = Math.max(1L, integerDigits + scale);
        // Validate representability before expanding a negative BigDecimal scale
        // or allocating the canonical plain lexeme.
        if (precision > maximum) {
            throw new IllegalArgumentException("DECIMAL literal precision exceeds " + maximum + ": " + precision);
        }
        String text = value.signum() == 0 && value.scale() < 0 ? "0" : value.toPlainString();
        // Calcite counts the characters of an exact numeric lexeme. Preserve
        // all previously admitted inferred types, but at full fractional
        // scale, the optional leading zero is not a 39th precision digit.
        if (scale == maximum) {
            text = value.signum() < 0 ? "-" + text.substring(2) : text.substring(1);
        }
        return SqlLiteral.createExactNumeric(text, SqlParserPos.ZERO);
    }
}
