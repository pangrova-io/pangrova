package org.pangrova.connector.iceberg.write;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.write.ExactValueCoercion;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;

/** Exact numeric domain shared by the ordinary Iceberg sink, CDC and materialization output. */
final class IcebergFixedPointDecimal {
    private static final int MAX_ICEBERG_PRECISION = 38;

    private IcebergFixedPointDecimal() {}

    /**
     * Exactly represent a value in the declared Iceberg fixed-point domain.
     * Invalid scale or magnitude must fail before the row reaches a writer
     * rather than surfacing after earlier rows have already produced files.
     */
    static BigDecimal require(Object value, int precision, int scale, String column) {
        if (precision < 1 || precision > MAX_ICEBERG_PRECISION || scale < 0 || scale > precision) {
            throw new IllegalArgumentException("Invalid Iceberg decimal type");
        }
        if (value instanceof Float || value instanceof Double) {
            return ExactValueCoercion.binaryToDecimal((Number) value, precision, scale, column);
        }
        BigDecimal decimal;
        if (value instanceof BigDecimal typed) {
            decimal = typed;
        } else if (value instanceof BigInteger integer) {
            decimal = new BigDecimal(integer);
        } else if (value instanceof Byte || value instanceof Short
                || value instanceof Integer || value instanceof Long) {
            decimal = BigDecimal.valueOf(((Number) value).longValue());
        } else {
            throw refused(precision, scale, column);
        }
        if (decimal.signum() == 0) {
            return BigDecimal.ZERO.setScale(scale);
        }
        // Reject impossible magnitudes before rescaling a very large negative
        // source scale. Only exact decimal representations can reach the SDK.
        long integerDigits = (long) decimal.precision() - decimal.scale();
        if (integerDigits > (long) precision - scale) {
            throw refused(precision, scale, column);
        }
        if (decimal.scale() > scale && decimal.stripTrailingZeros().scale() > scale) {
            throw refused(precision, scale, column);
        }
        try {
            var exact = decimal.setScale(scale, RoundingMode.UNNECESSARY);
            if (exact.precision() > precision) {
                throw refused(precision, scale, column);
            }
            return exact;
        } catch (ArithmeticException lossy) {
            throw refused(precision, scale, column);
        }
    }

    private static ConnectorException refused(int precision, int scale, String column) {
        return new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                "Column " + column + " value cannot be represented exactly as DECIMAL("
                        + precision + "," + scale + ")");
    }
}
