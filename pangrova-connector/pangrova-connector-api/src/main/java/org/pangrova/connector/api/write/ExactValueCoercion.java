package org.pangrova.connector.api.write;

import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.common.enums.PangrovaErrorCode;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.Map;

/**
 * Represents an incoming value inside a declared column domain, or refuses to.
 *
 * <p>A connector sink reaches a narrower domain than the engine or a change-data source may carry:
 * an unsigned MySQL {@code int} exceeds {@code INTEGER}, and a decimal source column carries a
 * fraction. The Java narrowing conversions that would be used instead ({@code intValue()},
 * {@code byteValue()}) discard the high bits and the fraction, so the row is written as a different
 * value than the one read. Refusing is the only outcome that keeps a stored row equal to its source,
 * and a named column is the only diagnosis an operator can act on.</p>
 */
public final class ExactValueCoercion {

    private static final double LONG_EXCLUSIVE_UPPER_BOUND = 0x1.0p63;

    private ExactValueCoercion() {
    }

    /** Preserve distinct source entries even when narrowing their keys to the target map domain. */
    public static void putUniqueMapEntry(Map<Object, Object> target, Object key, Object value, String column) {
        if (target.containsKey(key)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Distinct source MAP keys become equal in column " + column);
        }
        target.put(key, value);
    }

    /** The value as an {@code INTEGER}, refusing a fraction or a magnitude the domain cannot hold. */
    public static int toInt(Object value, String column) {
        return (int) fit(integral(value, column, "INTEGER"), column, "INTEGER", Integer.SIZE - 1);
    }

    /** The value as a {@code BIGINT}, refusing a fraction or a magnitude the domain cannot hold. */
    public static long toLong(Object value, String column) {
        return fit(integral(value, column, "BIGINT"), column, "BIGINT", Long.SIZE - 1);
    }

    /** The value as a {@code SMALLINT}, refusing a fraction or a magnitude the domain cannot hold. */
    public static short toShort(Object value, String column) {
        return (short) fit(integral(value, column, "SMALLINT"), column, "SMALLINT", Short.SIZE - 1);
    }

    /** The value as a {@code TINYINT}, refusing a fraction or a magnitude the domain cannot hold. */
    public static byte toByte(Object value, String column) {
        return (byte) fit(integral(value, column, "TINYINT"), column, "TINYINT", Byte.SIZE - 1);
    }

    /**
     * The value as a {@code REAL}, refusing only a magnitude that would become infinite.
     *
     * <p>Ordinary precision loss is inherent to a declared single-precision column and is not a
     * reason to refuse the row.</p>
     */
    public static float toFloat(Object value, String column) {
        if (!(value instanceof Number number)) {
            throw refused(column, "REAL", value);
        }
        float narrowed = number.floatValue();
        if (!Float.isFinite(narrowed) && isExactSource(number)) {
            throw refused(column, "REAL", value);
        }
        return narrowed;
    }

    /**
     * The value as a {@code DOUBLE}, refusing only a magnitude that would become infinite.
     *
     * <p>NaN and infinity are themselves representable double column values, so a source that already
     * carries one is preserved; a finite decimal whose magnitude overflows to infinity is not.</p>
     */
    public static double toDouble(Object value, String column) {
        if (!(value instanceof Number number)) {
            throw refused(column, "DOUBLE", value);
        }
        double narrowed = number.doubleValue();
        if (!Double.isFinite(narrowed) && isExactSource(number)) {
            throw refused(column, "DOUBLE", value);
        }
        return narrowed;
    }

    /**
     * Converts an already typed binary floating-point value into its exact decimal domain.
     * The shortest decimal representation of a binary float is not its mathematical value.
     * DECIMAL stores finite, fixed-scale values, so scale or precision loss is refused.
     */
    public static BigDecimal binaryToDecimal(Number value, int precision, int scale, String column) {
        String domain = "DECIMAL(" + precision + "," + scale + ")";
        if (!(value instanceof Float || value instanceof Double) || !Double.isFinite(value.doubleValue())) {
            throw refused(column, domain, value);
        }
        BigDecimal decimal;
        try {
            decimal = new BigDecimal(value.doubleValue()).setScale(scale, RoundingMode.UNNECESSARY);
        } catch (ArithmeticException lossy) {
            throw refused(column, domain, value);
        }
        if (decimal.precision() > precision) {
            throw refused(column, domain, value);
        }
        return decimal;
    }

    /**
     * Whether the source itself is finite, so a non-finite narrowing is an overflow rather than a
     * value the column already declares. Integral and decimal types have no infinite representation.
     */
    private static boolean isExactSource(Number number) {
        if (number instanceof Double value) {
            return Double.isFinite(value);
        }
        if (number instanceof Float value) {
            return Float.isFinite(value);
        }
        return true;
    }

    private static BigInteger integral(Object value, String column, String domain) {
        if (value instanceof BigInteger exact) {
            return exact;
        }
        if (value instanceof BigDecimal decimal) {
            try {
                return decimal.toBigIntegerExact();
            } catch (ArithmeticException fraction) {
                throw refused(column, domain, value);
            }
        }
        if (value instanceof Integer || value instanceof Long || value instanceof Short
                || value instanceof Byte) {
            return BigInteger.valueOf(((Number) value).longValue());
        }
        if (!(value instanceof Number number)) {
            throw refused(column, domain, value);
        }
        double asDouble = number.doubleValue();
        // Do not pass a binary floating-point integer through its shortest
        // decimal text representation: that representation may be a different integer.
        // Guard the binary bounds before casting (2^63 is outside signed BIGINT).
        if (!Double.isFinite(asDouble) || asDouble != Math.rint(asDouble)
                || asDouble < -LONG_EXCLUSIVE_UPPER_BOUND || asDouble >= LONG_EXCLUSIVE_UPPER_BOUND) {
            throw refused(column, domain, value);
        }
        return BigInteger.valueOf((long) asDouble);
    }

    private static long fit(BigInteger value, String column, String domain, int magnitudeBits) {
        if (value.bitLength() > magnitudeBits) {
            throw refused(column, domain, value);
        }
        long narrowed = value.longValue();
        BigInteger roundTrip = BigInteger.valueOf(narrowed);
        if (!value.equals(roundTrip)) {
            throw refused(column, domain, value);
        }
        return narrowed;
    }

    private static ConnectorException refused(String column, String domain, Object value) {
        return new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                "Value for column " + column + " cannot be represented as " + domain
                        + " without changing it: " + value);
    }
}
