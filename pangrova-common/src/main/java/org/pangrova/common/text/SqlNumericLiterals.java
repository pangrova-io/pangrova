package org.pangrova.common.text;

import java.math.BigDecimal;
import java.util.Objects;

/** Exact numeric tokens shared by SQL clients and connector-generated predicates. */
public final class SqlNumericLiterals {
    public static final int MAX_DECIMAL_PRECISION = 38;

    private SqlNumericLiterals() {}

    /** Renders an exact decimal without expanding a value outside the supported SQL precision. */
    public static String decimal(BigDecimal value) {
        Objects.requireNonNull(value, "value");
        if (value.getClass() != BigDecimal.class) {
            throw new IllegalArgumentException("Unsupported decimal value type");
        }
        long scale = Math.max(0L, value.scale());
        long integerDigits = value.signum() == 0 ? 0 : Math.max(0L, (long) value.precision() - value.scale());
        long precision = Math.max(1L, integerDigits + scale);
        if (precision > MAX_DECIMAL_PRECISION) {
            throw new IllegalArgumentException("Decimal value exceeds DECIMAL(38) precision or scale");
        }
        String text = value.signum() == 0 && value.scale() < 0 ? "0" : value.toPlainString();
        // Zero-scale input must use a decimal token rather than a signed BIGINT token.
        return scale == 0 ? text + "E+0" : text;
    }
}
