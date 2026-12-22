package org.pangrova.client.jdbc.enums;

import java.sql.Types;

/**
 * Exact integral SQL target types supported by JDBC parameter binding.
 */
public enum JdbcIntegerTarget {
    TINYINT(Byte.MIN_VALUE, Byte.MAX_VALUE),
    SMALLINT(Short.MIN_VALUE, Short.MAX_VALUE),
    INTEGER(Integer.MIN_VALUE, Integer.MAX_VALUE),
    BIGINT(Long.MIN_VALUE, Long.MAX_VALUE);

    private final long minimum;
    private final long maximum;

    JdbcIntegerTarget(long minimum, long maximum) {
        this.minimum = minimum;
        this.maximum = maximum;
    }

    /**
     * Resolves a JDBC type code to an integral binding target.
     *
     * @param type declared JDBC type code
     * @return the matching integral target, or {@code null} for any other code
     */
    public static JdbcIntegerTarget forJdbcType(int type) {
        return switch (type) {
            case Types.TINYINT -> TINYINT;
            case Types.SMALLINT -> SMALLINT;
            case Types.INTEGER -> INTEGER;
            case Types.BIGINT -> BIGINT;
            default -> null;
        };
    }

    /**
     * Tests whether an exact integer is representable in this target.
     *
     * @param value exact integer under consideration
     * @return whether the value is within the inclusive target range
     */
    public boolean contains(long value) {
        return minimum <= value && value <= maximum;
    }
}
