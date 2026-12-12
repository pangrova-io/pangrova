package org.pangrova.planner.substrait;

import io.substrait.expression.Expression;
import io.substrait.type.Type;

import java.util.Objects;

/**
 * Uses the official TIME literal visitor while supplying its exact logical type.
 *
 * <p>Substrait Java core 0.95.0's PrecisionTimeLiteral.getType() incorrectly
 * returns PrecisionTimestamp. Its concrete generated implementation is final.
 * The public literal contract permits this immutable implementation; the
 * official proto visitor still owns serialization of precision_time.
 * Remove this correction when the pinned SDK's type accessor is fixed.</p>
 */
final class CanonicalPrecisionTimeLiteral extends Expression.PrecisionTimeLiteral {
    private final boolean nullable;
    private final long value;
    private final int precision;

    CanonicalPrecisionTimeLiteral(boolean nullable, long value, int precision) {
        this.nullable = nullable;
        this.value = value;
        this.precision = precision;
    }

    @Override public boolean nullable() { return nullable; }
    @Override public long value() { return value; }
    @Override public int precision() { return precision; }

    @Override
    public Type getType() {
        return Type.withNullability(nullable).precisionTime(precision);
    }

    @Override
    public CanonicalPrecisionTimeLiteral withNullable(boolean newNullable) {
        return nullable == newNullable ? this : new CanonicalPrecisionTimeLiteral(newNullable, value, precision);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof CanonicalPrecisionTimeLiteral time
                && nullable == time.nullable && value == time.value && precision == time.precision;
    }

    @Override
    public int hashCode() {
        return Objects.hash(nullable, value, precision);
    }

    @Override
    public String toString() {
        return "PrecisionTimeLiteral{nullable=" + nullable + ", value=" + value + ", precision=" + precision + "}";
    }
}
