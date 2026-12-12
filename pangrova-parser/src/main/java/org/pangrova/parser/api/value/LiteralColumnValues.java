package org.pangrova.parser.api.value;

import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;

import org.pangrova.types.value.ColumnValue;

import java.util.Map;

/** Converts parsed scalar literals to neutral typed values for CREATE, ALTER and DML. */
public final class LiteralColumnValues {
    private LiteralColumnValues() {}

    private static final Map<Class<? extends LiteralValue>, java.util.function.Function<LiteralValue, ColumnValue>>
            LITERAL_DISPATCH = Map.of(
            LiteralValue.DateValue.class, v -> new ColumnValue.DateValue(((LiteralValue.DateValue) v).parsedValue()),
            LiteralValue.TimeValue.class, v -> new ColumnValue.TimeValue(((LiteralValue.TimeValue) v).parsedValue()),
            LiteralValue.TimestampValue.class, v -> new ColumnValue.TimestampValue(
                    ((LiteralValue.TimestampValue) v).parsedValue()),
            LiteralValue.IntegerValue.class, v -> new ColumnValue.LongValue(((LiteralValue.IntegerValue) v).value()),
            LiteralValue.DecimalValue.class, v -> new ColumnValue.DecimalValue(
                    ((LiteralValue.DecimalValue) v).value()),
            LiteralValue.StringValue.class, v -> new ColumnValue.StringValue(((LiteralValue.StringValue) v).value()),
            LiteralValue.UuidValue.class, v -> new ColumnValue.UuidValue(((LiteralValue.UuidValue) v).value()),
            LiteralValue.BooleanValue.class, v -> new ColumnValue.BooleanValue(((LiteralValue.BooleanValue) v).value()),
            LiteralValue.NullValue.class, v -> new ColumnValue.NullValue(),
            LiteralValue.BinaryHexValue.class, v -> new ColumnValue.BytesValue(
                    ((LiteralValue.BinaryHexValue) v).bytes())
    );

    public static ColumnValue convert(Literal lit) {
        var handler = LITERAL_DISPATCH.get(lit.value().getClass());
        if (handler != null) return handler.apply(lit.value());
        throw new IllegalArgumentException("Unknown literal type: " + lit.value().getClass());
    }

}
