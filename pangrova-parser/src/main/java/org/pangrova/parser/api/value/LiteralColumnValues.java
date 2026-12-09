package org.pangrova.parser.api.value;

import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;

import org.pangrova.types.value.ColumnValue;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Map;

/** Converts parsed scalar literals to neutral typed values for CREATE, ALTER and DML. */
public final class LiteralColumnValues {
    private LiteralColumnValues() {}

    /** Timestamp formatter that accepts both 'T' and space separators. */
    private static final DateTimeFormatter TIMESTAMP_FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd")
            .optionalStart().appendLiteral('T').optionalEnd()
            .optionalStart().appendLiteral(' ').optionalEnd()
            .appendPattern("HH:mm:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
            .toFormatter();

    private static final Map<Class<? extends LiteralValue>, java.util.function.Function<LiteralValue, ColumnValue>>
            LITERAL_DISPATCH = Map.of(
            LiteralValue.DateValue.class,
                    v -> new ColumnValue.DateValue(LocalDate.parse(((LiteralValue.DateValue) v).value())),
            LiteralValue.TimeValue.class, v -> new ColumnValue.TimeValue(((LiteralValue.TimeValue) v).parsedValue()),
            LiteralValue.TimestampValue.class, v -> new ColumnValue.TimestampValue(
                    LocalDateTime.parse(((LiteralValue.TimestampValue) v).value(), TIMESTAMP_FORMATTER)),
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
