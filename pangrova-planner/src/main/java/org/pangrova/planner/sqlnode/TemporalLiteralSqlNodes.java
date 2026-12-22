package org.pangrova.planner.sqlnode;

import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.TimestampString;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.planner.type.CalciteTimeValues;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Locale;

/** Converts validated temporal literals without truncating their declared fractional precision. */
final class TemporalLiteralSqlNodes {
    private static final String NANO_DIGITS = "%09d";
    private static final DateTimeFormatter TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");
    private static final DateTimeFormatter INSTANT_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 6, true)
            .toFormatter(Locale.ROOT);

    private TemporalLiteralSqlNodes() {}

    static SqlNode date(LiteralValue.DateValue literal) {
        var day = literal.parsedValue();
        return SqlLiteral.createDate(new DateString(day.getYear(), day.getMonthValue(), day.getDayOfMonth()),
                SqlParserPos.ZERO);
    }

    static SqlNode time(LiteralValue.TimeValue literal) {
        var exact = CalciteTimeValues.encode(literal.parsedValue());
        return SqlLiteral.createTime(exact, literal.precision(), SqlParserPos.ZERO);
    }

    static SqlNode timestamp(LiteralValue.TimestampValue literal) {
        LocalDateTime value = literal.parsedValue();
        int precision = literal.precision();
        // Rebuilt from the validated value rather than passed through as text: the accepted spelling is
        // decided once in the AST, and the plan carries exactly the fractional digits the literal wrote.
        String text = TIMESTAMP_FORMAT.format(value);
        if (precision > 0) {
            text = text + "." + String.format(Locale.ROOT, NANO_DIGITS, value.getNano()).substring(0, precision);
        }
        return SqlLiteral.createTimestamp(new TimestampString(text), precision, SqlParserPos.ZERO);
    }

    static SqlNode timestampWithTimeZone(LiteralValue.TimestampWithTimeZoneValue literal) {
        // A zoned literal states its own offset, so the instant is folded to UTC here: the plan layer
        // carries TIMESTAMP_WITH_LOCAL_TIME_ZONE as UTC wall-clock text, never as a session-shifted value.
        LocalDateTime instant = literal.parsedValue().toInstant().atZone(ZoneOffset.UTC).toLocalDateTime();
        return SqlLiteral.createTimestamp(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
                new TimestampString(INSTANT_FORMAT.format(instant)), literal.precision(), SqlParserPos.ZERO);
    }
}
