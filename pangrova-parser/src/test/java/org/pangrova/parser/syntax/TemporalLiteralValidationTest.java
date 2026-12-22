package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.exception.ParseException;
import org.pangrova.parser.api.value.LiteralColumnValues;
import org.pangrova.types.value.ColumnValue;

import java.time.LocalDate;
import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DATE and TIMESTAMP literal text is validated once, while the AST is built, and every consumer then works
 * from the parsed value. Before that, malformed text survived the AST and failed inside the planner as an
 * unlocated runtime exception whose type depended on which consumer touched it first.
 */
class TemporalLiteralValidationTest {

    @ParameterizedTest
    @ValueSource(strings = {"2024-01-15", "2024-02-29", "0001-01-01", "9999-12-31"})
    void acceptsCanonicalDates(String text) {
        var literal = (LiteralValue.DateValue) Literal.ofDate(text).value();
        assertThat(literal.parsedValue()).isEqualTo(LocalDate.parse(text));
        assertThat(literal.value()).isEqualTo(text);
    }

    @ParameterizedTest
    @ValueSource(strings = {"2024-01", "2024-1-5", "2024-13-01", "2024-02-30", "2024-01-01 extra",
            "not a date", "", "2024/01/15"})
    void rejectsDateTextThatIsNotACalendarDay(String text) {
        assertThatThrownBy(() -> Literal.ofDate(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid DATE literal");
    }

    @ParameterizedTest
    @ValueSource(strings = {"2024-01-15 10:30:00", "2024-02-29 23:59:59.1", "2024-01-15 10:30:00.123456",
            "2024-01-15 10:30:45.123456789"})
    void keepsTheFractionalPrecisionTheTimestampWrites(String text) {
        var literal = (LiteralValue.TimestampValue) Literal.ofTimestamp(text).value();
        assertThat(literal.parsedValue()).isEqualTo(LocalDateTime.parse(text.replace(' ', 'T')));
        int point = text.indexOf('.');
        assertThat(literal.precision()).isEqualTo(point < 0 ? 0 : text.length() - point - 1);
    }

    @Test
    void acceptsTheIsoSeparatorButKeepsTheWrittenSpelling() {
        var literal = (LiteralValue.TimestampValue) Literal.ofTimestamp("2024-01-15T10:30:00.123").value();
        assertThat(literal.parsedValue()).isEqualTo(LocalDateTime.of(2024, 1, 15, 10, 30, 0, 123_000_000));
        assertThat(literal.precision()).isEqualTo(3);
        assertThat(literal.value()).isEqualTo("2024-01-15T10:30:00.123");
    }

    @ParameterizedTest
    @ValueSource(strings = {"2024-01-15 10:30:00.1234567890", "2024-01-15 10:30", "2024-13-01 10:30:00",
            "2024-01-15", "2024-01-15T25:00:00", "not a timestamp"})
    void rejectsTimestampTextOutsideItsDomain(String text) {
        assertThatThrownBy(() -> Literal.ofTimestamp(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid TIMESTAMP literal");
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT DATE '2024-01'", "SELECT DATE '2024-02-30'", "SELECT TIMESTAMP '2024-01-15 10:30'",
            "SELECT TIMESTAMP '2024-01-15 10:30:00.1234567890'"})
    void malformedTextFailsAsAPositionedParseError(String sql) {
        assertThatThrownBy(() -> new AntlrSqlParser().parse(sql))
                .isInstanceOf(ParseException.class);
    }

    @Test
    void typedColumnValuesUseTheSameParsedValue() {
        assertThat(LiteralColumnValues.convert(Literal.ofDate("2024-02-29")))
                .isEqualTo(new ColumnValue.DateValue(LocalDate.of(2024, 2, 29)));
        assertThat(LiteralColumnValues.convert(Literal.ofTimestamp("2024-01-15 10:30:45.123456789")))
                .isEqualTo(new ColumnValue.TimestampValue(LocalDateTime.of(2024, 1, 15, 10, 30, 45, 123_456_789)));
    }
}
