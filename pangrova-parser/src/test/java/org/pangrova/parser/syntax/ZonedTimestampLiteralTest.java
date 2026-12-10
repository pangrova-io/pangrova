package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The published {@code TIMESTAMP WITH TIME ZONE} literal is validated while the AST is built, so a
 * malformed or over-precise instant never reaches the planner as an unusable value.
 */
class ZonedTimestampLiteralTest {

    @ParameterizedTest
    @CsvSource({
            "'2024-01-15 10:30:00+08:00', '2024-01-15T02:30:00Z', 0",
            "'2024-01-15 10:30:00.123456+05:30', '2024-01-15T05:00:00.123456Z', 6",
            "'2024-01-15T10:30:00+08:00', '2024-01-15T02:30:00Z', 0",
            "'2024-01-15 10:30:00Z', '2024-01-15T10:30:00Z', 0",
            "'2024-02-29 00:00:00-05:00', '2024-02-29T05:00:00Z', 0"})
    void foldsTheDeclaredOffsetIntoAnExactInstant(String text, String instant, int precision) {
        var literal = (LiteralValue.TimestampWithTimeZoneValue) Literal.ofTimestampWithTimeZone(text).value();
        assertThat(literal.parsedValue().toInstant()).isEqualTo(Instant.parse(instant));
        assertThat(literal.precision()).isEqualTo(precision);
        assertThat(literal.value()).isEqualTo(text);
    }

    @ParameterizedTest
    @ValueSource(strings = {"2024-01-15 10:30:00", "2024-01-15T10:30:00", "2024-01-15 10:30",
            "2024-01-15 10:30:00.1234567+08:00", "2024-01-15 10:30:00+0800", "2024-13-01 10:30:00Z",
            "2024-02-30 10:30:00Z", "2024-01-1510:30:00Z", "not a timestamp"})
    void rejectsTextWithoutAnOffsetOrBeyondMicrosecondPrecision(String text) {
        assertThatThrownBy(() -> Literal.ofTimestampWithTimeZone(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TIMESTAMP WITH TIME ZONE");
    }

    @Test
    void printerKeepsTheOriginalSpelling() {
        var parser = new AntlrSqlParser();
        String sql = "SELECT TIMESTAMP WITH TIME ZONE '2024-01-15 10:30:00.123456+05:30' AS ts_tz";
        assertThat(new org.pangrova.parser.format.AstPrinter().print(parser.parse(sql)))
                .contains("TIMESTAMP WITH TIME ZONE '2024-01-15 10:30:00.123456+05:30'");
    }
}
