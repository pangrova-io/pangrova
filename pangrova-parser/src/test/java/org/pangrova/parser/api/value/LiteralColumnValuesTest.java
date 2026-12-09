package org.pangrova.parser.api.value;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.types.value.ColumnValue;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** The neutral value API preserves every currently supported parsed SQL literal. */
class LiteralColumnValuesTest {
    @Test
    void typedScalarProjectionSurvivesSqlRoundTrip() {
        var parser = new AntlrSqlParser();
        String sql = "SELECT 42, 12.3400, '', TRUE, NULL, DATE '1969-12-31', "
                + "TIME '23:59:59.123456', TIMESTAMP '2026-12-09 04:05:06.123456789', "
                + "X'00010203', UUID '123e4567-e89b-12d3-a456-426614174000'";
        Query query = (Query) parser.parse(sql);
        List<ColumnValue> expected = List.of(
                ColumnValue.of(42L),
                ColumnValue.of(new BigDecimal("12.3400")),
                ColumnValue.of(""),
                ColumnValue.of(true),
                new ColumnValue.NullValue(),
                ColumnValue.of(LocalDate.of(1969, 12, 31)),
                ColumnValue.of(LocalTime.of(23, 59, 59, 123_456_000)),
                ColumnValue.of(LocalDateTime.of(2026, 12, 9, 4, 5, 6, 123_456_789)),
                ColumnValue.of(new byte[]{0, 1, 2, 3}),
                ColumnValue.of(UUID.fromString("123e4567-e89b-12d3-a456-426614174000")));
        assertThat(values(query)).containsExactlyElementsOf(expected);
        Query roundTrip = (Query) parser.parse(new AstPrinter().print(query));
        assertThat(values(roundTrip)).containsExactlyElementsOf(expected);
    }

    private static List<ColumnValue> values(Query query) {
        return query.selectItems().stream()
                .map(item -> LiteralColumnValues.convert((Literal) ((ExpressionItem) item).expression()))
                .toList();
    }
}
