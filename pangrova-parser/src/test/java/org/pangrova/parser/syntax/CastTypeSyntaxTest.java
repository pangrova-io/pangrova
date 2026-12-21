package org.pangrova.parser.syntax;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.format.AstPrinter;

import static org.assertj.core.api.Assertions.assertThat;

class CastTypeSyntaxTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @ParameterizedTest
    @CsvSource({
            "DOUBLE PRECISION, DOUBLE",
            "DOUBLE, DOUBLE",
            "double precision, DOUBLE",
            "ARRAY(DOUBLE PRECISION), ARRAY(DOUBLE)",
            "ARRAY(ARRAY(DOUBLE PRECISION)), ARRAY(ARRAY(DOUBLE))",
            "'DECIMAL(7,2)', 'DECIMAL(7, 2)'",
            "'DECIMAL(7)', 'DECIMAL(7, 0)'",
            "VARCHAR(3), VARCHAR(3)",
            "'ARRAY(DECIMAL(7,2))', 'ARRAY(DECIMAL(7, 2))'",
            "TIMESTAMP_NS, TIMESTAMP_NS",
            "BLOB, BLOB",
            "'ARRAY(VARCHAR(4))', 'ARRAY(VARCHAR(4))'"})
    void supportedCastTargetsRetainTheirCanonicalTypeAndRoundTrip(String source, String canonical) {
        String sql = "SELECT CAST(value AS " + source + ") FROM measurements";
        var query = (Query) parser.parse(sql);
        var cast = (CastExpression) ((ExpressionItem) query.selectItems().get(0)).expression();
        assertThat(cast.targetType().toCanonicalString()).isEqualTo(canonical);
        assertThat(query).isEqualTo(parser.parse(new AstPrinter().print(query)));
        assertThat(query).isEqualTo(parser.parse("SELECT CAST(value AS " + canonical + ") FROM measurements"));
    }
}
