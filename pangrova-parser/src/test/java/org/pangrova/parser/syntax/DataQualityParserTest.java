package org.pangrova.parser.syntax;

import org.pangrova.parser.api.ast.statement.DataQualityStatement;
import org.pangrova.parser.format.AstPrinter;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DataQualityParserTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void createsQuotedRuleWithOnePredicateAndOptionalSchedule() {
        var statement = (DataQualityStatement.Create) parser.parse("CREATE DATA QUALITY RULE \"quality.rule\" "
                + "ON \"catalog.dot\".db.\"order table\" CHECK (amount > 0 AND label <> 'bad''value') "
                + "SEVERITY ERROR MESSAGE 'positive rows' SCHEDULE '*/5 * * * *'");
        assertThat(statement.ruleName()).isEqualTo("quality.rule");
        assertThat(statement.tableName().parts()).containsExactly("catalog.dot", "db", "order table");
        assertThat(statement.message()).contains("positive rows");
        assertThat(statement.schedule()).contains("*/5 * * * *");
        assertThat(parser.parse(new AstPrinter().print(statement))).isEqualTo(statement);
    }

    @Test
    void allStatementsRoundTripWithoutReservingNewIdentifierWords() {
        for (String sql : List.of("CREATE DATA QUALITY RULE rule ON catalog.db.quality CHECK (amount IS NOT NULL) "
                        + "SEVERITY WARNING", "SHOW DATA QUALITY RULES ON catalog.db.quality",
                "DROP DATA QUALITY RULE \"quality.rule\" ON TABLE catalog.db.quality",
                "RUN DATA QUALITY CHECK ON catalog.db.quality")) {
            var statement = parser.parse(sql);
            assertThat(statement).isInstanceOf(DataQualityStatement.class);
            assertThat(parser.parse(new AstPrinter().print(statement))).isEqualTo(statement);
        }
        assertThat(parser.parse("SELECT quality, rule, rules, check, severity, message, schedule, run FROM db.orders"))
                .isNotNull();
    }

    @Test
    void rejectsStatementEscapesMissingSeverityAndUnknownSeverity() {
        for (String sql : List.of("CREATE DATA QUALITY RULE rule ON db.orders CHECK (id > 0); DROP TABLE db.orders",
                "DROP DATA QUALITY RULE rule", "DROP DATA QUALITY RULE rule ON db.orders; DROP TABLE db.orders",
                "CREATE DATA QUALITY RULE rule ON db.orders CHECK (id > 0)",
                "CREATE DATA QUALITY RULE rule ON db.orders CHECK (id > 0) SEVERITY SILENT")) {
            assertThatThrownBy(() -> parser.parse(sql)).isInstanceOf(RuntimeException.class);
        }
    }
}
