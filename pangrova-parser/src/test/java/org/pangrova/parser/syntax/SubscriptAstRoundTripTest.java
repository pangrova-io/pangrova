package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;

import static org.assertj.core.api.Assertions.assertThat;

/** Collection element access must survive canonical SQL formatting, including stored definitions. */
class SubscriptAstRoundTripTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();
    private final AstPrinter printer = new AstPrinter();

    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT t.items[1] AS first_item FROM measurements t",
        "SELECT settings['region'] AS region FROM configs",
        "SELECT ARRAY[ARRAY[1,2], ARRAY[3,4]][2][1]",
        "SELECT (CASE WHEN ready THEN measurements ELSE fallback END)[slot] FROM events",
        "SELECT (CAST(ARRAY[1,2] AS ARRAY(DOUBLE)))[1+1]",
        "SELECT MAP['row', ARRAY[11,22]]['row'][1+1]",
        "SELECT \"frame values\"[slot+1] AS \"next frame\" FROM scenes",
        "SELECT ARRAY[1,2][2]+3",
        "CREATE MATERIALIZED VIEW summary AS SELECT measurements[1] AS first_item FROM events",
        "CREATE DYNAMIC TABLE summary TARGET_LAG = 'PT5M' AS SELECT attrs['region'] AS region FROM events",
        "ALTER DYNAMIC TABLE summary REDEFINE AS SELECT measurements[2] AS second_item FROM events"
    })
    void collectionAccessAndCanonicalDefinitionsRoundTrip(String sql) {
        var original = parser.parse(sql);
        String printed = printer.print(original);
        var restored = parser.parse(printed);
        assertThat(restored).isEqualTo(original);
        assertThat(printer.print(restored)).isEqualTo(printed);
    }

    @Test
    void innerCtasQueryIsCanonicalizedLikeTheProductionCtasTask() {
        var create = (CreateTableAsSelectStatement) parser.parse(
                "CREATE TABLE prepared_samples AS SELECT measurements[1] AS sample FROM events");
        String printed = printer.print(create.query());
        assertThat(parser.parse(printed)).isEqualTo(create.query());
        assertThat(printer.print(parser.parse(printed))).isEqualTo(printed);
    }
}
