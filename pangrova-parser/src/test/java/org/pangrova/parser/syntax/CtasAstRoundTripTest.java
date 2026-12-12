package org.pangrova.parser.syntax;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;
import org.pangrova.parser.format.AstPrinter;

import static org.assertj.core.api.Assertions.assertThat;

/** CTAS uses the existing generic query formatter without losing any declaration fields. */
class CtasAstRoundTripTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();
    private final AstPrinter printer = new AstPrinter();

    @ParameterizedTest
    @ValueSource(strings = {
        "CREATE TABLE \"JOIN\" AS SELECT \"NULL\", \"指标\", \"UNNEST\" AS \"order\" FROM \"a\"\"b\"",
        "CREATE TABLE new_table AS SELECT * FROM old_table",
        "CREATE TABLE IF NOT EXISTS archive AS SELECT id, name FROM users WHERE active = true",
        "CREATE TABLE lake.ml.\"prepared samples\" AS SELECT measurement[1] AS first_value FROM scenes",
        "CREATE TABLE lake.ml.prepared AS SELECT id, COUNT(*) AS n FROM events GROUP BY id HAVING COUNT(*) > 1",
        "CREATE TABLE merged AS SELECT id FROM first_source UNION ALL SELECT id FROM second_source ORDER BY id "
                + "DESC LIMIT 10 OFFSET 2",
        "CREATE TABLE IF NOT EXISTS lake.ml.\"new frames\" AS SELECT attrs['region'] AS region FROM scenes"
    })
    void declarationAndQueryRoundTrip(String sql) {
        var original = (CreateTableAsSelectStatement) parser.parse(sql);
        String formatted = printer.print(original);
        var restored = (CreateTableAsSelectStatement) parser.parse(formatted);
        assertThat(restored).isEqualTo(original);
        assertThat(restored.tableName()).isEqualTo(original.tableName());
        assertThat(restored.ifNotExists()).isEqualTo(original.ifNotExists());
        assertThat(restored.query()).isEqualTo(original.query());
        assertThat(printer.print(restored)).isEqualTo(formatted);
    }
}
