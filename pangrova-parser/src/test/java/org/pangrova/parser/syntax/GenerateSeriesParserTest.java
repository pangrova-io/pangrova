package org.pangrova.parser.syntax;

import org.pangrova.parser.api.enums.TableFunctionType;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.TableFunctionRef;
import org.pangrova.parser.format.AstPrinter;

import static org.assertj.core.api.Assertions.assertThat;

class GenerateSeriesParserTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void acceptsDirectAndWrappedThreeArgumentCalls() {
        for (String table : new String[]{"GENERATE_SERIES(10, 1, -3)",
                "TABLE(GENERATE_SERIES(10, 1, -3))"}) {
            var query = (Query) parser.parse("SELECT n FROM " + table + " AS s(n)");
            TableFunctionRef function = query.from().get(0).tableFunctionRef().orElseThrow();
            assertThat(function.functionType()).isEqualTo(TableFunctionType.GENERATE_SERIES);
            assertThat(function.endArgument()).isPresent();
            assertThat(function.stepArgument()).isPresent();
            assertThat(function.alias()).contains("s");
            assertThat(function.columnAliases()).containsExactly("n");
        }
    }

    @Test
    void printingKeepsExplicitStepInBothSupportedForms() {
        assertRoundTrip("SELECT n FROM GENERATE_SERIES(10, 1, -3) AS s(n)");
        assertRoundTrip("SELECT n FROM TABLE(GENERATE_SERIES(2, 8, 2)) AS s(n)");
        assertRoundTrip("SELECT * FROM GENERATE_SERIES(1, 10)");
        assertRoundTrip("SELECT n FROM ranges AS r CROSS JOIN LATERAL TABLE(GENERATE_SERIES(r.lo, r.hi)) AS s(n)");
    }

    @Test
    void ordinaryTableFunctionColumnAliasesRemainQuoted() {
        assertRoundTrip("SELECT \"event id\" FROM GENERATE_SERIES(3, 9, 3) AS s(\"event id\")");
        assertRoundTrip("SELECT \"item name\" FROM UNNEST(ARRAY[1, 2]) AS u(\"item name\")");
    }

    private void assertRoundTrip(String sql) {
        var original = parser.parse(sql);
        assertThat(parser.parse(new AstPrinter().print(original))).isEqualTo(original);
    }

    @Test
    void twoArgumentCallKeepsDefaultStep() {
        var query = (Query) parser.parse("SELECT * FROM GENERATE_SERIES(1, 10)");
        assertThat(query.from().get(0).tableFunctionRef().orElseThrow().stepArgument()).isEmpty();
    }
}
