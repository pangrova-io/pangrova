package org.pangrova.planner.analysis;

import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.api.enums.BaseType;
import org.pangrova.parser.api.exception.ParseException;
import org.pangrova.parser.syntax.AntlrSqlParser;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A CAST target is one SQL type declaration, so CAST and a column definition share the grammar, the structured
 * AST node, and the rejection rules. Before that, CAST carried its type as text the planner split and re-parsed,
 * and the two type lists disagreed in both directions: MAP and STRUCT parsed at a cast site and then failed inside
 * the planner with a JDK numeric-parsing error, while TIMESTAMP_NS and BLOB had a planner branch the CAST grammar
 * could not reach.
 */
class CastTargetPlanningTest {
    private static final Set<BaseType> LITERAL_ONLY = Set.of(BaseType.INTERVAL);

    @ParameterizedTest
    @ValueSource(strings = {"MAP(VARCHAR, INT)", "STRUCT(name VARCHAR, age INT)", "VECTOR(4, FLOAT)", "FILE",
            "FILE MANAGED", "VARIANT", "GEOMETRY", "GEOGRAPHY"})
    void declarationsWithoutACastLoweringAreRejectedAtTheCastSite(String target) {
        assertThatThrownBy(() -> new SqlCompiler().compileToResult("SELECT CAST(NULL AS " + target + ")"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("CAST to ")
                .hasMessageContaining("is not supported");
    }

    @ParameterizedTest
    @ValueSource(strings = {"VARCHAR(0)", "VARCHAR(99999999999)", "CHAR(0)", "DECIMAL(2, 5)", "DECIMAL(0)",
            "DECIMAL(39, 18)"})
    void anImpossibleDeclaredPrecisionFailsWhereItIsWritten(String target) {
        assertThatThrownBy(() -> new SqlCompiler().compileToResult("SELECT CAST('1' AS " + target + ")"))
                .isInstanceOf(ParseException.class);
    }

    @Test
    void anImpossibleDeclarationPointsAtTheTypeItWasWrittenOn() {
        var thrown = assertThatThrownBy(
                () -> new SqlCompiler().compileToResult("SELECT CAST(NULL AS DECIMAL(2, 5)) AS d"))
                .isInstanceOf(ParseException.class)
                .actual();
        assertThat(thrown).isInstanceOf(ParseException.class);
        assertThat(((ParseException) thrown).getLine()).isEqualTo(1);
        assertThat(((ParseException) thrown).getColumn())
                .isEqualTo("SELECT CAST(NULL AS ".length());
    }

    @ParameterizedTest
    @ValueSource(strings = {"TIMESTAMP_NS", "BLOB", "UUID", "DECIMAL(10)", "VARCHAR(8)", "CHAR", "CHAR(4)",
            "REAL", "STRING", "TINYINT", "VARBINARY", "ARRAY(BIGINT)", "ARRAY(VARCHAR(4))", "DOUBLE PRECISION"})
    void storageTypesAreCastable(String target) {
        assertThatCode(() -> new SqlCompiler().compileToResult("SELECT CAST(NULL AS " + target + ")"))
                .doesNotThrowAnyException();
    }

    @Test
    void aCastCarriesItsDeclaredPrecisionIntoThePlan() throws Exception {
        assertThat(declared("SELECT CAST(NULL AS TIMESTAMP_NS) AS ts")).isEqualTo("TIMESTAMP 9");
        assertThat(declared("SELECT CAST(NULL AS VARCHAR(8)) AS s")).isEqualTo("VARCHAR 8");
        assertThat(declared("SELECT CAST(NULL AS DECIMAL(12, 3)) AS d")).isEqualTo("DECIMAL 12 3");
        // CHAR is the spelling the engine normalizes onto VARCHAR, so its declared width is kept.
        assertThat(declared("SELECT CAST(NULL AS CHAR(4)) AS c")).isEqualTo("VARCHAR 4");
    }

    /**
     * The declared type model and the grammar are one contract: a base type either lowers at a cast site or is
     * declared ineligible, and no base type may exist that the SQL surface cannot reach.
     */
    @ParameterizedTest
    @EnumSource(BaseType.class)
    void everyDeclaredBaseTypeIsReachableFromSql(BaseType base) {
        DataTypeSpec spec = DataTypeSpec.PrimitiveType.of(base);
        String sql = "SELECT CAST(NULL AS " + spec.toCanonicalString() + ")";
        if (LITERAL_ONLY.contains(base)) {
            // INTERVAL is written as a unit-bearing literal, so it has no declaration site at all.
            assertThatThrownBy(() -> new SqlCompiler().compileToResult(sql)).isInstanceOf(ParseException.class);
            return;
        }
        if (spec.supportsCast()) {
            assertThatCode(() -> new SqlCompiler().compileToResult(sql)).doesNotThrowAnyException();
            return;
        }
        assertThatThrownBy(() -> new SqlCompiler().compileToResult(sql))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("CAST to " + spec.toCanonicalString() + " is not supported");
    }

    @Test
    void nestedArrayElementsKeepTheirOwnDeclaration() throws Exception {
        var query = (Query) new AntlrSqlParser().parse("SELECT CAST(NULL AS ARRAY(VARCHAR(4)))");
        var cast = (CastExpression) ((ExpressionItem) query.selectItems().get(0)).expression();
        var array = (DataTypeSpec.ArrayType) cast.targetType();
        assertThat(array.elementType())
                .isEqualTo(DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR, 4));
    }

    /** The declared precision is the contract the plan must carry, so it is read from the field type. */
    private static String declared(String sql) throws Exception {
        var type = new SqlCompiler().compileToResult(sql).plan().getRowType().getFieldList().get(0).getType();
        // Scale is only part of the contract for the types that declare one; TIMESTAMP leaves it unspecified.
        var scale = type.getSqlTypeName() == SqlTypeName.DECIMAL ? " " + type.getScale() : "";
        return type.getSqlTypeName() + " " + type.getPrecision() + scale;
    }
}
