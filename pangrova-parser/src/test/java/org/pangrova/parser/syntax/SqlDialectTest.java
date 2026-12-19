package org.pangrova.parser.syntax;

import org.pangrova.parser.api.syntax.enums.IdentifierCaseSensitivity;
import org.pangrova.parser.api.syntax.enums.IdentifierQuotingStyle;
import org.pangrova.parser.api.exception.ParseException;
import org.pangrova.parser.api.enums.SqlDialect;
import org.pangrova.parser.api.ast.*;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests for SQL dialect configuration: identifier quoting and case sensitivity.
 * Covers ANSI, TRINO, SPARK, and PANGROVA (default) dialects.
 */
class SqlDialectTest {

    // ── SqlDialect enum unit tests ──

    @Test
    void ansiDialectProperties() {
        assertThat(SqlDialect.ANSI.quotingStyle()).isEqualTo(IdentifierQuotingStyle.DOUBLE_QUOTES);
        assertThat(SqlDialect.ANSI.caseSensitivity()).isEqualTo(IdentifierCaseSensitivity.UPPER);
        assertThat(SqlDialect.ANSI.allowsDoubleQuotes()).isTrue();
        assertThat(SqlDialect.ANSI.allowsBackticks()).isFalse();
    }

    @Test
    void trinoDialectProperties() {
        assertThat(SqlDialect.TRINO.quotingStyle()).isEqualTo(IdentifierQuotingStyle.DOUBLE_QUOTES);
        assertThat(SqlDialect.TRINO.caseSensitivity()).isEqualTo(IdentifierCaseSensitivity.LOWER);
        assertThat(SqlDialect.TRINO.allowsDoubleQuotes()).isTrue();
        assertThat(SqlDialect.TRINO.allowsBackticks()).isFalse();
    }

    @Test
    void sparkDialectProperties() {
        assertThat(SqlDialect.SPARK.quotingStyle()).isEqualTo(IdentifierQuotingStyle.BACKTICKS);
        assertThat(SqlDialect.SPARK.caseSensitivity()).isEqualTo(IdentifierCaseSensitivity.PRESERVE);
        assertThat(SqlDialect.SPARK.allowsDoubleQuotes()).isFalse();
        assertThat(SqlDialect.SPARK.allowsBackticks()).isTrue();
    }

    @Test
    void pangrovaDialectProperties() {
        assertThat(SqlDialect.PANGROVA.quotingStyle()).isEqualTo(IdentifierQuotingStyle.BOTH);
        assertThat(SqlDialect.PANGROVA.caseSensitivity()).isEqualTo(IdentifierCaseSensitivity.PRESERVE);
        assertThat(SqlDialect.PANGROVA.allowsDoubleQuotes()).isTrue();
        assertThat(SqlDialect.PANGROVA.allowsBackticks()).isTrue();
    }

    @Test
    void foldIdentifier_upper() {
        assertThat(SqlDialect.ANSI.foldIdentifier("myCol")).isEqualTo("MYCOL");
    }

    @Test
    void foldIdentifier_lower() {
        assertThat(SqlDialect.TRINO.foldIdentifier("MyCol")).isEqualTo("mycol");
    }

    @Test
    void foldIdentifier_preserve() {
        assertThat(SqlDialect.PANGROVA.foldIdentifier("MyCol")).isEqualTo("MyCol");
    }

    // ── Default parser (PANGROVA dialect) — backward compatibility ──

    @Nested
    class DefaultDialect {
        private final AntlrSqlParser parser = new AntlrSqlParser();

        @Test
        void defaultDialectIsPangrova() {
            assertThat(parser.dialect()).isEqualTo(SqlDialect.PANGROVA);
        }

        @Test
        void parseSelectWithDoubleQuotedIdentifier() {
            Statement stmt = parser.parse("SELECT \"MyColumn\" FROM t");
            assertThat(stmt).isInstanceOf(Query.class);
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            // Double-quoted: case preserved exactly
            assertThat(id.parts()).containsExactly("MyColumn");
        }

        @Test
        void parseSelectWithBacktickIdentifier() {
            Statement stmt = parser.parse("SELECT `MyColumn` FROM t");
            assertThat(stmt).isInstanceOf(Query.class);
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            // Backtick-quoted: case preserved exactly
            assertThat(id.parts()).containsExactly("MyColumn");
        }

        @Test
        void parseSelectUnquotedPreservesCase() {
            Statement stmt = parser.parse("SELECT MyColumn FROM t");
            assertThat(stmt).isInstanceOf(Query.class);
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            // PANGROVA default: case preserved
            assertThat(id.parts()).containsExactly("MyColumn");
        }
    }

    @Test
    void declarationsAndInsertTargetsUseTheSameDialectAsColumnExpressions() {
        var ansi = new AntlrSqlParser(SqlDialect.ANSI);
        var create = (CreateTableStatement) ansi.parse(
                "CREATE TABLE myTable (myCol STRUCT(nestedName INT))");
        assertThat(create.tableName().parts()).containsExactly("MYTABLE");
        assertThat(create.columns().get(0).name()).isEqualTo("MYCOL");
        var nested = (DataTypeSpec.StructType) create.columns().get(0).type();
        assertThat(nested.fields().get(0).name()).isEqualTo("NESTEDNAME");

        var spark = new AntlrSqlParser(SqlDialect.SPARK);
        var insert = (InsertStatement) spark.parse("INSERT INTO myTable (`a``b`) VALUES (1)");
        assertThat(insert.columns()).contains(List.of("a`b"));
        assertThatThrownBy(() -> ansi.parse("CREATE TABLE myTable (myCol STRUCT(`bad` INT))"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("Backtick-quoted identifiers are not allowed in ANSI dialect");
    }

    @ParameterizedTest
    @EnumSource(SqlDialect.class)
    void createCatalogFoldsOnlyItsSqlName(SqlDialect dialect) {
        var parser = new AntlrSqlParser(dialect);
        var implicit = (CreateCatalogStatement) parser.parse(
                "CREATE CATALOG MyLake WITH (connector = 'paimon', MixedOption = 'KeepCase')");
        assertThat(implicit.name()).isEqualTo(dialect.foldIdentifier("MyLake"));
        assertThat(implicit.connectorType()).isEmpty();
        assertThat(implicit.properties()).containsOnly(
                entry("connector", Literal.ofString("paimon")),
                entry("MixedOption", Literal.ofString("KeepCase")));

        var explicit = (CreateCatalogStatement) parser.parse(
                "CREATE CATALOG MyLake USING paimon WITH ('warehouse' = 's3://Lake/MixedPath')");
        assertThat(explicit.name()).isEqualTo(dialect.foldIdentifier("MyLake"));
        assertThat(explicit.connectorType()).contains("paimon");
        assertThat(explicit.properties()).containsOnly(
                entry("warehouse", Literal.ofString("s3://Lake/MixedPath")));
    }

    @Test
    void createCatalogPreservesOpaqueCaseAndUnescapesItsPermittedDelimiters() {
        var ansi = new AntlrSqlParser(SqlDialect.ANSI);
        var unquoted = (CreateCatalogStatement) ansi.parse(
                "CREATE CATALOG MyLake USING MixedProvider WITH ('MixedOption' = 'KeepCase')");
        assertThat(unquoted.connectorType()).contains("MixedProvider");

        var quoted = (CreateCatalogStatement) ansi.parse(
                "CREATE CATALOG \"MyLake\" USING \"Mixed\"\"Provider\" WITH (\"Mixed\"\"Option\" = 'KeepCase')");
        assertThat(quoted.name()).isEqualTo("MyLake");
        assertThat(quoted.connectorType()).contains("Mixed\"Provider");
        assertThat(quoted.properties()).containsOnly(entry("Mixed\"Option", Literal.ofString("KeepCase")));

        var spark = new AntlrSqlParser(SqlDialect.SPARK);
        var backticks = (CreateCatalogStatement) spark.parse(
                "CREATE CATALOG MyLake USING `Mixed``Provider` WITH (`Mixed``Option` = 'KeepCase')");
        assertThat(backticks.connectorType()).contains("Mixed`Provider");
        assertThat(backticks.properties()).containsOnly(entry("Mixed`Option", Literal.ofString("KeepCase")));
    }

    @Test
    void createCatalogRejectsDelimitersNotAllowedByItsDialect() {
        var ansi = new AntlrSqlParser(SqlDialect.ANSI);
        assertThatThrownBy(() -> ansi.parse("CREATE CATALOG Lake USING `paimon` WITH ('warehouse' = 'fixture')"))
                .isInstanceOf(ParseException.class).hasMessageContaining("Backtick-quoted identifiers");
        assertThatThrownBy(() -> ansi.parse("CREATE CATALOG Lake WITH (`connector` = 'paimon')"))
                .isInstanceOf(ParseException.class).hasMessageContaining("Backtick-quoted identifiers");

        var spark = new AntlrSqlParser(SqlDialect.SPARK);
        assertThatThrownBy(() -> spark.parse("CREATE CATALOG Lake USING \"paimon\" WITH ('warehouse' = 'fixture')"))
                .isInstanceOf(ParseException.class).hasMessageContaining("Double-quoted identifiers");
        assertThatThrownBy(() -> spark.parse("CREATE CATALOG Lake WITH (\"connector\" = 'paimon')"))
                .isInstanceOf(ParseException.class).hasMessageContaining("Double-quoted identifiers");
    }

    @ParameterizedTest
    @EnumSource(SqlDialect.class)
    void namedPartitionTransformsKeepColumnTokensRoundTrippable(SqlDialect dialect) {
        var parser = new AntlrSqlParser(dialect);
        String quote = dialect.allowsBackticks() ? "`" : "\"";
        String quoted = quote + "MiX" + quote + quote + "Field" + quote;
        String numericName = quote + "16" + quote;
        var spec = (AlterTableStatement.SetPartitionSpec) parser.parse(
                "ALTER TABLE Events SET PARTITION SPEC (Region, day(EventTime), "
                        + "bucket(UserId, " + quoted + ", 16), truncate(Label, 5), bucket(" + numericName + ", 8))");
        var transforms = spec.transforms().stream().map(AlterTableStatement.PartitionTransform::arguments).toList();
        assertThat(transforms).containsExactly(
                List.of(dialect.foldIdentifier("Region")), List.of(dialect.foldIdentifier("EventTime")),
                List.of(dialect.foldIdentifier("UserId"), quoted, "16"),
                List.of(dialect.foldIdentifier("Label"), "5"), List.of(numericName, "8"));
        assertThat(parser.parse(new AstPrinter().print(spec))).isEqualTo(spec);
    }

    @Test
    void namedPartitionTransformsLeaveOtherShapesUnchanged() {
        var parser = new AntlrSqlParser(SqlDialect.ANSI);
        var spec = (AlterTableStatement.SetPartitionSpec) parser.parse(
                "ALTER TABLE Events SET PARTITION SPEC (day(Source.EventTime), day(EventTime+1), "
                        + "bucket(UserId, \"16\"), custom(OtherColumn))");
        assertThat(spec.transforms().stream().map(AlterTableStatement.PartitionTransform::arguments))
                .containsExactly(List.of("Source.EventTime"), List.of("EventTime+1"),
                        List.of("UserId", "\"16\""), List.of("OtherColumn"));
    }

    // ── ANSI dialect ──

    @Nested
    class AnsiDialect {
        private final AntlrSqlParser parser = new AntlrSqlParser(SqlDialect.ANSI);

        @Test
        void unquotedIdentifierFoldsToUpper() {
            Statement stmt = parser.parse("SELECT myCol FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("MYCOL");
        }

        @Test
        void doubleQuotedIdentifierPreservesCase() {
            Statement stmt = parser.parse("SELECT \"myCol\" FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("myCol");
        }

        @Test
        void backtickIdentifierRejected() {
            assertThatThrownBy(() -> parser.parse("SELECT `myCol` FROM t"))
                    .isInstanceOf(ParseException.class)
                    .hasMessageContaining("Backtick-quoted identifiers are not allowed in ANSI dialect");
        }

        @Test
        void qualifiedNameFoldsToUpper() {
            Statement stmt = parser.parse("SELECT mySchema.myTable.myCol FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("MYSCHEMA", "MYTABLE", "MYCOL");
        }

        @Test
        void tableNameInFromFoldsToUpper() {
            Statement stmt = parser.parse("SELECT a FROM myTable");
            Query q = (Query) stmt;
            TableRef table = q.from().get(0);
            assertThat(table.name().parts()).containsExactly("MYTABLE");
        }

        @Test
        void doubleQuotedEscapeHandled() {
            Statement stmt = parser.parse("SELECT \"my\"\"col\" FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            // Escaped double-quote inside: my"col
            assertThat(id.parts()).containsExactly("my\"col");
        }

        @Test
        void keywordsAsFoldedIdentifiers() {
            // Non-reserved keywords used as identifiers should also be folded
            Statement stmt = parser.parse("SELECT status FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("STATUS");
        }
    }

    // ── TRINO dialect ──

    @Nested
    class TrinoDialect {
        private final AntlrSqlParser parser = new AntlrSqlParser(SqlDialect.TRINO);

        @Test
        void unquotedIdentifierFoldsToLower() {
            Statement stmt = parser.parse("SELECT MyCol FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("mycol");
        }

        @Test
        void doubleQuotedPreservesCase() {
            Statement stmt = parser.parse("SELECT \"MyCol\" FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("MyCol");
        }

        @Test
        void backtickRejected() {
            assertThatThrownBy(() -> parser.parse("SELECT `x` FROM t"))
                    .isInstanceOf(ParseException.class)
                    .hasMessageContaining("Backtick-quoted identifiers are not allowed in TRINO dialect");
        }

        @Test
        void tableAndColumnFoldToLower() {
            Statement stmt = parser.parse("SELECT Col1 FROM MyTable");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier colId = (Identifier) item.expression();
            assertThat(colId.parts()).containsExactly("col1");
            assertThat(q.from().get(0).name().parts()).containsExactly("mytable");
        }
    }

    // ── SPARK dialect ──

    @Nested
    class SparkDialect {
        private final AntlrSqlParser parser = new AntlrSqlParser(SqlDialect.SPARK);

        @Test
        void backtickIdentifierAccepted() {
            Statement stmt = parser.parse("SELECT `MyCol` FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("MyCol");
        }

        @Test
        void doubleQuotedIdentifierRejected() {
            assertThatThrownBy(() -> parser.parse("SELECT \"myCol\" FROM t"))
                    .isInstanceOf(ParseException.class)
                    .hasMessageContaining("Double-quoted identifiers are not allowed in SPARK dialect");
        }

        @Test
        void unquotedPreservesCase() {
            Statement stmt = parser.parse("SELECT MyCol FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("MyCol");
        }

        @Test
        void backtickEscapeHandled() {
            Statement stmt = parser.parse("SELECT `my``col` FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            // Escaped backtick: my`col
            assertThat(id.parts()).containsExactly("my`col");
        }

        @Test
        void backtickQualifiedName() {
            Statement stmt = parser.parse("SELECT `myDb`.`myTable`.`myCol` FROM t");
            Query q = (Query) stmt;
            ExpressionItem item = (ExpressionItem) q.selectItems().get(0);
            Identifier id = (Identifier) item.expression();
            assertThat(id.parts()).containsExactly("myDb", "myTable", "myCol");
        }
    }

    // ── Cross-dialect: same SQL, different results ──

    @Nested
    class CrossDialect {
        @Test
        void sameUnquotedIdentifierDifferentFolding() {
            String sql = "SELECT myCol FROM t";

            AntlrSqlParser ansiParser = new AntlrSqlParser(SqlDialect.ANSI);
            AntlrSqlParser trinoParser = new AntlrSqlParser(SqlDialect.TRINO);
            AntlrSqlParser sparkParser = new AntlrSqlParser(SqlDialect.SPARK);

            Query ansiQ = (Query) ansiParser.parse(sql);
            Query trinoQ = (Query) trinoParser.parse(sql);
            Query sparkQ = (Query) sparkParser.parse(sql);

            String ansiCol = ((Identifier) ((ExpressionItem) ansiQ.selectItems().get(0)).expression())
                    .parts().get(0);
            String trinoCol = ((Identifier) ((ExpressionItem) trinoQ.selectItems().get(0)).expression())
                    .parts().get(0);
            String sparkCol = ((Identifier) ((ExpressionItem) sparkQ.selectItems().get(0)).expression())
                    .parts().get(0);

            assertThat(ansiCol).isEqualTo("MYCOL");
            assertThat(trinoCol).isEqualTo("mycol");
            assertThat(sparkCol).isEqualTo("myCol");
        }

        @Test
        void pangrovaDialectAcceptsBothQuotingStyles() {
            AntlrSqlParser parser = new AntlrSqlParser(SqlDialect.PANGROVA);

            Statement dq = parser.parse("SELECT \"col1\" FROM t");
            Statement bt = parser.parse("SELECT `col2` FROM t");

            assertThat(dq).isInstanceOf(Query.class);
            assertThat(bt).isInstanceOf(Query.class);

            String dqCol = ((Identifier) ((ExpressionItem) ((Query) dq).selectItems().get(0)).expression())
                    .parts().get(0);
            String btCol = ((Identifier) ((ExpressionItem) ((Query) bt).selectItems().get(0)).expression())
                    .parts().get(0);

            assertThat(dqCol).isEqualTo("col1");
            assertThat(btCol).isEqualTo("col2");
        }
    }

    // ── normalizeQuoting ──

    @Nested
    class NormalizeQuoting {

        @Test
        void backtickToDoubleQuoteForAnsi() {
            String result = SqlDialect.ANSI.normalizeQuoting("`myCol`");
            assertThat(result).isEqualTo("\"myCol\"");
        }

        @Test
        void backtickToDoubleQuoteForTrino() {
            String result = SqlDialect.TRINO.normalizeQuoting("`myCol`");
            assertThat(result).isEqualTo("\"myCol\"");
        }

        @Test
        void doubleQuoteToBacktickForSpark() {
            String result = SqlDialect.SPARK.normalizeQuoting("\"myCol\"");
            assertThat(result).isEqualTo("`myCol`");
        }

        @Test
        void backtickUnchangedForSpark() {
            String result = SqlDialect.SPARK.normalizeQuoting("`myCol`");
            assertThat(result).isEqualTo("`myCol`");
        }

        @Test
        void doubleQuoteUnchangedForAnsi() {
            String result = SqlDialect.ANSI.normalizeQuoting("\"myCol\"");
            assertThat(result).isEqualTo("\"myCol\"");
        }

        @Test
        void pangrovaKeepsBothStyles() {
            assertThat(SqlDialect.PANGROVA.normalizeQuoting("`myCol`")).isEqualTo("`myCol`");
            assertThat(SqlDialect.PANGROVA.normalizeQuoting("\"myCol\"")).isEqualTo("\"myCol\"");
        }

        @Test
        void backtickEscapedQuoteConvertedToDoubleQuote() {
            // `my``col` -> "my`col"
            String result = SqlDialect.ANSI.normalizeQuoting("`my``col`");
            assertThat(result).isEqualTo("\"my`col\"");
        }

        @Test
        void doubleQuoteEscapedConvertedToBacktick() {
            // "my""col" -> `my"col`
            String result = SqlDialect.SPARK.normalizeQuoting("\"my\"\"col\"");
            assertThat(result).isEqualTo("`my\"col`");
        }

        @Test
        void unquotedIdentifierUnchanged() {
            assertThat(SqlDialect.ANSI.normalizeQuoting("myCol")).isEqualTo("myCol");
        }

        @Test
        void nullReturnedAsIs() {
            assertThat(SqlDialect.ANSI.normalizeQuoting(null)).isNull();
        }

        @Test
        void singleCharReturnedAsIs() {
            assertThat(SqlDialect.ANSI.normalizeQuoting("x")).isEqualTo("x");
        }
    }

    // ── AntlrSqlParser constructor validation ──

    @Test
    void nullDialectThrows() {
        assertThatThrownBy(() -> new AntlrSqlParser(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dialect must not be null");
    }

    @Test
    void dialectConstructorPassesThroughLimits() {
        AntlrSqlParser parser = new AntlrSqlParser(SqlDialect.TRINO);
        assertThat(parser.dialect()).isEqualTo(SqlDialect.TRINO);
        // Should still work with default limits
        Statement stmt = parser.parse("SELECT 1");
        assertThat(stmt).isInstanceOf(Query.class);
    }

    // ── Cache isolation by dialect ──

    @Test
    void cacheKeyIncludesDialectImplicitly() {
        // Different dialects produce different ASTs for the same SQL.
        // Since they are different AntlrSqlParser instances with separate caches,
        // there is no cross-contamination.
        AntlrSqlParser ansi = new AntlrSqlParser(SqlDialect.ANSI);
        AntlrSqlParser trino = new AntlrSqlParser(SqlDialect.TRINO);

        ansi.parse("SELECT col FROM t");
        trino.parse("SELECT col FROM t");

        Query ansiResult = (Query) ansi.parse("SELECT col FROM t");
        Query trinoResult = (Query) trino.parse("SELECT col FROM t");

        String ansiCol = ((Identifier) ((ExpressionItem) ansiResult.selectItems().get(0)).expression())
                .parts().get(0);
        String trinoCol = ((Identifier) ((ExpressionItem) trinoResult.selectItems().get(0)).expression())
                .parts().get(0);

        assertThat(ansiCol).isEqualTo("COL");
        assertThat(trinoCol).isEqualTo("col");
    }
}
