package org.pangrova.parser.syntax;

import org.pangrova.parser.format.AstPrinter;

import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for AstPrinter: verifies SQL text output and round-trip correctness.
 */
class AstPrinterTest {

    private final AstPrinter printer = new AstPrinter();
    private final AntlrSqlParser parser = new AntlrSqlParser();

    // ── Literal round-trips ──

    @Test
    void printTemporalJoinsPreservesMatchToleranceTieBreakAndMode() {
        String temporal = "SELECT r.event_ns FROM refs r LEFT ASOF JOIN observed o"
                + " MATCH_CONDITION (r.event_ns >= o.event_ns) ON r.episode_id = o.episode_id"
                + " TOLERANCE_NS 9223372036854775807 TIE_BREAK BY (o.sequence, o.observation_id) MODE NEAREST";
        assertRoundTrip(temporal);
        String halo = temporal.replace("9223372036854775807", "5")
                + " RESOURCE_BUDGET (70000, 83886080) TIME_BUCKET_NS 10";
        assertRoundTrip(halo);
        assertThat(printer.print(parser.parse(halo))).contains("TIME_BUCKET_NS 10");
        assertRoundTrip("SELECT time_bucket_ns FROM refs");
        assertRoundTrip(temporal.replace("LEFT ASOF", "ASOF").replace(" MODE NEAREST", ""));
        assertThat(printer.print(parser.parse(temporal))).contains(
                "LEFT ASOF JOIN", "MATCH_CONDITION", "TOLERANCE_NS 9223372036854775807", "MODE NEAREST");
    }

    @Test
    void printWindowFramesPreservesRowsVersusRange() {
        assertRoundTrip("SELECT SUM(a) OVER (ORDER BY a ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t");
        assertRoundTrip("SELECT SUM(a) OVER (ORDER BY a ASC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t");
    }

    @Test
    void printSelectInteger() {
        assertRoundTrip("SELECT 1");
    }

    @Test
    void printSelectString() {
        assertRoundTrip("SELECT 'hello'");
    }

    @Test
    void printSelectStringWithQuote() {
        assertRoundTrip("SELECT 'it''s'");
    }

    @Test
    void printSelectBoolean() {
        assertRoundTrip("SELECT TRUE");
    }

    @Test
    void printSelectDecimal() {
        assertRoundTrip("SELECT 3.14");
    }

    // ── Arithmetic and comparison ──

    @Test
    void printArithmeticExpression() {
        assertRoundTrip("SELECT (1 + 2)");
    }

    @Test
    void printComparisonExpression() {
        assertRoundTrip("SELECT (x > 10)");
    }

    @Test
    void printNotExpression() {
        assertRoundTrip("SELECT NOT TRUE");
    }

    @Test
    void groupedPredicatesKeepTheirOperandsWhenReparsed() {
        assertRoundTrip("SELECT NOT (id <= 0 OR id = 99) AND (id IS NULL OR id > 0) FROM records");
        assertRoundTrip("SELECT (NOT (a AND b)) IS NULL, (a OR b) IS NOT NULL FROM records");
        assertRoundTrip("CREATE DATA QUALITY RULE eligible ON records"
                + " CHECK (NOT (id <= 0 OR id = 99) AND enabled IS TRUE) SEVERITY WARNING");
    }

    // ── Full query clauses ──

    @Test
    void printSelectFromWhere() {
        assertRoundTrip("SELECT a FROM t WHERE (a > 1)");
    }

    @Test
    void printSelectWithAlias() {
        assertRoundTrip("SELECT a AS x FROM t AS t1");
    }

    @Test
    void printSelectStar() {
        assertRoundTrip("SELECT * FROM t");
    }

    @Test
    void printCorrelatedUnnest() {
        assertRoundTrip("SELECT u.value FROM lake.src s CROSS JOIN "
                + "UNNEST(ARRAY[s.amount, s.id]) AS u(value)");
    }

    @Test
    void printUnnestWithOrdinality() {
        assertRoundTrip("SELECT u.position FROM lake.src s CROSS JOIN "
                + "UNNEST(ARRAY[s.amount, s.id]) WITH ORDINALITY AS u(value, position)");
    }

    @Test
    void printStandaloneUnnest() {
        assertRoundTrip("SELECT u.value FROM UNNEST(ARRAY[1, 2, 3]) AS u(value)");
    }

    @Test
    void printGroupByHaving() {
        assertRoundTrip("SELECT a, COUNT(a) FROM t GROUP BY a HAVING (COUNT(a) > 1)");
    }

    @Test
    void printOrderByLimit() {
        assertRoundTrip("SELECT a FROM t ORDER BY a ASC LIMIT 10");
    }

    @Test
    void printFunctionCall() {
        assertRoundTrip("SELECT SUM(a, b)");
    }

    @Test
    void printArrayConstructorInVectorInsert() {
        assertRoundTrip("INSERT INTO vectors (id, embedding) VALUES (1, ARRAY[1.0, 0.0, 2.0])");
    }

    // ── Custom extensions ──

    @Test
    void printCompact() {
        assertRoundTrip("COMPACT my_table");
    }

    @Test
    void printOptimize() {
        assertRoundTrip("OPTIMIZE my_table");
    }

    @Test
    void printVacuum() {
        assertRoundTrip("VACUUM my_table");
    }

    // ── Catalog DDL ──

    @Test
    void printCreateCatalog() {
        assertRoundTrip("CREATE CATALOG my_cat WITH PROPERTIES (connector = 'iceberg')");
    }

    @Test
    void printDropCatalog() {
        assertRoundTrip("DROP CATALOG my_cat");
    }

    @Test
    void printShowCatalogs() {
        assertRoundTrip("SHOW CATALOGS");
    }

    @Test
    void printDescribeCatalog() {
        assertRoundTrip("DESCRIBE CATALOG my_cat");
    }

    @Test
    void printAlterCatalog() {
        assertRoundTrip("ALTER CATALOG my_cat SET PROPERTIES (connector = 'hive')");
    }

    @Test
    void createTablePreservesColumnNullabilityAndDefaults() {
        var original = (CreateTableStatement) parser.parse(
                "CREATE TABLE samples (id BIGINT NOT NULL DEFAULT 7, title VARCHAR NOT NULL,"
                        + " note VARCHAR DEFAULT NULL, embedding VECTOR(3, DOUBLE)) COMMENT 'table''s description'");
        assertThat(original.columns()).extracting(CreateTableStatement.ColumnDefinition::nullable)
                .containsExactly(false, false, true, true);
        assertThat(original.columns().get(0).defaultValue()).isPresent();
        assertThat(original.columns().get(1).defaultValue()).isEmpty();
        assertThat(original.columns().get(2).defaultValue()).isPresent();
        assertThat(original.columns().get(3).defaultValue()).isEmpty();

        String printed = printer.print(original);
        assertThat(printed).contains("id BIGINT NOT NULL DEFAULT 7", "title VARCHAR NOT NULL,",
                "note VARCHAR DEFAULT NULL,", "embedding VECTOR(3,DOUBLE)", "COMMENT 'table''s description'");
        assertThat(parser.parse(printed)).isEqualTo(original);
    }

    @Test
    void printIndexLifecycleStatements() {
        assertRoundTrip("CREATE INDEX idx1 ON t1 (name) USING BLOOM_FILTER");
        assertRoundTrip("DROP INDEX idx1 ON t1");
        assertRoundTrip("ALTER INDEX idx1 ON t1 REBUILD");
        assertRoundTrip("ALTER INDEX by_id ON lake.db.t1 REBUILD WITH ('storage'='format','snapshot'='3')");
    }

    @Test
    void duplicateIndexOptionsCannotChangeTheStorageNamespaceOrSnapshot() {
        for (var ddl : java.util.List.of("ALTER INDEX by_id ON t REBUILD",
                "CREATE INDEX by_id ON t (id) USING BTREE")) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> parser.parse(ddl
                    + " WITH ('storage'='format','snapshot'='3','snapshot'='4')"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate index property");
        }
    }

    // ── CALL ──

    @Test
    void printCallStatement() {
        assertRoundTrip("CALL my_proc(1, 'arg')");
    }

    // ── Time travel ──

    @Test
    void printTimeTravelSystemTime() {
        assertRoundTrip("SELECT * FROM t FOR SYSTEM_TIME AS OF 123");
    }

    @Test
    void printTimeTravelSystemVersion() {
        assertRoundTrip("SELECT * FROM t FOR SYSTEM_VERSION AS OF 5");
    }

    @Test
    void printTimeTravelBranch() {
        assertRoundTrip("SELECT * FROM t VERSION AS OF BRANCH 'feature_x'");
    }

    @Test
    void printTimeTravelTag() {
        assertRoundTrip("SELECT * FROM t VERSION AS OF TAG 'v1.0'");
    }

    @Test
    void quotedStructFieldsRoundTripWithSpacesQuotesAndReservedWords() {
        assertRoundTrip("SELECT ROW(\"Spec ID\" => id, \"snap\"\"id\" => 1, \"select\" => NULL) FROM t");
    }

    @Test
    void recursiveCteWithColumnListRoundTrips() {
        assertRoundTrip("WITH RECURSIVE roots(id) AS (SELECT 1 UNION ALL SELECT 2) SELECT * FROM roots");
    }

    @Test
    void cteDepthFirstSearchRetainsSortAndSequence() {
        assertRoundTrip("WITH RECURSIVE roots(id) AS (SELECT 1 UNION ALL SELECT 2) "
                + "SEARCH DEPTH FIRST BY id DESC NULLS LAST SET visit_order SELECT * FROM roots");
    }

    @Test
    void cteBreadthFirstWithCycleRetainsMarkersAndPath() {
        assertRoundTrip("WITH RECURSIVE roots(id) AS (SELECT 1 UNION ALL SELECT 2) "
                + "SEARCH BREADTH FIRST BY id SET visit_order "
                + "CYCLE id SET cycle_mark TO 1 DEFAULT 0 USING path_col SELECT * FROM roots");
    }

    @Test
    void multipleCteDefinitionsPreserveColumnLists() {
        assertRoundTrip("WITH a(id) AS (SELECT 1), b(id) AS (SELECT 2) SELECT * FROM a, b");
    }

    @Test
    void bernoulliSampleRetainsRepeatableSeedAndAlias() {
        assertRoundTrip("SELECT * FROM orders TABLESAMPLE BERNOULLI(10) REPEATABLE(42) AS sampled");
    }

    @Test
    void systemSampleRetainsPercentage() {
        assertRoundTrip("SELECT * FROM orders TABLESAMPLE SYSTEM(25)");
    }

    @Test
    void nullSortOrderingRoundTrips() {
        assertRoundTrip("SELECT * FROM t ORDER BY id DESC NULLS LAST");
    }

    @Test
    void joinUsingRetainsItsColumns() {
        assertRoundTrip("SELECT * FROM orders JOIN customers USING (customer_id)");
        assertRoundTrip("SELECT * FROM a LEFT JOIN b USING (x, y)");
    }

    @Test
    void namedWindowAndBothFunctionFormsRoundTrip() {
        assertRoundTrip("SELECT SUM(v) OVER w, COUNT(*) OVER w FROM t "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");
    }

    @Test
    void multipleNamedWindowDefinitionsKeepOrder() {
        assertRoundTrip("SELECT SUM(v) OVER w1, AVG(v) OVER w2 FROM t "
                + "WINDOW w1 AS (PARTITION BY k), w2 AS (ORDER BY ts DESC NULLS LAST)");
    }

    @Test
    void aggregateFilterForOrdinaryArgumentsRoundTrips() {
        assertRoundTrip("SELECT SUM(v) FILTER (WHERE category = 'A') FROM t");
    }

    @Test
    void aggregateFilterForStarArgumentRoundTrips() {
        assertRoundTrip("SELECT COUNT(*) FILTER (WHERE active = TRUE) FROM t");
    }

    // ── Helper: parse → print → parse round-trip ──

    private void assertRoundTrip(String sql) {
        Statement ast1 = parser.parse(sql);
        String printed = printer.print(ast1);
        Statement ast2 = parser.parse(printed);
        assertThat(ast2).isEqualTo(ast1);
    }
}
