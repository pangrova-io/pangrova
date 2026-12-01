package org.pangrova.parser.syntax;

import org.pangrova.parser.api.exception.ParseException;
import org.pangrova.parser.format.AstPrinter;

import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.SystemTableReference;
import org.pangrova.parser.api.ast.TableRef;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that {@code table$systemTable} syntax is parsed into
 * {@link SystemTableReference} and round-trips through {@link AstPrinter}.
 */
class SystemTableReferenceParserTest {

    private final AntlrSqlParser parser = new AntlrSqlParser();
    private final AstPrinter printer = new AstPrinter();

    @Test
    void describeKeepsQuotedPhysicalAndDecoratedMetadataRelationsDistinct() {
        var literal = (org.pangrova.parser.api.ast.statement.DescribeTableStatement)
                parser.parse("DESCRIBE lake.db.\"orders$snapshots\"");
        var system = (org.pangrova.parser.api.ast.statement.DescribeTableStatement)
                parser.parse("DESCRIBE lake.db.orders$snapshots");
        assertThat(literal.tableName().parts()).containsExactly("lake", "db", "orders$snapshots");
        assertThat(literal.systemTableRef()).isEmpty();
        assertThat(system.tableName().parts()).containsExactly("lake", "db", "orders");
        assertThat(system.systemTableRef().orElseThrow().systemTableName()).isEqualTo("snapshots");
        assertThat(printer.print(literal)).isEqualTo("DESCRIBE lake.db.\"orders$snapshots\"");
        assertThat(printer.print(system)).isEqualTo("DESCRIBE lake.db.orders$snapshots");
        assertThat(parser.parse(printer.print(literal))).isEqualTo(literal);
        assertThat(parser.parse(printer.print(system))).isEqualTo(system);
    }

    @Test
    void extendedDescriptionRoundTripsWithoutReservingTheIdentifier() {
        var physical = (org.pangrova.parser.api.ast.statement.DescribeTableStatement)
                parser.parse("DESCRIBE TABLE lake.db.extended EXTENDED");
        assertThat(physical.extended()).isTrue();
        assertThat(physical.tableName().parts()).containsExactly("lake", "db", "extended");
        assertThat(physical.systemTableRef()).isEmpty();
        assertThat(parser.parse(printer.print(physical))).isEqualTo(physical);
        assertThat(printer.print(physical)).isEqualTo("DESCRIBE lake.db.extended EXTENDED");

        var legacy = (org.pangrova.parser.api.ast.statement.DescribeTableStatement)
                parser.parse("DESCRIBE TABLE extended");
        assertThat(legacy.extended()).isFalse();
        assertThat(legacy.tableName().parts()).containsExactly("extended");
        assertThat(parser.parse("DESCRIBE TABLE extended EXTENDED")).isNotEqualTo(legacy);

        var literal = (org.pangrova.parser.api.ast.statement.DescribeTableStatement)
                parser.parse("DESCRIBE lake.db.\"orders$snapshots\" EXTENDED");
        var system = (org.pangrova.parser.api.ast.statement.DescribeTableStatement)
                parser.parse("DESCRIBE lake.db.orders$snapshots EXTENDED");
        assertThat(literal.extended()).isTrue();
        assertThat(literal.systemTableRef()).isEmpty();
        assertThat(system.extended()).isTrue();
        assertThat(system.systemTableRef().orElseThrow().systemTableName()).isEqualTo("snapshots");
        assertThat(parser.parse(printer.print(literal))).isEqualTo(literal);
        assertThat(parser.parse(printer.print(system))).isEqualTo(system);
        assertThatThrownBy(() -> parser.parse("DESCRIBE TABLE extended EXTENDED EXTENDED"))
                .isInstanceOf(ParseException.class);
        assertThat(parser.parse("SELECT extended FROM extended")).isInstanceOf(Query.class);
    }

    @Test
    void decoratedReservedBaseIsPrintedAsOneToken() {
        var statement = parser.parse("DESCRIBE lake.db.select$files");
        assertThat(printer.print(statement)).isEqualTo("DESCRIBE lake.db.select$files");
        assertThat(parser.parse(printer.print(statement))).isEqualTo(statement);
        var query = parser.parse("SELECT * FROM lake.db.select$files");
        assertThat(parser.parse(printer.print(query))).isEqualTo(query);
    }

    @Test
    void simpleSystemTableReference() {
        Statement stmt = parser.parse("SELECT * FROM orders$snapshots");
        assertThat(stmt).isInstanceOf(Query.class);
        Query query = (Query) stmt;
        assertThat(query.from()).hasSize(1);

        TableRef ref = query.from().get(0);
        assertThat(ref.isSystemTable()).isTrue();

        SystemTableReference sysRef = ref.systemTableRef().orElseThrow();
        assertThat(sysRef.baseTable().parts()).containsExactly("orders");
        assertThat(sysRef.systemTableName()).isEqualTo("snapshots");
    }

    @Test
    void qualifiedSystemTableReference() {
        Statement stmt = parser.parse("SELECT * FROM catalog.schema.orders$files");
        Query query = (Query) stmt;
        TableRef ref = query.from().get(0);
        assertThat(ref.isSystemTable()).isTrue();

        SystemTableReference sysRef = ref.systemTableRef().orElseThrow();
        assertThat(sysRef.baseTable().parts()).containsExactly("catalog", "schema", "orders");
        assertThat(sysRef.systemTableName()).isEqualTo("files");
    }

    @Test
    void systemTableWithAlias() {
        Statement stmt = parser.parse("SELECT * FROM orders$snapshots AS s");
        Query query = (Query) stmt;
        TableRef ref = query.from().get(0);
        assertThat(ref.isSystemTable()).isTrue();
        assertThat(ref.alias()).hasValue("s");

        SystemTableReference sysRef = ref.systemTableRef().orElseThrow();
        assertThat(sysRef.baseTable().parts()).containsExactly("orders");
        assertThat(sysRef.systemTableName()).isEqualTo("snapshots");
    }

    @Test
    void systemTableBaseTableNamePreservedInTableRef() {
        Statement stmt = parser.parse("SELECT * FROM mydb.public.events$manifests");
        Query query = (Query) stmt;
        TableRef ref = query.from().get(0);
        assertThat(ref.isSystemTable()).isTrue();

        // TableRef.name() should equal the base table (without system table suffix)
        assertThat(ref.name().parts()).containsExactly("mydb", "public", "events");
    }

    @Test
    void regularTableWithoutDollarIsNotSystemTable() {
        Statement stmt = parser.parse("SELECT * FROM orders");
        Query query = (Query) stmt;
        TableRef ref = query.from().get(0);
        assertThat(ref.isSystemTable()).isFalse();
        assertThat(ref.systemTableRef()).isEmpty();
    }

    @Test
    void quotedDollarTableNameFailsClosedInsteadOfResolvingSystemTable() {
        assertThatThrownBy(() -> parser.parse("SELECT * FROM \"orders$snapshots\""))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("Quoted table names containing '$' are not supported");
    }

    @Test
    void roundTripSimpleSystemTable() {
        String sql = "SELECT * FROM orders$snapshots";
        Statement stmt = parser.parse(sql);
        String printed = printer.print(stmt);
        assertThat(printed).isEqualTo("SELECT * FROM orders$snapshots");
    }

    @Test
    void roundTripQualifiedSystemTable() {
        String sql = "SELECT * FROM catalog.schema.orders$files";
        Statement stmt = parser.parse(sql);
        String printed = printer.print(stmt);
        assertThat(printed).isEqualTo("SELECT * FROM catalog.schema.orders$files");
    }

    @Test
    void roundTripSystemTableWithAlias() {
        String sql = "SELECT * FROM orders$snapshots AS s";
        Statement stmt = parser.parse(sql);
        String printed = printer.print(stmt);
        assertThat(printed).isEqualTo("SELECT * FROM orders$snapshots AS s");
    }

    @Test
    void variousSystemTableNames() {
        for (String sysTable : new String[]{"snapshots", "files", "manifests", "history",
                "partitions", "refs", "entries", "schemas", "options", "tags", "branches"}) {
            String sql = "SELECT * FROM t$" + sysTable;
            Statement stmt = parser.parse(sql);
            Query query = (Query) stmt;
            TableRef ref = query.from().get(0);
            assertThat(ref.isSystemTable())
                    .as("Expected system table for t$%s", sysTable)
                    .isTrue();
            assertThat(ref.systemTableRef().orElseThrow().systemTableName()).isEqualTo(sysTable);

            // Round-trip
            String printed = printer.print(stmt);
            assertThat(printed).isEqualTo("SELECT * FROM t$" + sysTable);
        }
    }
}
