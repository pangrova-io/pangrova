package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetaMaterializationProjectionTest {
    private static final List<Column> SCHEMA = List.of(column(5, "id"), column(2, "price"));
    private static final IcebergInputReader.Column ID = grant(5, "id");
    private static final IcebergInputReader.Column PRICE = grant(2, "price");

    @Test
    void declarationBindsOnlyMissingNamePartsAndNeverDropsTableQualifiers() {
        var parser = new AntlrSqlParser();
        var exact = (Query) parser.parse("SELECT id FROM lake.sales.orders");
        for (String source : List.of("orders", "sales.orders", "lake.sales.orders")) {
            var query = (Query) parser.parse("SELECT id FROM " + source);
            var bound = MetaMaterializationProjection.bind(query, "lake", "sales");
            assertEquals(exact, bound);
            assertEquals(exact, MetaMaterializationProjection.bind(bound, "another", "shadow"));
        }
        var aliased = (Query) parser.parse("SELECT id FROM orders AS changed");
        assertThrows(PangrovaException.class, () -> MetaMaterializationProjection.bind(aliased, "lake", "sales"));
    }

    @Test
    void explicitOrderAndStarUseTheCorrectSourcesOfOrder() {
        assertEquals(List.of("price", "id"), select("price, id", List.of(ID, PRICE)));
        assertEquals(List.of("id", "price"), select("*", List.of(PRICE, ID)));
        assertThrows(PangrovaException.class, () -> select("price, price", List.of(ID, PRICE)));
        assertThrows(PangrovaException.class, () -> select("id AS price", List.of(ID, PRICE)));
    }

    @Test
    void missingAmbiguousAndReboundFieldsCannotBeHiddenByProjection() {
        for (var roster : List.of(List.of(ID), List.of(ID, ID), List.of(ID, grant(2, "id")),
                List.of(ID, grant(5, "price")), List.of(ID, grant(9, "price")))) {
            assertThrows(AccessDeniedException.class, () -> select("id", roster));
        }
    }

    @Test
    void starRequiresAllFieldsAndExplicitReadChecksOnlySelectedGrants() {
        for (var blocked : List.of(new IcebergInputReader.Column(2, "price", false, Optional.empty(), Map.of()),
                new IcebergInputReader.Column(2, "price", true, Optional.of("mask"), Map.of()),
                new IcebergInputReader.Column(2, "price", true, Optional.empty(), Map.of("pii_type", "x")))) {
            var roster = List.of(ID, blocked);
            assertEquals(List.of("id"), select("id", roster));
            assertThrows(AccessDeniedException.class, () -> select("*", roster));
            assertThrows(AccessDeniedException.class, () -> select("price", roster));
        }
    }

    @Test
    void filtersUseTheOriginalFieldsWithoutAddingThemToPrivateOutput() {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse("SELECT id FROM orders WHERE price > 10 AND (3 < id OR price = 5)");
        var bound = MetaMaterializationProjection.bind(query, "lake", "sales");
        assertEquals(query.where(), bound.where());
        assertEquals(List.of("id"), MetaMaterializationProjection.select(bound, SCHEMA, List.of(ID, PRICE)));
        for (var field : List.of(new IcebergInputReader.Column(2, "price", false, Optional.empty(), Map.of()),
                new IcebergInputReader.Column(2, "price", true, Optional.of("mask"), Map.of()))) {
            assertThrows(AccessDeniedException.class,
                    () -> MetaMaterializationProjection.select(bound, SCHEMA, List.of(ID, field)));
        }
    }

    @Test
    void doesNotWidenAnUnprovedFilterToAnUnfilteredScan() {
        var parser = new AntlrSqlParser();
        for (var predicate : List.of("id + price > 1", "abs(price) > 1", "price = id", "price IS NULL")) {
            var query = (Query) parser.parse("SELECT id FROM orders WHERE " + predicate);
            assertThrows(PangrovaException.class,
                    () -> MetaMaterializationProjection.select(query, SCHEMA, List.of(ID, PRICE)));
        }
    }

    @Test
    void qualifiedFieldsMustNameTheSameBoundTableAndKeepTheirOriginalGrants() {
        var parser = new AntlrSqlParser();
        var roster = List.of(ID, PRICE);
        for (var qualifier : List.of("orders", "sales.orders", "lake.sales.orders")) {
            var query = (Query) parser.parse("SELECT " + qualifier + ".id FROM orders WHERE " + qualifier + ".price > 0");
            var bound = MetaMaterializationProjection.bind(query, "lake", "sales");
            assertEquals(List.of("id"), MetaMaterializationProjection.select(bound, SCHEMA, roster));
            var masked = new IcebergInputReader.Column(2, "price", true, Optional.of("mask"), Map.of());
            assertThrows(AccessDeniedException.class, () -> MetaMaterializationProjection.select(
                    bound, SCHEMA, List.of(ID, masked)));
        }
        for (var qualifier : List.of("shadow", "other.orders", "other.sales.orders", "price")) {
            var query = (Query) parser.parse("SELECT id FROM lake.sales.orders WHERE " + qualifier + ".price > 0");
            assertThrows(PangrovaException.class, () -> MetaMaterializationProjection.select(query, SCHEMA, roster));
        }
    }

    @Test
    void groupedDefinitionUsesRealPlannerAndExposesDirectGroupingKeys() {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse(
                "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        var grouped = MetaMaterializationProjection.grouped(query, groupedSchema(), groupedGrants());
        assertEquals(List.of("region"), grouped.grouping());
        assertEquals(List.of("region", "n", "total"), grouped.output());
        assertEquals(List.of("VARCHAR", "BIGINT", "BIGINT"), grouped.types());
    }

    @Test
    void groupedDefinitionRefusesInvalidGroupingProjectionAndDerivedSources() {
        var parser = new AntlrSqlParser();
        for (var sql : List.of(
                "SELECT region AS r, COUNT(*) AS n FROM lake.sales.orders GROUP BY region",
                "SELECT region, COUNT(*) FROM lake.sales.orders GROUP BY region",
                "SELECT amount, COUNT(*) AS n FROM lake.sales.orders GROUP BY region",
                "SELECT region, COUNT(*) AS n FROM lake.sales.orders GROUP BY region, amount",
                "SELECT region, COUNT(*) AS n FROM lake.sales.orders GROUP BY rollup(region)",
                "SELECT region, COUNT(*) AS n FROM lake.sales.orders GROUP BY region HAVING COUNT(*) > 1",
                "SELECT DISTINCT region, COUNT(*) AS n FROM lake.sales.orders GROUP BY region",
                "SELECT region, COUNT(*) AS n FROM lake.sales.orders GROUP BY region ORDER BY region",
                "SELECT region, amount + 1 AS total FROM lake.sales.orders GROUP BY region",
                "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM "
                        + "(SELECT region, amount FROM lake.sales.orders) AS derived GROUP BY region",
                "SELECT region, COUNT(*) AS n FROM lake.sales.orders GROUP BY city",
                "SELECT region, COUNT(*) AS n, COUNT(*) AS n FROM lake.sales.orders GROUP BY region")) {
            assertThrows(PangrovaException.class,
                    () -> MetaMaterializationProjection.grouped((Query) parser.parse(sql),
                            groupedSchema(), groupedGrants()), sql);
        }
        var masked = new IcebergInputReader.Column(3, "amount", true, Optional.of("mask"), Map.of());
        assertThrows(AccessDeniedException.class, () -> MetaMaterializationProjection.grouped(
                (Query) parser.parse("SELECT region, SUM(amount) AS total FROM lake.sales.orders GROUP BY region"),
                groupedSchema(), List.of(groupedGrants().get(0), masked)));
        var query = (Query) parser.parse(
                "SELECT region, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        assertThat(MetaMaterializationProjection.grouped(query, groupedSchema(), groupedGrants()).grouping())
                .containsExactly("region");
    }

    private static List<Column> groupedSchema() {
        return List.of(column(2, "region", PangrovaType.VARCHAR), column(3, "amount", PangrovaType.BIGINT));
    }

    private static List<IcebergInputReader.Column> groupedGrants() {
        return List.of(new IcebergInputReader.Column(2, "region", true, Optional.empty(), Map.of()),
                new IcebergInputReader.Column(3, "amount", true, Optional.empty(), Map.of()));
    }

    private static List<String> select(String projection, List<IcebergInputReader.Column> fields) {
        var query = (Query) new AntlrSqlParser().parse("SELECT " + projection + " FROM lake.sales.orders");
        return MetaMaterializationProjection.select(query, SCHEMA, fields);
    }

    private static Column column(int id, String name) {
        return column(id, name, PangrovaType.BIGINT);
    }

    private static Column column(int id, String name, PangrovaType type) {
        return new Column(name, type, OptionalInt.of(id));
    }

    private static IcebergInputReader.Column grant(int id, String name) {
        return new IcebergInputReader.Column(id, name, true, Optional.empty(), Map.of());
    }
}
