package org.pangrova.server.coordinator.bootstrap;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership.Field;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership.Scalar;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaMaterializationKeyedQueryTest {
    private static final UUID SOURCE = new UUID(3, 4);
    private static final UUID BASE = new UUID(5, 9);
    private static final Name TARGET = new Name("lake", "sales", "totals");
    private static final String QUERY =
            "SELECT region, SUM(amount) AS total FROM lake.sales.orders GROUP BY region";

    @Test
    void keyedAndCdcRefreshBuildComplementaryBaseCopyAndGroupedDerivedTarget() {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse(QUERY);
        var keys = List.of(java.util.Arrays.asList((String) null), List.of("eu"), List.of("o'h"));
        for (var mode : List.of(ChangeSetMode.AFFECTED_KEY, ChangeSetMode.CDC)) {
            var grouped = membership(mode, keys);
            var refresh = MetaMaterializationKeyedQuery.refresh(mode, query, TARGET, grouped);
            assertThat(refresh.queries()).hasSize(2);
            assertThat(refresh.queries().get(0).from().get(0).name().parts())
                    .containsExactly("lake", "sales", "totals");
            assertThat(refresh.queries().get(0).where()).isPresent();
            assertThat(refresh.queries().get(1).from().get(0).isDerived()).isTrue();
            assertThat(refresh.queries().get(1).where()).isPresent();
            var printed = new AstPrinter().print(refresh);
            assertThat(printed).contains("UNION ALL").contains("IS NULL")
                    .contains("IS NOT NULL").contains("o''h").contains("__pangrova_keyed_target");
            var reparsed = parser.parse(printed);
            assertThat(reparsed).isInstanceOf(SetQuery.class);
            // The real planner accepts the canonical complement and derived target SQL.
            var planned = new PangrovaPlanner(schema(), List.of("lake", "sales"))
                    .planDefinition(printed).toPlannedQuery();
            assertThat(planned.queryOutputColumns()).containsExactly("region", "total");
        }
    }

    @Test
    void keyedRefreshRefusesMissingOrMismatchedMembershipAndUnsupportedDefinitions() {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse(QUERY);
        var good = membership(ChangeSetMode.AFFECTED_KEY, List.of(List.of("eu")));
        assertThatThrownBy(() -> MetaMaterializationKeyedQuery.refresh(
                ChangeSetMode.APPEND_ONLY, query, TARGET, good)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaMaterializationKeyedQuery.refresh(
                ChangeSetMode.AFFECTED_KEY, query, TARGET, null)).isInstanceOf(SecurityException.class);
        var emptyKeys = membership(ChangeSetMode.AFFECTED_KEY, List.of());
        var empty = MetaMaterializationKeyedQuery.refresh(ChangeSetMode.AFFECTED_KEY, query, TARGET, emptyKeys);
        assertThat(empty.queries()).hasSize(2).allMatch(branch -> branch.where().isPresent());
        for (var mismatched : List.of(
                membership(ChangeSetMode.AFFECTED_KEY, List.of(List.of("eu")), "city"),
                membership(ChangeSetMode.AFFECTED_KEY, List.of(List.of("eu", "2")), "region", "amount"))) {
            assertThatThrownBy(() -> MetaMaterializationKeyedQuery.refresh(
                    ChangeSetMode.AFFECTED_KEY, query, TARGET, mismatched)).isInstanceOf(SecurityException.class);
        }
        var aliased = (Query) parser.parse(
                "SELECT region AS key, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        assertThatThrownBy(() -> MetaMaterializationKeyedQuery.refresh(
                ChangeSetMode.AFFECTED_KEY, aliased, TARGET, good)).isInstanceOf(SecurityException.class);
        var derived = (Query) parser.parse("SELECT region, SUM(amount) AS total FROM "
                + "(SELECT region, amount FROM lake.sales.orders) AS source GROUP BY region");
        assertThatThrownBy(() -> MetaMaterializationKeyedQuery.refresh(
                ChangeSetMode.AFFECTED_KEY, derived, TARGET, good)).isInstanceOf(SecurityException.class);
    }

    private static MaterializationGroupedMembership membership(ChangeSetMode mode, List<List<String>> keys,
            String... fields) {
        var names = fields.length == 0 ? List.of("region") : List.of(fields);
        var projected = new java.util.ArrayList<Field>();
        for (int index = 0; index < names.size(); index++) {
            projected.add(new Field(index + 1, names.get(index), Scalar.STRING));
        }
        return MaterializationGroupedMembership.create(mode, BASE, 17, 23, "tenant", "lake", "sales",
                "orders", SOURCE, projected, keys);
    }

    private static CalciteSchema schema() {
        var root = CalciteSchema.createRootSchema(false);
        var sales = root.add("lake", new AbstractSchema()).add("sales", new AbstractSchema());
        sales.add("orders", table("region", SqlTypeName.VARCHAR, "amount", SqlTypeName.BIGINT));
        sales.add("totals", table("region", SqlTypeName.VARCHAR, "total", SqlTypeName.BIGINT));
        return root;
    }

    private static AbstractTable table(String first, SqlTypeName firstType, String second, SqlTypeName secondType) {
        return new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add(first, firstType).add(second, secondType).build();
            }
        };
    }
}
