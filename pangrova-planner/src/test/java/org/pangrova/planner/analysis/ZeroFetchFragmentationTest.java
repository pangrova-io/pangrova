package org.pangrova.planner.analysis;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.planner.type.PlannerTypeFactory;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact graph and wire contract for a zero-row relational source. */
class ZeroFetchFragmentationTest {

    @ParameterizedTest
    @ValueSource(longs = {0, 7})
    void zeroFetchKeepsTheOriginalTypedResultWithoutAnyProducerEdge(long offset) {
        var schema = ordersSchema();
        var planner = new PangrovaPlanner(schema);
        var original = planner.plan("SELECT * FROM orders").plan();
        var zero = fetch(original, offset, 0);
        var fragmented = PlanFragmenter.fragment(zero, 8);
        var compiler = compiler(planner);
        var names = List.of("order_id", "total", "description");

        // The former graph produced a gather edge to a zero-fetch consumer;
        // the existing serializer erased that input and this strict check failed.
        var graph = AuthorizedStageGraph.compile(fragmented, compiler, names, StageTerminalPurpose.QUERY_RESULT);
        assertThat(graph.transfers()).isEmpty();
        assertThat(fragmented.transfers()).isEmpty();
        assertThat(scans(zero)).containsExactly("orders"); // original authorized input stays unchanged
        assertThat(fragmented.stages()).singleElement().satisfies(stage -> {
            assertThat(stage.taskType()).isEqualTo("OUTPUT");
            assertThat(stage.parallelism()).isOne();
            assertThat(stage.fragment().relNode().getRowType()).isEqualTo(original.getRowType());
            assertThat(stage.fragment().splitSources()).isEmpty();
            var compiled = stage.fragment().compileStagePlan(compiler, names);
            var output = compiled.plan().getRelations(0).getRoot();
            var standalone = compiler.compileStagePlan(zero, names).plan().getRelations(0).getRoot();
            assertThat(output.getNamesList()).containsExactlyElementsOf(names);
            assertThat(SubstraitRelationLayout.rootSchema(output)).isEqualTo(SubstraitRelationLayout.rootSchema(standalone));
            assertThat(output.getInput().getRead().hasVirtualTable()).isTrue();
            assertThat(output.getInput().getRead().getVirtualTable().getValuesCount()).isZero();
            assertThat(AuthorizedStageGraph.bindLiveExchangeInputs(stage.stageId(), compiled, List.of(), Map.of()))
                    .isSameAs(compiled);
        });
    }

    @Test
    void ordinarySqlLimitZeroDoesNotDispatchAScan() {
        var planner = new PangrovaPlanner(ordersSchema());
        var query = planner.plan("SELECT * FROM orders LIMIT 0");
        var fragmented = PlanFragmenter.fragment(query.plan(), 8);
        assertThat(AuthorizedStageGraph.compile(fragmented, compiler(planner),
                query.preOptimizationColumnNames(), StageTerminalPurpose.QUERY_RESULT).transfers()).isEmpty();
        assertThat(fragmented.stages()).singleElement().satisfies(stage -> {
            assertThat(stage.fragment().splitSources()).isEmpty();
            assertThat(stage.fragment().relNode().getRowType()).isEqualTo(query.plan().getRowType());
        });
    }

    @Test
    void zeroInputDoesNotEraseItsGlobalCount() {
        var schema = ordersSchema();
        var planner = new PangrovaPlanner(schema);
        var zero = fetch(planner.plan("SELECT * FROM orders").plan(), 0, 0);
        var count = AggregateCall.create(SqlStdOperatorTable.COUNT, false, List.of(), -1,
                zero.getCluster().getTypeFactory().createSqlType(SqlTypeName.BIGINT), "row_count");
        var aggregate = LogicalAggregate.create(zero, List.of(), ImmutableBitSet.of(), null, List.of(count));
        var fragmented = PlanFragmenter.fragment(aggregate, 8);
        var compiler = compiler(planner);
        assertThat(AuthorizedStageGraph.compile(fragmented, compiler, List.of("row_count"),
                StageTerminalPurpose.QUERY_RESULT).transfers()).isEmpty();
        assertThat(fragmented.stages()).singleElement().satisfies(stage -> {
            assertThat(stage.fragment().relNode()).isInstanceOf(LogicalAggregate.class);
            assertThat(stage.fragment().relNode().getInput(0)).isInstanceOf(LogicalValues.class);
            var wire = stage.fragment().compileStagePlan(compiler, List.of("row_count"))
                    .plan().getRelations(0).getRoot().getInput().getAggregate();
            assertThat(wire.getMeasuresCount()).isOne();
            assertThat(wire.getInput().getRead().getVirtualTable().getValuesCount()).isZero();
            assertThat(stage.fragment().splitSources()).isEmpty();
        });
    }

    @Test
    void zeroRightSideDoesNotEraseLeftOuterJoinOrLiveSource() {
        var schema = ordersSchema();
        var planner = new PangrovaPlanner(schema);
        var builder = RelBuilder.create(Frameworks.newConfigBuilder().defaultSchema(schema.plus()).build());
        var left = builder.scan("left_orders").build();
        var right = fetch(builder.scan("right_orders").build(), 0, 0);
        var rex = left.getCluster().getRexBuilder();
        var condition = rex.makeCall(SqlStdOperatorTable.EQUALS, rex.makeInputRef(left, 0),
                rex.makeInputRef(right.getRowType().getFieldList().get(0).getType(), left.getRowType().getFieldCount()));
        var join = LogicalJoin.create(left, right, List.of(), condition, Set.of(), JoinRelType.LEFT);
        var fragmented = PlanFragmenter.fragment(join, 8);
        var compiler = compiler(planner);
        assertThat(AuthorizedStageGraph.compile(fragmented, compiler, join.getRowType().getFieldNames(),
                StageTerminalPurpose.QUERY_RESULT).stages()).isNotEmpty();
        var scans = fragmented.stages().stream()
                .flatMap(stage -> scans(stage.fragment().relNode()).stream()).toList();
        assertThat(scans).containsExactly("left_orders");
        var output = fragmented.stages().stream().filter(stage -> stage.taskType().equals("OUTPUT"))
                .findFirst().orElseThrow();
        assertThat(output.fragment().relNode().getRowType()).isEqualTo(join.getRowType());
        assertThat(output.fragment().relNode().getRowType().getFieldList().get(3).getType().isNullable()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(longs = {5L, 4_294_967_296L})
    void positiveFetchRetainsItsExchangeAndSource(long count) {
        var planner = new PangrovaPlanner(ordersSchema());
        var original = planner.plan("SELECT * FROM orders").plan();
        var limited = fetch(original, 0, count);
        assertThat(PlanShapeChecks.isZeroFetchSort(limited)).isFalse();
        var fragmented = PlanFragmenter.fragment(limited, 8);
        assertThat(fragmented.transfers()).isNotEmpty();
        assertThat(AuthorizedStageGraph.compile(fragmented, compiler(planner), original.getRowType().getFieldNames(),
                StageTerminalPurpose.QUERY_RESULT).transfers()).isNotEmpty();
        assertThat(fragmented.stages()).anySatisfy(stage ->
                assertThat(scans(stage.fragment().relNode())).contains("orders"));
    }

    @Test
    void typedEmptyOutputRetainsItsDeclaredStorageVectorDimension() {
        var types = new PlannerTypeFactory();
        var cluster = RelOptCluster.create(new VolcanoPlanner(), new RexBuilder(types));
        var vector = VectorLogicalType.create(3);
        var rowType = types.builder().add("embedding", types.createStorageVector(vector)).build();
        var original = fetch(LogicalValues.createEmpty(cluster, rowType), 0, 0);
        var fragmented = PlanFragmenter.fragment(original, 8);
        var planner = new PangrovaPlanner(ordersSchema());
        var graph = AuthorizedStageGraph.compile(fragmented, compiler(planner), List.of("embedding"),
                StageTerminalPurpose.QUERY_RESULT);
        assertThat(graph.stages()).singleElement().satisfies(stage ->
                assertThat(stage.resultColumnTypes()).singleElement().satisfies(column -> {
                    assertThat(column.getColumnIndex()).isZero();
                    assertThat(column.getLogicalType()).isEqualTo(vector);
                }));
    }

    private static CalciteSchema ordersSchema() {
        var schema = CalciteSchema.createRootSchema(false);
        for (var name : List.of("orders", "left_orders", "right_orders")) {
            schema.add(name, new AbstractTable() {
                @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                    return factory.builder().add("id", SqlTypeName.BIGINT)
                            .add("amount", SqlTypeName.DECIMAL, 18, 2).nullable(true)
                            .add("note", SqlTypeName.VARCHAR, 64).nullable(true).build();
                }
            });
        }
        return schema;
    }

    private static LogicalSort fetch(RelNode input, long offset, long count) {
        var rex = input.getCluster().getRexBuilder();
        return LogicalSort.create(input, RelCollations.of(new RelFieldCollation(0)),
                rex.makeBigintLiteral(BigDecimal.valueOf(offset)), rex.makeBigintLiteral(BigDecimal.valueOf(count)));
    }

    private static SqlCompiler compiler(PangrovaPlanner planner) {
        return new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
    }

    private static List<String> scans(RelNode node) {
        if (node instanceof TableScan scan) {
            return List.of(scan.getTable().getQualifiedName().get(scan.getTable().getQualifiedName().size() - 1));
        }
        return node.getInputs().stream().flatMap(input -> scans(input).stream()).toList();
    }
}
