package org.pangrova.planner.analysis;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalAsofJoin;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Executes the actual planner-generated typed scalar tree against an independent interval oracle. */
class TemporalHaloPlanningTest {
    @Test
    void exactPlannerHaloCoversOnlyThePossibleReferenceBucketsAtSignedBoundaries() {
        var random = new Random(117);
        var times = new ArrayList<Long>();
        times.addAll(List.of(Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MIN_VALUE + 2,
                -2L, -1L, 0L, 1L, 2L, Long.MAX_VALUE - 2, Long.MAX_VALUE - 1, Long.MAX_VALUE));
        for (long n = -50; n <= 50; ++n) times.add(n);
        for (int n = 0; n < 1000; ++n) times.add(random.nextLong());
        int checked = 0;
        for (long width : List.of(2L, 3L, 10L, 1000L, Long.MAX_VALUE / 2)) {
            for (long tolerance : Set.of(0L, width - 1)) {
                for (boolean nearest : List.of(false, true)) {
                    var original = original(tolerance, nearest, width);
                    var match = TemporalHaloPlanning.expand(original, width).match();
                    var reference = (LogicalProject) match.getLeft();
                    var observation = (LogicalProject) match.getRight();
                    var filter = (LogicalFilter) observation.getInput();
                    var home = reference.getProjects().get(2);
                    var bucket = observation.getProjects().get(4);
                    for (long time : times) {
                        assertThat(eval(home, 1L, time)).isEqualTo(Math.floorDiv(time, width));
                        var actual = emittedHaloBuckets(filter, bucket, time, nearest);
                        var expected = exactBuckets(time, tolerance, width, nearest);
                        assertThat(actual).as("time=%s width=%s tol=%s nearest=%s",
                                time, width, tolerance, nearest).isEqualTo(expected);
                        checked++;
                    }
                    assertThat(eval(home, 1L, null)).isNull();
                    assertThat(eval(filter.getCondition(), 1L, null, 0L, 1L, nearest ? -1L : 0L, 0L)).isEqualTo(true);
                    assertThat(eval(bucket, 1L, null, 0L, 1L, nearest ? -1L : 0L, 0L)).isNull();
                }
            }
        }
        assertThat(checked).isEqualTo(22240);
    }

    private static Set<Long> emittedHaloBuckets(LogicalFilter filter, RexNode bucket, long time, boolean nearest) {
        var actual = new TreeSet<Long>();
        for (long direction = nearest ? -1 : 0; direction <= 1; ++direction) {
            Object[] row = {1L, time, 0L, 1L, nearest ? -1L : 0L, direction};
            if (Boolean.TRUE.equals(eval(filter.getCondition(), row))) {
                assertThat(actual.add((Long) eval(bucket, row))).isTrue();
            }
        }
        return actual;
    }

    @Test
    void invalidWidthsAndUnqualifiedSingletonAreRejected() {
        assertThatThrownBy(() -> original(5, false, 5)).hasMessageContaining("wider than tolerance");
        assertThatThrownBy(() -> original(0, true, 1)).hasMessageContaining("width");
        assertThatThrownBy(() -> original(0, true, Long.MAX_VALUE)).hasMessageContaining("width");
    }

    @Test
    void explicitHotGroupUsesTwoOriginalHashOwnersEvenWithTinySourceEstimates() {
        var graph = PlanFragmenter.fragment(original(5, true, 10), -1,
                org.pangrova.planner.enums.StageTerminalPurpose.QUERY_RESULT, 2);
        assertThat(graph.transfers()).filteredOn(edge ->
                edge.shuffleType() == org.pangrova.planner.enums.ShuffleType.HASH)
                .hasSize(2).allSatisfy(edge -> assertThat(edge.partitionCount()).isEqualTo(2));
    }

    private static Set<Long> exactBuckets(long time, long tolerance, long width, boolean nearest) {
        BigInteger t = BigInteger.valueOf(time);
        BigInteger delta = BigInteger.valueOf(tolerance);
        long first = (nearest ? t.subtract(delta) : t).max(BigInteger.valueOf(Long.MIN_VALUE)).longValueExact();
        long last = t.add(delta).min(BigInteger.valueOf(Long.MAX_VALUE)).longValueExact();
        var buckets = new TreeSet<Long>();
        for (long b = Math.floorDiv(first, width); b <= Math.floorDiv(last, width); ++b) {
            buckets.add(b);
        }
        return buckets;
    }

    private static LogicalAsofJoin original(long tolerance, boolean nearest, long width) {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("frames", new AbstractTable() {
            @Override public org.apache.calcite.schema.Statistic getStatistic() {
                return org.apache.calcite.schema.Statistics.of(1d, List.of());
            }
            @Override public RelDataType getRowType(RelDataTypeFactory types) {
                return types.builder().add("episode", SqlTypeName.BIGINT).add("time_ns", SqlTypeName.BIGINT).build();
            }
        });
        schema.add("observations", new AbstractTable() {
            @Override public org.apache.calcite.schema.Statistic getStatistic() {
                return org.apache.calcite.schema.Statistics.of(1d, List.of());
            }
            @Override public RelDataType getRowType(RelDataTypeFactory types) {
                return types.builder().add("episode", SqlTypeName.BIGINT).add("time_ns", SqlTypeName.BIGINT)
                        .add("seq", SqlTypeName.BIGINT).add("obs_id", SqlTypeName.BIGINT).build();
            }
        });
        return temporal(new PangrovaPlanner(schema).plan("SELECT r.time_ns, o.obs_id FROM frames r"
                + " LEFT ASOF JOIN observations o MATCH_CONDITION (r.time_ns >= o.time_ns) ON r.episode=o.episode"
                + " TOLERANCE_NS " + tolerance + " TIE_BREAK BY (o.seq,o.obs_id)" + (nearest ? " MODE NEAREST" : "")
                + " RESOURCE_BUDGET (70000,83886080) TIME_BUCKET_NS " + width).plan());
    }

    private static LogicalAsofJoin temporal(RelNode node) {
        if (node instanceof LogicalAsofJoin join) return join;
        for (var child : node.getInputs()) {
            var found = temporal(child);
            if (found != null) return found;
        }
        return null;
    }

    // Evaluate the actual emitted Rex tree with the pinned checked integral
    // Velox arithmetic (truncating division, signed modulus) and SQL NULL logic.
    private static Object eval(RexNode node, Object... row) {
        if (node instanceof RexInputRef input) return row[input.getIndex()];
        if (node instanceof RexLiteral literal) {
            return literal.isNull() ? null : literal.getValueAs(java.math.BigDecimal.class).longValueExact();
        }
        var operands = ((RexCall) node).getOperands();
        var args = new ArrayList<Object>();
        for (var operand : operands) args.add(eval(operand, row));
        if (node.getKind() == org.apache.calcite.sql.SqlKind.CASE) {
            return Boolean.TRUE.equals(args.get(0)) ? args.get(1) : args.get(2);
        }
        if (node.getKind() == org.apache.calcite.sql.SqlKind.AND) {
            return args.contains(false) ? false : args.contains(null) ? null : true;
        }
        if (node.getKind() == org.apache.calcite.sql.SqlKind.OR) {
            return args.contains(true) ? true : args.contains(null) ? null : false;
        }
        if (args.contains(null)) return null;
        long a = (Long) args.get(0);
        long b = (Long) args.get(1);
        return switch (node.getKind()) {
            case DIVIDE -> a / b;
            case MOD -> a % b;
            case PLUS -> Math.addExact(a, b);
            case MINUS -> Math.subtractExact(a, b);
            case EQUALS -> a == b;
            case LESS_THAN -> a < b;
            case GREATER_THAN_OR_EQUAL -> a >= b;
            case LESS_THAN_OR_EQUAL -> a <= b;
            default -> throw new AssertionError("Unexpected planner function " + node);
        };
    }
}
